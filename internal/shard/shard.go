// Package shard implements one replica of a seat-inventory shard.
//
// Safe mode (the SkyReroute design): a single leader per shard validates every
// request, appends an *effect* entry to a replicated log, and replies only after
// a majority of the replica group (leader + 1 of 2 followers) has durably stored
// it. Followers fence stale leaders by epoch. Idempotency keys are part of the
// replicated state, so a client retry after failover returns the original answer.
//
// Naive mode (baseline): every replica accepts writes locally and gossips them
// asynchronously, last-writer-wins. This is the "available but not consistent"
// design we compare against in the contention experiment.
package shard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"skyreroute/internal/metrics"
)

const (
	seatFree uint8 = iota
	seatHeld
	seatSold
)

type Result struct {
	OK        bool   `json:"ok"`
	Status    string `json:"status"`
	Flight    string `json:"flight,omitempty"`
	Seat      int    `json:"seat"`
	HoldID    string `json:"hold_id,omitempty"`
	Passenger string `json:"passenger,omitempty"`
	Node      string `json:"node,omitempty"`
}

// Op is a deterministic effect; followers apply it without re-validating.
type Op struct {
	Index     int64   `json:"index"`
	Epoch     int64   `json:"epoch"`
	Type      string  `json:"type"` // hold | confirm | release
	Flight    string  `json:"flight"`
	Seat      int     `json:"seat"`
	HoldID    string  `json:"hold_id"`
	Passenger string  `json:"passenger"`
	Expiry    int64   `json:"expiry"`
	IdemKey   string  `json:"idem_key"`
	Result    *Result `json:"result,omitempty"`
}

type seat struct {
	status    uint8
	holdID    string
	passenger string
	expiry    int64
}

type flight struct {
	seats []seat
	hint  int
}

type holdRef struct {
	flight string
	seat   int
}

type Config struct {
	ID          string
	ShardID     int
	Addr        string
	Peers       []string // other replicas of this shard (base URLs)
	Leader      bool
	Mode        string // safe | naive
	Seats       int
	CommitDelay time.Duration // models a durable (fsync / cross-AZ) write
	HoldTTL     time.Duration
}

type entryWait struct {
	acks chan struct{}
}

type peer struct {
	url     string
	epoch   int64 // the leader epoch this sender was started for; never changes
	next    int64 // next log index to send
	acked   int64 // highest index already signalled to waiters
	match   int64 // highest index known to match on the follower (0 until it replies)
	notify  chan struct{}
	stopped chan struct{}
}

type Node struct {
	cfg Config

	mu      sync.Mutex // serialises the state machine (single writer per shard)
	role    string     // leader | follower | stepped_down
	epoch   int64
	flights map[string]*flight
	holds   map[string]holdRef
	idem    map[string]*Result
	holdSeq int64

	logMu   sync.RWMutex
	log     []Op // log[i] has Index i+1
	waiters map[int64]*entryWait

	peers []*peer
	// epochA mirrors epoch for lock-free reads by replication goroutines
	// (the leader holds mu while it waits for their acks).
	epochA atomic.Int64
	fenced atomic.Bool
	http   *http.Client
	reg    *metrics.Registry
}

func New(cfg Config) *Node {
	n := &Node{
		cfg:     cfg,
		role:    "follower",
		epoch:   1,
		flights: map[string]*flight{},
		holds:   map[string]holdRef{},
		idem:    map[string]*Result{},
		waiters: map[int64]*entryWait{},
		http: &http.Client{Timeout: 500 * time.Millisecond, Transport: &http.Transport{
			MaxIdleConnsPerHost: 64, MaxConnsPerHost: 64}},
		reg: metrics.NewRegistry(),
	}
	if cfg.Leader {
		n.role = "leader"
	}
	n.epochA.Store(1)
	return n
}

func (n *Node) getFlight(id string) *flight {
	f := n.flights[id]
	if f == nil {
		f = &flight{seats: make([]seat, n.cfg.Seats)}
		n.flights[id] = f
	}
	return f
}

// apply mutates the state machine. Caller holds n.mu.
func (n *Node) apply(op *Op) {
	f := n.getFlight(op.Flight)
	switch op.Type {
	case "hold":
		f.seats[op.Seat] = seat{status: seatHeld, holdID: op.HoldID, passenger: op.Passenger, expiry: op.Expiry}
		n.holds[op.HoldID] = holdRef{op.Flight, op.Seat}
	case "confirm":
		s := &f.seats[op.Seat]
		s.status, s.holdID, s.passenger = seatSold, op.HoldID, op.Passenger
		n.holds[op.HoldID] = holdRef{op.Flight, op.Seat}
	case "release":
		s := &f.seats[op.Seat]
		if s.status == seatHeld && s.holdID == op.HoldID {
			*s = seat{}
		}
	}
	if op.IdemKey != "" && op.Result != nil {
		n.idem[op.IdemKey] = op.Result
	}
}

func (n *Node) lastIndex() int64 {
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return int64(len(n.log))
}

// commit appends op to the log, replicates to a majority, and applies it.
// Caller holds n.mu, which is what makes this shard a single serial writer.
func (n *Node) commit(op *Op) error {
	op.Epoch = n.epoch
	w := &entryWait{acks: make(chan struct{}, len(n.peers)+1)}
	n.logMu.Lock()
	op.Index = int64(len(n.log)) + 1
	n.log = append(n.log, *op)
	n.waiters[op.Index] = w
	n.logMu.Unlock()
	for _, p := range n.peers {
		select {
		case p.notify <- struct{}{}:
		default:
		}
	}
	time.Sleep(n.cfg.CommitDelay)      // leader's own durable write, overlaps replication
	need := (len(n.peers)+1)/2 + 1 - 1 // majority minus the leader itself
	timeout := time.After(750 * time.Millisecond)
	for got := 0; got < need; {
		select {
		case <-w.acks:
			got++
		case <-timeout:
			n.logMu.Lock()
			delete(n.waiters, op.Index)
			// The entry was never acknowledged to anyone, and it was never applied
			// here. Drop it from our own log so that "state == apply(log)" keeps
			// holding; if a follower did store it, a new leader will send it back.
			if int64(len(n.log)) == op.Index {
				n.log = n.log[:op.Index-1]
			}
			n.logMu.Unlock()
			// Could not reach a majority: we may be fenced or partitioned.
			n.stepDown("stepped_down")
			n.reg.Counter("shard_stepdowns_total", "leader step-downs").Inc()
			return fmt.Errorf("no majority for index %d", op.Index)
		}
	}
	n.logMu.Lock()
	delete(n.waiters, op.Index)
	n.logMu.Unlock()
	n.apply(op)
	return nil
}

// ---------- replication (leader side) ----------

// replicateReq follows Raft's AppendEntries: Entries start right after
// PrevIndex, and the follower only accepts them if its own entry at PrevIndex
// has epoch PrevEpoch (so both logs share the same prefix).
type replicateReq struct {
	Epoch     int64 `json:"epoch"`
	PrevIndex int64 `json:"prev_index"`
	PrevEpoch int64 `json:"prev_epoch"`
	Entries   []Op  `json:"entries"`
}

// On success LastIndex is the highest index known to match the leader's log
// (PrevIndex + len(Entries)), not the follower's raw log length: a follower may
// still hold a longer, stale tail that must not count as an acknowledgement.
// On failure it is a hint for where the leader should resume sending.
type replicateResp struct {
	OK        bool  `json:"ok"`
	Epoch     int64 `json:"epoch"`
	LastIndex int64 `json:"last_index"`
}

func (n *Node) stopPeers() {
	for _, p := range n.peers {
		close(p.stopped)
	}
	n.peers = nil
}

// stepDown stops replicating and gives up leadership. Caller holds n.mu.
func (n *Node) stepDown(role string) {
	n.stopPeers()
	n.role = role
}

func (n *Node) startPeers(urls []string) {
	n.stopPeers()
	li := n.lastIndex()
	ep := n.epoch
	for _, u := range urls {
		p := &peer{url: u, epoch: ep, next: li + 1, acked: li, notify: make(chan struct{}, 1), stopped: make(chan struct{})}
		n.peers = append(n.peers, p)
		go n.sender(p)
	}
}

// epochAt returns the epoch of log entry i (0 for i == 0). Caller holds logMu.
func (n *Node) epochAt(i int64) int64 {
	if i <= 0 || i > int64(len(n.log)) {
		return 0
	}
	return n.log[i-1].Epoch
}

func (n *Node) lastEpoch() int64 {
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return n.epochAt(int64(len(n.log)))
}

// rebuild recomputes the state machine from the log. Caller holds n.mu.
func (n *Node) rebuild() {
	n.flights = map[string]*flight{}
	n.holds = map[string]holdRef{}
	n.idem = map[string]*Result{}
	n.logMu.RLock()
	ops := append([]Op(nil), n.log...)
	n.logMu.RUnlock()
	for i := range ops {
		n.apply(&ops[i])
	}
}

func (n *Node) sender(p *peer) {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-p.stopped:
			return
		case <-p.notify:
		case <-tick.C:
		}
		for {
			select {
			case <-p.stopped:
				return
			default:
			}
			n.logMu.RLock()
			if p.next < 1 {
				p.next = 1
			}
			if p.next > int64(len(n.log))+1 {
				p.next = int64(len(n.log)) + 1
			}
			prev := p.next - 1
			prevEpoch := n.epochAt(prev)
			end := int64(len(n.log))
			if end-p.next > 256 {
				end = p.next + 255
			}
			batch := append([]Op(nil), n.log[p.next-1:end]...)
			n.logMu.RUnlock()
			// A follower that is fully caught up only needs a heartbeat when it
			// might not know our prefix yet (just after promotion).
			if len(batch) == 0 && p.match >= prev {
				break
			}

			// Always the epoch we were started for: if this node has since been
			// demoted and learned a newer epoch, a sender that has not stopped yet
			// must not stamp its stale log with that newer epoch.
			ep := p.epoch
			body, _ := json.Marshal(replicateReq{Epoch: ep, PrevIndex: prev, PrevEpoch: prevEpoch, Entries: batch})
			resp, err := n.http.Post(p.url+"/replicate", "application/json", bytes.NewReader(body))
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				select {
				case <-p.stopped:
					return
				default:
				}
				continue
			}
			var rr replicateResp
			_ = json.NewDecoder(resp.Body).Decode(&rr)
			resp.Body.Close()
			if rr.Epoch > ep { // fenced by a newer leader
				n.fenced.Store(true)
				return
			}
			if !rr.OK {
				// prefix mismatch or gap: back up to the follower's hint
				if rr.LastIndex+1 < p.next {
					p.next = rr.LastIndex + 1
				} else {
					p.next--
				}
				continue
			}
			p.next = rr.LastIndex + 1
			p.match = rr.LastIndex
			n.logMu.RLock()
			for i := p.acked + 1; i <= rr.LastIndex; i++ {
				if w := n.waiters[i]; w != nil {
					select {
					case w.acks <- struct{}{}:
					default:
					}
				}
			}
			n.logMu.RUnlock()
			if rr.LastIndex > p.acked {
				p.acked = rr.LastIndex
			}
		}
	}
}

// ---------- HTTP ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type holdReq struct {
	Flight    string `json:"flight"`
	Passenger string `json:"passenger"`
	IdemKey   string `json:"idem_key"`
}

type confirmReq struct {
	Flight    string `json:"flight"`
	HoldID    string `json:"hold_id"`
	Passenger string `json:"passenger"`
	IdemKey   string `json:"idem_key"`
}

func (n *Node) notLeader(w http.ResponseWriter) {
	n.reg.Counter(`shard_rejected_total{reason="not_leader"}`, "rejected requests").Inc()
	writeJSON(w, http.StatusServiceUnavailable, Result{Status: "not_leader", Node: n.cfg.ID})
}

func (n *Node) handleHold(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req holdReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, Result{Status: "bad_request"})
		return
	}
	n.mu.Lock()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	if res, ok := n.idem[req.IdemKey]; ok && req.IdemKey != "" {
		n.mu.Unlock()
		n.reg.Counter("shard_idempotent_replays_total", "requests answered from idempotency cache").Inc()
		writeJSON(w, 200, res)
		return
	}
	f := n.getFlight(req.Flight)
	idx := -1
	for k := 0; k < len(f.seats); k++ {
		i := (f.hint + k) % len(f.seats)
		if f.seats[i].status == seatFree {
			idx = i
			break
		}
	}
	if idx < 0 {
		n.mu.Unlock()
		writeJSON(w, 200, Result{OK: false, Status: "sold_out", Flight: req.Flight, Node: n.cfg.ID})
		return
	}
	f.hint = idx + 1
	n.holdSeq++
	holdID := fmt.Sprintf("%d.%s.%d.%d", n.cfg.ShardID, n.cfg.ID, n.epoch, n.holdSeq)
	res := &Result{OK: true, Status: "held", Flight: req.Flight, Seat: idx, HoldID: holdID, Passenger: req.Passenger, Node: n.cfg.ID}
	op := &Op{Type: "hold", Flight: req.Flight, Seat: idx, HoldID: holdID, Passenger: req.Passenger,
		Expiry: time.Now().Add(n.cfg.HoldTTL).UnixNano(), IdemKey: req.IdemKey, Result: res}
	if err := n.write(op); err != nil {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	n.mu.Unlock()
	n.reg.Histogram("shard_write_seconds", "hold/confirm latency inside shard").Observe(time.Since(start))
	n.reg.Counter(`shard_ops_total{op="hold"}`, "committed ops").Inc()
	writeJSON(w, 200, res)
}

func (n *Node) handleConfirm(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req confirmReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, Result{Status: "bad_request"})
		return
	}
	n.mu.Lock()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	if res, ok := n.idem[req.IdemKey]; ok && req.IdemKey != "" {
		n.mu.Unlock()
		n.reg.Counter("shard_idempotent_replays_total", "requests answered from idempotency cache").Inc()
		writeJSON(w, 200, res)
		return
	}
	ref, ok := n.holds[req.HoldID]
	if !ok {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "unknown_hold"})
		return
	}
	s := n.getFlight(ref.flight).seats[ref.seat]
	if s.holdID != req.HoldID || s.status == seatFree {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "hold_expired"})
		return
	}
	if s.status == seatHeld && s.expiry < time.Now().UnixNano() {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "hold_expired"})
		return
	}
	res := &Result{OK: true, Status: "confirmed", Flight: ref.flight, Seat: ref.seat, HoldID: req.HoldID, Passenger: s.passenger, Node: n.cfg.ID}
	op := &Op{Type: "confirm", Flight: ref.flight, Seat: ref.seat, HoldID: req.HoldID, Passenger: s.passenger, IdemKey: req.IdemKey, Result: res}
	if err := n.write(op); err != nil {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	n.mu.Unlock()
	n.reg.Histogram("shard_write_seconds", "hold/confirm latency inside shard").Observe(time.Since(start))
	n.reg.Counter(`shard_ops_total{op="confirm"}`, "committed ops").Inc()
	writeJSON(w, 200, res)
}

// write routes an op through consensus (safe) or local-apply + gossip (naive).
func (n *Node) write(op *Op) error {
	if n.cfg.Mode == "safe" {
		return n.commit(op)
	}
	time.Sleep(n.cfg.CommitDelay)
	n.apply(op)
	body, _ := json.Marshal(op)
	for _, u := range n.cfg.Peers {
		go func(u string) {
			resp, err := n.http.Post(u+"/gossip", "application/json", bytes.NewReader(body))
			if err == nil {
				resp.Body.Close()
			}
		}(u)
	}
	return nil
}

func (n *Node) handleGossip(w http.ResponseWriter, r *http.Request) {
	var op Op
	if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	n.apply(&op) // last writer wins
	n.mu.Unlock()
	w.WriteHeader(204)
}

func (n *Node) handleReplicate(w http.ResponseWriter, r *http.Request) {
	var req replicateReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Epoch < n.epoch {
		n.reg.Counter("shard_fenced_appends_total", "appends rejected from stale epochs").Inc()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: n.lastIndex()})
		return
	}
	if req.Epoch > n.epoch || n.role != "follower" {
		// A newer leader exists (or we are a stepped-down / fenced old leader
		// hearing from the current one): become a plain follower and stop any
		// replication goroutines left over from our own leadership.
		if n.role != "follower" {
			log.Printf("[%s] rejoining as follower: epoch %d -> %d", n.cfg.ID, n.epoch, req.Epoch)
			n.reg.Counter("shard_rejoins_total", "times this replica rejoined as a follower").Inc()
		}
		n.epoch = req.Epoch
		n.epochA.Store(req.Epoch)
		n.stepDown("follower")
		n.fenced.Store(false)
	}

	n.logMu.Lock()
	li := int64(len(n.log))
	if req.PrevIndex > li {
		n.logMu.Unlock()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: li})
		return
	}
	if pe := n.epochAt(req.PrevIndex); pe != req.PrevEpoch {
		// Our entry at PrevIndex came from a different leader. Skip back over
		// the whole conflicting epoch so the leader converges quickly.
		hint := req.PrevIndex - 1
		for hint > 0 && n.epochAt(hint) == pe {
			hint--
		}
		n.logMu.Unlock()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: hint})
		return
	}
	truncated := int64(0)
	var appended []Op
	for i := range req.Entries {
		e := req.Entries[i]
		if e.Index > int64(len(n.log))+1 {
			break // not contiguous; leader will resend from our matched point
		}
		if e.Index <= int64(len(n.log)) {
			if n.log[e.Index-1].Epoch == e.Epoch {
				continue // already have it (same index and epoch => same entry)
			}
			// Divergent tail from a deposed leader: it was never committed, so
			// throw it away and take the current leader's entries instead.
			truncated += int64(len(n.log)) - e.Index + 1
			n.log = n.log[:e.Index-1]
		}
		n.log = append(n.log, e)
		appended = append(appended, e)
	}
	n.logMu.Unlock()
	if len(appended) > 0 || truncated > 0 {
		time.Sleep(n.cfg.CommitDelay) // follower durable write (one per batch)
	}
	if truncated > 0 {
		log.Printf("[%s] truncated %d divergent log entries", n.cfg.ID, truncated)
		n.reg.Counter("shard_truncated_entries_total", "divergent log entries discarded on rejoin").Add(truncated)
		n.rebuild()
	} else {
		for i := range appended {
			n.apply(&appended[i])
		}
	}
	matched := req.PrevIndex
	if k := len(req.Entries); k > 0 && req.Entries[k-1].Index <= n.lastIndex() {
		matched = req.Entries[k-1].Index
	}
	writeJSON(w, 200, replicateResp{OK: true, Epoch: n.epoch, LastIndex: matched})
}

type promoteReq struct {
	Epoch int64    `json:"epoch"`
	Peers []string `json:"peers"`
}

func (n *Node) handlePromote(w http.ResponseWriter, r *http.Request) {
	var req promoteReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	if req.Epoch <= n.epoch {
		n.mu.Unlock()
		writeJSON(w, 409, map[string]any{"ok": false, "epoch": n.epoch})
		return
	}
	n.epoch = req.Epoch
	n.epochA.Store(req.Epoch)
	n.fenced.Store(false)
	n.role = "leader"
	n.startPeers(req.Peers)
	n.mu.Unlock()
	log.Printf("[%s] promoted to leader epoch=%d last_index=%d", n.cfg.ID, req.Epoch, n.lastIndex())
	writeJSON(w, 200, map[string]any{"ok": true, "epoch": req.Epoch})
}

func (n *Node) handleStatus(w http.ResponseWriter, _ *http.Request) {
	n.mu.Lock()
	role := n.role
	if role == "leader" && n.fenced.Load() {
		role = "fenced"
	}
	st := map[string]any{"id": n.cfg.ID, "role": role, "epoch": n.epoch, "last_index": n.lastIndex(), "last_epoch": n.lastEpoch()}
	n.mu.Unlock()
	writeJSON(w, 200, st)
}

type SeatRecord struct {
	Flight    string `json:"flight"`
	Seat      int    `json:"seat"`
	Status    string `json:"status"`
	Passenger string `json:"passenger"`
	HoldID    string `json:"hold_id"`
}

func (n *Node) handleDump(w http.ResponseWriter, _ *http.Request) {
	n.mu.Lock()
	var out []SeatRecord
	for fid, f := range n.flights {
		for i, s := range f.seats {
			if s.status == seatFree {
				continue
			}
			st := "held"
			if s.status == seatSold {
				st = "sold"
			}
			out = append(out, SeatRecord{fid, i, st, s.passenger, s.holdID})
		}
	}
	n.mu.Unlock()
	writeJSON(w, 200, out)
}

// reaper releases expired holds through the same commit path, so followers
// see the release too and a seat is never silently lost.
func (n *Node) reaper() {
	t := time.NewTicker(200 * time.Millisecond)
	for range t.C {
		n.mu.Lock()
		if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
			n.mu.Unlock()
			continue
		}
		now := time.Now().UnixNano()
		var expired []Op
		for fid, f := range n.flights {
			for i, s := range f.seats {
				if s.status == seatHeld && s.expiry < now {
					expired = append(expired, Op{Type: "release", Flight: fid, Seat: i, HoldID: s.holdID})
				}
			}
		}
		for i := range expired {
			if err := n.write(&expired[i]); err != nil {
				break
			}
			n.reg.Counter("shard_holds_expired_total", "holds released by TTL").Inc()
		}
		n.mu.Unlock()
	}
}

// Handler starts the node's background work and returns its HTTP API.
func (n *Node) Handler() http.Handler {
	n.mu.Lock()
	if n.role == "leader" && n.cfg.Mode == "safe" {
		n.startPeers(n.cfg.Peers)
	}
	n.mu.Unlock()
	go n.reaper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hold", n.handleHold)
	mux.HandleFunc("POST /confirm", n.handleConfirm)
	mux.HandleFunc("POST /replicate", n.handleReplicate)
	mux.HandleFunc("POST /gossip", n.handleGossip)
	mux.HandleFunc("POST /promote", n.handlePromote)
	mux.HandleFunc("GET /status", n.handleStatus)
	mux.HandleFunc("GET /dump", n.handleDump)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /metrics", n.reg.Handler())
	return mux
}

func (n *Node) Run() error {
	h := n.Handler()
	log.Printf("[%s] shard=%d mode=%s leader=%v listening on %s", n.cfg.ID, n.cfg.ShardID, n.cfg.Mode, n.cfg.Leader, n.cfg.Addr)
	return http.ListenAndServe(n.cfg.Addr, h)
}
