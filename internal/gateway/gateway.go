// Package gateway is the SkyReroute API gateway: it routes each flight to its
// shard, runs the waiting room (priority-aware admission control) in front of
// every shard, tags requests with trace IDs, and acts as the failover
// coordinator that detects a dead shard leader and promotes a follower.
package gateway

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"skyreroute/internal/metrics"
)

type Config struct {
	Addr        string
	Groups      [][]string // per shard: replica URLs, index 0 = initial leader
	Mode        string     // safe | naive
	Admission   bool
	MaxInflight int           // per shard, requests allowed into the core at once
	MaxQueue    int           // per shard, waiting-room capacity
	MaxWait     time.Duration // longest a request may wait in the waiting room
	Failover    bool
	HeartbeatMs int
	MissLimit   int
}

// ---------------- waiting room ----------------

type waiter struct {
	prio     int
	seq      int64
	ch       chan struct{}
	admitted bool
	index    int
}

type wheap []*waiter

func (h wheap) Len() int { return len(h) }
func (h wheap) Less(i, j int) bool {
	if h[i].prio != h[j].prio {
		return h[i].prio < h[j].prio // 0 = highest priority
	}
	return h[i].seq < h[j].seq
}
func (h wheap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *wheap) Push(x any)   { w := x.(*waiter); w.index = len(*h); *h = append(*h, w) }
func (h *wheap) Pop() any     { old := *h; n := len(old); w := old[n-1]; *h = old[:n-1]; return w }

type room struct {
	mu       sync.Mutex
	inflight int
	q        wheap
	seq      int64
	max      int
	maxQ     int
	maxWait  time.Duration
	qlen     *metrics.Gauge
}

var errRejected = fmt.Errorf("waiting room full")

func (r *room) acquire(ctx context.Context, prio int) error {
	r.mu.Lock()
	if r.inflight < r.max && len(r.q) == 0 {
		r.inflight++
		r.mu.Unlock()
		return nil
	}
	if len(r.q) >= r.maxQ {
		r.mu.Unlock()
		return errRejected
	}
	r.seq++
	w := &waiter{prio: prio, seq: r.seq, ch: make(chan struct{})}
	heap.Push(&r.q, w)
	r.qlen.Set(int64(len(r.q)))
	r.mu.Unlock()
	t := time.NewTimer(r.maxWait)
	defer t.Stop()
	select {
	case <-w.ch:
		return nil
	case <-t.C:
	case <-ctx.Done():
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.admitted { // lost the race: the slot is ours, use it
		return nil
	}
	heap.Remove(&r.q, w.index)
	r.qlen.Set(int64(len(r.q)))
	return errRejected
}

func (r *room) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.q) > 0 {
		w := heap.Pop(&r.q).(*waiter)
		w.admitted = true
		r.qlen.Set(int64(len(r.q)))
		close(w.ch) // hand our slot directly to the next waiter
		return
	}
	r.inflight--
}

// ---------------- shard group / failover ----------------

type group struct {
	id       int
	mu       sync.RWMutex
	replicas []string
	leader   int
	epoch    int64
	down     bool
	rr       atomic.Int64
	room     *room
}

func (g *group) target(mode string) (string, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if mode == "naive" {
		i := int(g.rr.Add(1)) % len(g.replicas)
		return g.replicas[i], true
	}
	if g.down {
		return "", false
	}
	return g.replicas[g.leader], true
}

type Event struct {
	At    time.Time `json:"at"`
	Shard int       `json:"shard"`
	Kind  string    `json:"kind"`
	Info  string    `json:"info"`
}

type Gateway struct {
	cfg    Config
	groups []*group
	client *http.Client
	reg    *metrics.Registry
	evMu   sync.Mutex
	events []Event
}

func New(cfg Config) *Gateway {
	g := &Gateway{cfg: cfg, reg: metrics.NewRegistry(),
		client: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			MaxIdleConns: 4096, MaxIdleConnsPerHost: 1024, MaxConnsPerHost: 0}}}
	for i, reps := range cfg.Groups {
		gr := &group{id: i, replicas: reps, epoch: 1}
		gr.room = &room{max: cfg.MaxInflight, maxQ: cfg.MaxQueue, maxWait: cfg.MaxWait,
			qlen: g.reg.Gauge(fmt.Sprintf(`gateway_waiting_room_depth{shard="%d"}`, i), "requests waiting")}
		g.groups = append(g.groups, gr)
	}
	return g
}

func (g *Gateway) event(shard int, kind, info string) {
	g.evMu.Lock()
	g.events = append(g.events, Event{time.Now(), shard, kind, info})
	g.evMu.Unlock()
	log.Printf("[gateway] shard=%d %s %s", shard, kind, info)
}

func ShardFor(flight string, n int) int {
	h := fnv.New32a()
	h.Write([]byte(flight))
	return int(h.Sum32() % uint32(n))
}

func (g *Gateway) monitor(gr *group) {
	hb := &http.Client{Timeout: time.Duration(g.cfg.HeartbeatMs) * time.Millisecond}
	misses := 0
	t := time.NewTicker(time.Duration(g.cfg.HeartbeatMs) * time.Millisecond)
	for range t.C {
		gr.mu.RLock()
		leaderURL := gr.replicas[gr.leader]
		gr.mu.RUnlock()
		resp, err := hb.Get(leaderURL + "/status")
		ok := false
		if err == nil {
			var st struct{ Role string }
			_ = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			ok = st.Role == "leader"
		}
		if ok {
			misses = 0
			gr.mu.Lock()
			if gr.down { // an earlier failover found no quorum, but the leader is back
				gr.down = false
				gr.mu.Unlock()
				g.event(gr.id, "leader_recovered", leaderURL)
				continue
			}
			gr.mu.Unlock()
			continue
		}
		misses++
		if misses < g.cfg.MissLimit {
			continue
		}
		misses = 0
		g.failover(gr)
	}
}

// failover promotes the most up-to-date reachable replica (highest last-entry
// epoch, then longest log: Raft's election restriction) under a strictly
// higher epoch. It refuses unless a majority of the group answers, because a
// committed entry is only guaranteed to be on some majority; promoting from a
// minority could silently drop it. The old leader is asked too: if it is alive
// but merely stepped down, it can vote and even be re-promoted.
func (g *Gateway) failover(gr *group) {
	gr.mu.Lock()
	gr.down = true
	old := gr.leader
	gr.mu.Unlock()
	g.event(gr.id, "leader_suspected", gr.replicas[old])
	g.reg.Counter("gateway_failovers_total", "leader failovers").Inc()

	type cand struct {
		i     int
		last  int64
		lastE int64
		ep    int64
	}
	var best *cand
	alive := 0
	maxEpoch := int64(0)
	c := &http.Client{Timeout: 300 * time.Millisecond}
	better := func(a, b *cand) bool {
		if a.lastE != b.lastE {
			return a.lastE > b.lastE
		}
		if a.last != b.last {
			return a.last > b.last
		}
		return b.i == old && a.i != old // on a tie, prefer moving off the suspected node
	}
	type stResp struct {
		i         int
		ok        bool
		Role      string `json:"role"`
		LastIndex int64  `json:"last_index"`
		LastEpoch int64  `json:"last_epoch"`
		Epoch     int64  `json:"epoch"`
	}
	// Ask every replica in parallel and decide as soon as a majority has
	// answered: a candidate at least as up-to-date as any majority holds every
	// committed entry, so a frozen replica cannot stall the failover.
	need := len(gr.replicas)/2 + 1
	ch := make(chan stResp, len(gr.replicas))
	for i := range gr.replicas {
		go func(i int, u string) {
			r := stResp{i: i}
			if resp, err := c.Get(u + "/status"); err == nil {
				r.ok = json.NewDecoder(resp.Body).Decode(&r) == nil
				resp.Body.Close()
			}
			ch <- r
		}(i, gr.replicas[i])
	}
	for got := 0; got < len(gr.replicas) && alive < need; got++ {
		st := <-ch
		if !st.ok {
			continue
		}
		i, u := st.i, gr.replicas[st.i]
		alive++
		if st.Epoch > maxEpoch {
			maxEpoch = st.Epoch
		}
		if i == old && st.Role == "leader" && st.Epoch >= gr.epoch {
			// a slow heartbeat, not a dead leader: keep it
			gr.mu.Lock()
			gr.down = false
			gr.mu.Unlock()
			g.event(gr.id, "failover_cancelled", u+" answered as leader")
			return
		}
		cd := &cand{i, st.LastIndex, st.LastEpoch, st.Epoch}
		if best == nil || better(cd, best) {
			best = cd
		}
	}
	if alive < need {
		g.event(gr.id, "failover_failed", fmt.Sprintf("no quorum: %d/%d replicas reachable", alive, len(gr.replicas)))
		g.reg.Counter("gateway_failover_refused_total", "failovers refused for lack of quorum").Inc()
		return
	}
	if best == nil {
		g.event(gr.id, "failover_failed", "no candidate")
		return
	}
	gr.mu.RLock()
	newEpoch := gr.epoch + 1
	gr.mu.RUnlock()
	if maxEpoch >= newEpoch {
		newEpoch = maxEpoch + 1
	}
	// Every other replica, including the old leader, is a peer: if the old
	// leader comes back it is fenced by the higher epoch, truncates any
	// uncommitted tail, and catches up as a follower.
	var peers []string
	for i, u := range gr.replicas {
		if i != best.i {
			peers = append(peers, u)
		}
	}
	body, _ := json.Marshal(map[string]any{"epoch": newEpoch, "peers": peers})
	resp, err := c.Post(gr.replicas[best.i]+"/promote", "application/json", bytes.NewReader(body))
	if err != nil || resp.StatusCode != 200 {
		if resp != nil {
			resp.Body.Close()
		}
		g.event(gr.id, "failover_failed", fmt.Sprint(err))
		return
	}
	resp.Body.Close()
	gr.mu.Lock()
	gr.leader, gr.epoch, gr.down = best.i, newEpoch, false
	gr.mu.Unlock()
	g.event(gr.id, "leader_promoted", fmt.Sprintf("%s epoch=%d last_index=%d last_epoch=%d", gr.replicas[best.i], newEpoch, best.last, best.lastE))
}

// ---------------- request path ----------------

func (g *Gateway) proxy(route string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		trace := r.Header.Get("X-Trace-Id")
		if trace == "" {
			trace = strconv.FormatUint(rand.Uint64(), 16)
		}
		w.Header().Set("X-Trace-Id", trace)
		body, _ := io.ReadAll(r.Body)
		var probe struct {
			Flight string `json:"flight"`
		}
		_ = json.Unmarshal(body, &probe)
		gr := g.groups[ShardFor(probe.Flight, len(g.groups))]
		prio, _ := strconv.Atoi(r.Header.Get("X-Priority"))
		// Within a priority class, confirms beat new holds: finishing a
		// booking that already owns a seat is worth more than starting one.
		prio = prio * 2
		if route == "hold" {
			prio++
		}

		code := 0
		defer func() {
			g.reg.Counter(fmt.Sprintf(`gateway_requests_total{route=%q,code="%d"}`, route, code), "requests").Inc()
			g.reg.Histogram("gateway_request_seconds", "end-to-end gateway latency").Observe(time.Since(start))
		}()

		if g.cfg.Admission {
			ws := time.Now()
			if err := gr.room.acquire(r.Context(), prio); err != nil {
				code = 429
				w.Header().Set("Retry-After", "1")
				http.Error(w, `{"status":"waiting_room_full"}`, 429)
				return
			}
			g.reg.Histogram("gateway_waiting_room_seconds", "time spent in waiting room").Observe(time.Since(ws))
			defer gr.room.release()
		}
		target, ok := gr.target(g.cfg.Mode)
		if !ok {
			code = 503
			w.Header().Set("Retry-After", "1")
			http.Error(w, `{"status":"failover_in_progress"}`, 503)
			return
		}
		req, _ := http.NewRequest("POST", target+"/"+route, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Trace-Id", trace)
		resp, err := g.client.Do(req)
		if err != nil {
			code = 502
			http.Error(w, `{"status":"upstream_error"}`, 502)
			return
		}
		defer resp.Body.Close()
		if r.Context().Err() != nil {
			// The core did the work but the client already gave up: wasted work.
			g.reg.Counter("gateway_wasted_work_total", "core work completed after client gave up").Inc()
		}
		code = resp.StatusCode
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}
}

func (g *Gateway) Run() error {
	if g.cfg.Failover && g.cfg.Mode == "safe" {
		for _, gr := range g.groups {
			go g.monitor(gr)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hold", g.proxy("hold"))
	mux.HandleFunc("POST /confirm", g.proxy("confirm"))
	mux.HandleFunc("GET /metrics", g.reg.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, _ *http.Request) {
		g.evMu.Lock()
		defer g.evMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g.events)
	})
	mux.HandleFunc("GET /topology", func(w http.ResponseWriter, _ *http.Request) {
		var out []map[string]any
		for _, gr := range g.groups {
			gr.mu.RLock()
			out = append(out, map[string]any{"shard": gr.id, "leader": gr.replicas[gr.leader], "epoch": gr.epoch, "down": gr.down})
			gr.mu.RUnlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	log.Printf("[gateway] %d shards mode=%s admission=%v failover=%v on %s", len(g.groups), g.cfg.Mode, g.cfg.Admission, g.cfg.Failover, g.cfg.Addr)
	srv := &http.Server{Addr: g.cfg.Addr, Handler: mux}
	return srv.ListenAndServe()
}
