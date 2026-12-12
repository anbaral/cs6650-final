package shard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// swappable lets us create servers (and so know their URLs) before the nodes
// that need those URLs as peers, and lets a test "partition" a node.
type swappable struct {
	h    atomic.Pointer[http.Handler]
	down atomic.Bool
}

func (s *swappable) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.down.Load() {
		http.Error(w, "partitioned", http.StatusServiceUnavailable)
		return
	}
	(*s.h.Load()).ServeHTTP(w, r)
}

type replica struct {
	node *Node
	url  string
	sw   *swappable
}

func newGroup(t *testing.T, n int) []*replica {
	t.Helper()
	reps := make([]*replica, n)
	for i := range reps {
		sw := &swappable{}
		srv := httptest.NewServer(sw)
		t.Cleanup(srv.Close)
		reps[i] = &replica{url: srv.URL, sw: sw}
	}
	for i, r := range reps {
		var peers []string
		for j, o := range reps {
			if j != i {
				peers = append(peers, o.url)
			}
		}
		r.node = New(Config{ID: fmt.Sprintf("r%d", i), Peers: peers, Leader: i == 0, Mode: "safe",
			Seats: 20, CommitDelay: time.Millisecond, HoldTTL: time.Minute})
		h := r.node.Handler()
		r.sw.h.Store(&h)
	}
	return reps
}

func post(t *testing.T, url string, v any) (int, Result) {
	t.Helper()
	b, _ := json.Marshal(v)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	var r Result
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r
}

func book(t *testing.T, url, passenger string) (Result, bool) {
	code, h := post(t, url+"/hold", holdReq{Flight: "F1", Passenger: passenger, IdemKey: passenger + "|h"})
	if code != 200 || !h.OK {
		return h, false
	}
	code, c := post(t, url+"/confirm", confirmReq{Flight: "F1", HoldID: h.HoldID, Passenger: passenger, IdemKey: passenger + "|c"})
	return c, code == 200 && c.OK
}

func promote(t *testing.T, r *replica, epoch int64, peers ...*replica) {
	t.Helper()
	var urls []string
	for _, p := range peers {
		urls = append(urls, p.url)
	}
	b, _ := json.Marshal(promoteReq{Epoch: epoch, Peers: urls})
	resp, err := http.Post(r.url+"/promote", "application/json", bytes.NewReader(b))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("promote: %v %v", err, resp)
	}
	resp.Body.Close()
}

func seats(n *Node) []SeatRecord {
	rec := httptest.NewRecorder()
	n.handleDump(rec, nil)
	var out []SeatRecord
	_ = json.NewDecoder(rec.Body).Decode(&out)
	sort.Slice(out, func(i, j int) bool { return out[i].Seat < out[j].Seat })
	return out
}

func waitConverged(t *testing.T, reps []*replica) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		same := true
		first := seats(reps[0].node)
		li := reps[0].node.lastIndex()
		for _, r := range reps[1:] {
			if r.node.lastIndex() != li || !reflect.DeepEqual(seats(r.node), first) {
				same = false
			}
		}
		if same {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, r := range reps {
		t.Logf("%s last_index=%d seats=%v", r.node.cfg.ID, r.node.lastIndex(), seats(r.node))
	}
	t.Fatal("replicas did not converge")
}

// A deposed leader that comes back must not acknowledge anything, and must end
// up identical to the new leader.
func TestStaleLeaderFencedThenRejoins(t *testing.T) {
	g := newGroup(t, 3)
	for i := 0; i < 5; i++ {
		if _, ok := book(t, g[0].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d failed", i)
		}
	}
	waitConverged(t, g)

	// Partition the old leader from everyone, promote r1.
	g[0].sw.down.Store(true)
	promote(t, g[1], 2, g[2], g[0])
	for i := 5; i < 10; i++ {
		if _, ok := book(t, g[1].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d on new leader failed", i)
		}
	}

	// The old leader still thinks it leads epoch 1. Talk to it directly (it can
	// reach its peers again, but clients' writes must still be refused).
	g[0].sw.down.Store(false)
	var acked atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: fmt.Sprintf("stale%d", i), IdemKey: fmt.Sprintf("stale%d", i)})
			if code == 200 && r.OK {
				acked.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if acked.Load() != 0 {
		t.Fatalf("stale leader acknowledged %d writes", acked.Load())
	}

	// More writes on the new leader drive the old one to rejoin and catch up.
	for i := 10; i < 12; i++ {
		if _, ok := book(t, g[1].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d after rejoin failed", i)
		}
	}
	waitConverged(t, g)
	g[0].node.mu.Lock()
	role, ep := g[0].node.role, g[0].node.epoch
	g[0].node.mu.Unlock()
	if role != "follower" || ep != 2 {
		t.Fatalf("old leader role=%s epoch=%d, want follower/2", role, ep)
	}
	sold := 0
	for _, s := range seats(g[1].node) {
		if s.Status == "sold" {
			sold++
		}
	}
	if sold != 12 {
		t.Fatalf("sold=%d want 12", sold)
	}
}

// A follower holding a divergent, uncommitted tail from an old epoch must
// discard it and rebuild its state from the new leader's log.
func TestFollowerTruncatesDivergentTail(t *testing.T) {
	f := New(Config{ID: "f", Mode: "safe", Seats: 10, HoldTTL: time.Minute})
	h := f.Handler()
	send := func(req replicateReq) replicateResp {
		b, _ := json.Marshal(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/replicate", bytes.NewReader(b)))
		var rr replicateResp
		_ = json.NewDecoder(rec.Body).Decode(&rr)
		return rr
	}
	hold := func(idx, ep int64, seat int, who string) Op {
		return Op{Index: idx, Epoch: ep, Type: "hold", Flight: "F", Seat: seat, HoldID: who, Passenger: who,
			Expiry: time.Now().Add(time.Minute).UnixNano(), IdemKey: who, Result: &Result{OK: true, HoldID: who}}
	}
	// epoch 1: entries 1..3; entry 3 was never committed by the old leader
	if rr := send(replicateReq{Epoch: 1, Entries: []Op{hold(1, 1, 0, "a"), hold(2, 1, 1, "b"), hold(3, 1, 2, "stale")}}); !rr.OK || rr.LastIndex != 3 {
		t.Fatalf("initial append: %+v", rr)
	}
	// epoch 2 leader with a log matching 1..2 sends an epoch-2 entry at 3 and 4
	rr := send(replicateReq{Epoch: 2, PrevIndex: 2, PrevEpoch: 1, Entries: []Op{hold(3, 2, 5, "c"), hold(4, 2, 6, "d")}})
	if !rr.OK || rr.LastIndex != 4 {
		t.Fatalf("conflicting append: %+v", rr)
	}
	got := map[int]string{}
	for _, s := range seats(f) {
		got[s.Seat] = s.Passenger
	}
	want := map[int]string{0: "a", 1: "b", 5: "c", 6: "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("state after truncation = %v, want %v", got, want)
	}
	f.mu.Lock()
	_, staleIdem := f.idem["stale"]
	f.mu.Unlock()
	if staleIdem {
		t.Fatal("idempotency entry from the discarded tail survived")
	}
	if v := f.reg.Counter("shard_truncated_entries_total", "").Value(); v != 1 {
		t.Fatalf("truncated counter=%d want 1", v)
	}
}

func TestPrefixMismatchAndStaleEpochRejected(t *testing.T) {
	f := New(Config{ID: "f", Mode: "safe", Seats: 10, HoldTTL: time.Minute})
	h := f.Handler()
	send := func(req replicateReq) replicateResp {
		b, _ := json.Marshal(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/replicate", bytes.NewReader(b)))
		var rr replicateResp
		_ = json.NewDecoder(rec.Body).Decode(&rr)
		return rr
	}
	op := func(i, ep int64) Op { return Op{Index: i, Epoch: ep, Type: "release", Flight: "F"} }
	send(replicateReq{Epoch: 1, Entries: []Op{op(1, 1), op(2, 1), op(3, 1)}})
	send(replicateReq{Epoch: 2, PrevIndex: 3, PrevEpoch: 1, Entries: []Op{op(4, 2)}})

	// gap: leader thinks we have index 9
	if rr := send(replicateReq{Epoch: 2, PrevIndex: 9, PrevEpoch: 2}); rr.OK || rr.LastIndex != 4 {
		t.Fatalf("gap: %+v", rr)
	}
	// epoch-3 leader whose entry 4 has epoch 3: we must reject and hint before our epoch-2 run
	if rr := send(replicateReq{Epoch: 3, PrevIndex: 4, PrevEpoch: 3}); rr.OK || rr.LastIndex != 3 {
		t.Fatalf("mismatch: %+v", rr)
	}
	// an old epoch-1 leader is fenced
	if rr := send(replicateReq{Epoch: 1, PrevIndex: 4, PrevEpoch: 2}); rr.OK || rr.Epoch != 3 {
		t.Fatalf("stale epoch: %+v", rr)
	}
	// a heartbeat reporting success must not claim our unmatched tail
	if rr := send(replicateReq{Epoch: 3, PrevIndex: 2, PrevEpoch: 1}); !rr.OK || rr.LastIndex != 2 {
		t.Fatalf("heartbeat matched index: %+v", rr)
	}
}

// A leader that cannot reach a majority must not ack, and must leave its log
// consistent with its state (the unacked entry is dropped).
func TestNoMajorityStepsDownCleanly(t *testing.T) {
	g := newGroup(t, 3)
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("first booking failed")
	}
	waitConverged(t, g)
	before := g[0].node.lastIndex()
	g[1].sw.down.Store(true)
	g[2].sw.down.Store(true)
	code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p1", IdemKey: "p1"})
	if code == 200 && r.OK {
		t.Fatal("hold acknowledged without a majority")
	}
	if li := g[0].node.lastIndex(); li != before {
		t.Fatalf("unacked entry left in log: last_index %d -> %d", before, li)
	}
	g[0].node.mu.Lock()
	role := g[0].node.role
	g[0].node.mu.Unlock()
	if role != "stepped_down" {
		t.Fatalf("role=%s want stepped_down", role)
	}
	// Followers come back, a new leader is chosen, everyone converges.
	g[1].sw.down.Store(false)
	g[2].sw.down.Store(false)
	promote(t, g[1], 2, g[0], g[2])
	if _, ok := book(t, g[1].url, "p2"); !ok {
		t.Fatal("booking on new leader failed")
	}
	waitConverged(t, g)
}
