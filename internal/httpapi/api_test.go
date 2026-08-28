package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/node"
	"github.com/jereenv/raftlet/internal/wal"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// These are integration tests: a real Raft driver, a real key-value state
// machine and the real HTTP handlers. Nothing is mocked, so a request that
// returns 200 genuinely went through consensus.
//
// Requests are made with httptest against Server.Handler() rather than through
// a listening socket. That keeps the tests fast and, more importantly, lets the
// redirect test assert on a Location header built from configured peer URLs
// without having to stand up real servers to point at.

const (
	// pollInterval and pollTimeout bound every wait in this file. Nothing here
	// sleeps for a fixed duration and hopes: a test either observes the
	// condition it needs or fails with a clear message.
	pollInterval = time.Millisecond
	pollTimeout  = 10 * time.Second

	// tickInterval is the driver's logical clock. Combined with the election
	// ticks below it makes an election take tens of milliseconds.
	tickInterval = time.Millisecond
)

// node1URL and node2URL are the client-facing base URLs the servers are
// configured with. They are never dialled; they only have to come back in a
// Location header.
const (
	node1URL = "http://node-1.raftlet.test:8080"
	node2URL = "http://node-2.raftlet.test:8080"
)

// fixedRand gives a node a constant election-timeout jitter, so that "which
// node wins the first election" is a property of the configuration rather than
// of a PRNG stream.
type fixedRand struct{ jitter int }

func (r fixedRand) IntN(n int) int {
	if n <= 0 {
		return 0
	}
	return r.jitter % n
}

// kvFSM adapts the key-value store to the driver's StateMachine interface.
type kvFSM struct {
	store *kv.Store
}

func (f *kvFSM) Apply(data []byte) (any, error) { return f.store.Apply(data) }
func (f *kvFSM) Snapshot() ([]byte, error)      { return f.store.Snapshot() }
func (f *kvFSM) Restore(data []byte) error      { return f.store.Restore(data) }

// memLog is an in-memory durable log. These tests never restart a node, so it
// only ever has to report "nothing was written yet" at startup; it still
// records everything it is handed, so the driver's persist-before-send ordering
// runs exactly as it does in production.
//
// Save is always called with the owning node's lock held, so no locking of its
// own is needed even though several goroutines drive the node.
type memLog struct {
	hardState *pb.HardState
	entries   []*pb.Entry
	snapshot  *pb.Snapshot
}

func newMemLog() *memLog { return &memLog{} }

func (m *memLog) Save(hs *pb.HardState, ents []*pb.Entry) error {
	if hs != nil {
		m.hardState = proto.Clone(hs).(*pb.HardState)
	}
	for _, e := range ents {
		m.entries = append(m.entries, proto.Clone(e).(*pb.Entry))
	}
	return nil
}

func (m *memLog) SaveSnapshot(snap *pb.Snapshot) error {
	m.snapshot = proto.Clone(snap).(*pb.Snapshot)
	return nil
}

func (m *memLog) Close() error { return nil }

// recovered is what a node starting from this log would replay. A fresh log
// recovers nothing, which is the only case these tests need.
func (m *memLog) recovered() *wal.State { return &wal.State{} }

// nopTransport discards outbound messages. It is used by the single-node and
// leaderless fixtures, which have nobody to talk to.
type nopTransport struct{}

func (nopTransport) Send([]*pb.Message) {}

// testNetwork delivers Raft messages between the nodes of a test cluster.
//
// Transport.Send is called with the sending node's lock held, so delivery has
// to be asynchronous: delivering inline would deadlock the moment a reply came
// back to the sender. Messages go onto a buffered channel that a pump goroutine
// drains, and a full queue drops rather than blocks - which is exactly what a
// real network is allowed to do, and what Raft is built to tolerate.
type testNetwork struct {
	mu    sync.RWMutex
	nodes map[uint64]*node.Node

	ch   chan *pb.Message
	done chan struct{}
}

func newTestNetwork() *testNetwork {
	return &testNetwork{
		nodes: make(map[uint64]*node.Node),
		ch:    make(chan *pb.Message, 4096),
		done:  make(chan struct{}),
	}
}

func (nw *testNetwork) register(id uint64, n *node.Node) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.nodes[id] = n
}

func (nw *testNetwork) send(msgs []*pb.Message) {
	for _, m := range msgs {
		select {
		case nw.ch <- m:
		default:
			// The queue is full; drop, as a congested network would.
		}
	}
}

func (nw *testNetwork) run(ctx context.Context) {
	defer close(nw.done)
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-nw.ch:
			nw.mu.RLock()
			n := nw.nodes[m.To]
			nw.mu.RUnlock()
			if n == nil {
				continue
			}
			// A shutting-down node returns ErrStopped; a peer would simply see
			// the message go unanswered.
			_ = n.Recv(m)
		}
	}
}

func (nw *testNetwork) transport() node.Transport { return netTransport{nw: nw} }

type netTransport struct {
	nw *testNetwork
}

func (t netTransport) Send(msgs []*pb.Message) { t.nw.send(msgs) }

// replica bundles everything a test needs to talk to one node.
type replica struct {
	id      uint64
	node    *node.Node
	store   *kv.Store
	handler http.Handler
}

// nodeOptions configures one replica built by newReplica.
type nodeOptions struct {
	id    uint64
	peers []uint64

	electionTick  int
	heartbeatTick int
	jitter        int

	transport node.Transport
	// peerURLs is the id-to-base-URL map the server redirects with.
	peerURLs map[uint64]string
}

// newReplica builds a node, its state machine and its HTTP handler. It does not
// start the node's clock; callers decide whether time passes at all.
func newReplica(t *testing.T, opts nodeOptions) *replica {
	t.Helper()

	if opts.electionTick == 0 {
		opts.electionTick = 10
	}
	if opts.heartbeatTick == 0 {
		opts.heartbeatTick = 1
	}
	if opts.transport == nil {
		opts.transport = nopTransport{}
	}

	store := kv.New()
	lg := newMemLog()

	n, err := node.New(node.Config{
		ID:            opts.id,
		Peers:         opts.peers,
		Log:           lg,
		Recovered:     lg.recovered(),
		FSM:           &kvFSM{store: store},
		Transport:     opts.transport,
		ElectionTick:  opts.electionTick,
		HeartbeatTick: opts.heartbeatTick,
		Rand:          fixedRand{jitter: opts.jitter},
	})
	if err != nil {
		t.Fatalf("build node %d: %v", opts.id, err)
	}

	srv, err := New(Config{
		Node:           n,
		Store:          store,
		Peers:          opts.peerURLs,
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("build server for node %d: %v", opts.id, err)
	}

	return &replica{id: opts.id, node: n, store: store, handler: srv.Handler()}
}

// runNode starts the node's logical clock and tears it down when the test ends.
func runNode(t *testing.T, n *node.Node) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := n.Run(ctx, tickInterval); err != nil {
			t.Errorf("node %d run: %v", n.ID(), err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		_ = n.Stop()
	})
}

// request describes one HTTP call.
type request struct {
	method  string
	path    string
	body    []byte
	headers map[string]string
}

func (r *replica) do(t *testing.T, req request) *httptest.ResponseRecorder {
	t.Helper()

	var body io.Reader
	if req.body != nil {
		body = bytes.NewReader(req.body)
	}
	httpReq := httptest.NewRequest(req.method, req.path, body)
	for k, v := range req.headers {
		httpReq.Header.Set(k, v)
	}

	rec := httptest.NewRecorder()
	r.handler.ServeHTTP(rec, httpReq)
	return rec
}

func (r *replica) put(t *testing.T, key, value string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	return r.do(t, request{method: http.MethodPut, path: "/kv/" + key, body: []byte(value), headers: headers})
}

func (r *replica) get(t *testing.T, key string) *httptest.ResponseRecorder {
	t.Helper()
	return r.do(t, request{method: http.MethodGet, path: "/kv/" + key})
}

func (r *replica) del(t *testing.T, key string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	return r.do(t, request{method: http.MethodDelete, path: "/kv/" + key, headers: headers})
}

func (r *replica) cas(t *testing.T, key string, body string) *httptest.ResponseRecorder {
	t.Helper()
	return r.do(t, request{method: http.MethodPost, path: "/kv/" + key + "/cas", body: []byte(body)})
}

func (r *replica) status(t *testing.T) statusResponse {
	t.Helper()
	rec := r.do(t, request{method: http.MethodGet, path: "/status"})
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /status = %d, want 200", rec.Code)
	}
	return decodeJSON[statusResponse](t, rec)
}

// waitForLeader polls /status until this node reports the state the caller is
// waiting for. Polling with a deadline rather than sleeping a fixed amount is
// what keeps these tests from being flaky on a loaded machine.
func (r *replica) waitForStatus(t *testing.T, what string, ok func(statusResponse) bool) statusResponse {
	t.Helper()

	deadline := time.Now().Add(pollTimeout)
	var last statusResponse
	for time.Now().Before(deadline) {
		last = r.status(t)
		if ok(last) {
			return last
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("timed out waiting for node %d to be %s; last status: %+v", r.id, what, last)
	return last
}

func (r *replica) waitForLeadership(t *testing.T) {
	t.Helper()
	r.waitForStatus(t, "leader", func(st statusResponse) bool {
		// Applied must have caught up with Commit as well: until the leader has
		// applied its own no-op it cannot answer a read.
		return st.State == "leader" && st.Leader == r.id && st.Applied >= st.Commit
	})
}

func decodeJSON[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()

	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %T from %q: %v", out, rec.Body.String(), err)
	}
	return out
}

func requireCode(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, want, strings.TrimSpace(rec.Body.String()))
	}
}

// newSingleNodeFixture returns a one-node cluster that has already elected
// itself. A single node is its own quorum, so every write commits without any
// network involvement, which makes it the right fixture for testing the
// handlers themselves.
func newSingleNodeFixture(t *testing.T) *replica {
	t.Helper()

	r := newReplica(t, nodeOptions{
		id:       1,
		peers:    []uint64{1},
		peerURLs: map[uint64]string{1: node1URL},
	})
	runNode(t, r.node)
	r.waitForLeadership(t)
	return r
}

// TestPutAndGet covers the basic write-then-read round trip, and the detail
// that makes a Put self-describing: it reports what the key held before, so a
// client can tell a create from an overwrite without a second request.
func TestPutAndGet(t *testing.T) {
	r := newSingleNodeFixture(t)

	rec := r.put(t, "alpha", "one", nil)
	requireCode(t, rec, http.StatusOK)
	first := decodeJSON[writeResponse](t, rec)
	if !first.OK {
		t.Fatalf("put reported ok=false: %+v", first)
	}
	if first.Found {
		t.Fatalf("put on a fresh key reported found=true (previous %q)", first.Previous)
	}
	if first.Key != "alpha" {
		t.Fatalf("key = %q, want %q", first.Key, "alpha")
	}

	rec = r.get(t, "alpha")
	requireCode(t, rec, http.StatusOK)
	if got := decodeJSON[valueResponse](t, rec); got.Value != "one" || got.Key != "alpha" {
		t.Fatalf("get = %+v, want key alpha value one", got)
	}

	rec = r.put(t, "alpha", "two", nil)
	requireCode(t, rec, http.StatusOK)
	second := decodeJSON[writeResponse](t, rec)
	if !second.OK || !second.Found {
		t.Fatalf("overwrite reported %+v, want ok and found", second)
	}
	if second.Previous != "one" {
		t.Fatalf("previous = %q, want %q", second.Previous, "one")
	}

	rec = r.get(t, "alpha")
	requireCode(t, rec, http.StatusOK)
	if got := decodeJSON[valueResponse](t, rec).Value; got != "two" {
		t.Fatalf("value after overwrite = %q, want %q", got, "two")
	}
}

// TestGetMissingKey checks that "no such key" is a 404 with a machine-readable
// body, not an empty 200 that a client could mistake for an empty value.
func TestGetMissingKey(t *testing.T) {
	r := newSingleNodeFixture(t)

	rec := r.get(t, "nothing-here")
	requireCode(t, rec, http.StatusNotFound)

	body := decodeJSON[errorResponse](t, rec)
	if body.Error == "" {
		t.Fatal("404 response carried no error message")
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
}

// TestDelete checks the two things a delete has to report: whether it changed
// anything, and what was there before.
func TestDelete(t *testing.T) {
	r := newSingleNodeFixture(t)

	requireCode(t, r.put(t, "doomed", "value", nil), http.StatusOK)

	rec := r.del(t, "doomed", nil)
	requireCode(t, rec, http.StatusOK)
	deleted := decodeJSON[writeResponse](t, rec)
	if !deleted.OK || !deleted.Found {
		t.Fatalf("delete of an existing key reported %+v, want ok and found", deleted)
	}
	if deleted.Previous != "value" {
		t.Fatalf("previous = %q, want %q", deleted.Previous, "value")
	}

	requireCode(t, r.get(t, "doomed"), http.StatusNotFound)

	// Deleting something that is not there is not an error: the caller's goal
	// state has been reached. It is reported with ok=false so the caller can
	// still tell that nothing changed.
	rec = r.del(t, "doomed", nil)
	requireCode(t, rec, http.StatusOK)
	again := decodeJSON[writeResponse](t, rec)
	if again.OK || again.Found {
		t.Fatalf("delete of a missing key reported %+v, want neither ok nor found", again)
	}
}

// TestCompareAndSwap covers the conditional write. A CAS that does not fire is
// a precondition failure (412), not a server error: the client's view of the
// key was simply stale.
func TestCompareAndSwap(t *testing.T) {
	r := newSingleNodeFixture(t)

	t.Run("expect_absent creates a key", func(t *testing.T) {
		rec := r.cas(t, "cas-key", `{"expect_absent":true,"value":"first"}`)
		requireCode(t, rec, http.StatusOK)
		if got := decodeJSON[writeResponse](t, rec); !got.OK || got.Found {
			t.Fatalf("cas = %+v, want ok and not found", got)
		}
	})

	t.Run("expect_absent fails once the key exists", func(t *testing.T) {
		rec := r.cas(t, "cas-key", `{"expect_absent":true,"value":"second"}`)
		requireCode(t, rec, http.StatusPreconditionFailed)
		got := decodeJSON[writeResponse](t, rec)
		if got.OK {
			t.Fatalf("cas = %+v, want ok=false", got)
		}
		if !got.Found || got.Previous != "first" {
			t.Fatalf("cas = %+v, want the existing value %q reported back", got, "first")
		}
	})

	t.Run("a matching expectation swaps", func(t *testing.T) {
		rec := r.cas(t, "cas-key", `{"expected":"first","value":"second"}`)
		requireCode(t, rec, http.StatusOK)
		if got := decodeJSON[writeResponse](t, rec); !got.OK || got.Previous != "first" {
			t.Fatalf("cas = %+v, want ok with previous %q", got, "first")
		}
		if got := decodeJSON[valueResponse](t, r.get(t, "cas-key")).Value; got != "second" {
			t.Fatalf("value after cas = %q, want %q", got, "second")
		}
	})

	t.Run("a stale expectation is rejected", func(t *testing.T) {
		rec := r.cas(t, "cas-key", `{"expected":"first","value":"third"}`)
		requireCode(t, rec, http.StatusPreconditionFailed)
		if got := decodeJSON[writeResponse](t, rec); got.OK {
			t.Fatalf("cas = %+v, want ok=false", got)
		}
		// The value must be untouched: a failed CAS writes nothing.
		if got := decodeJSON[valueResponse](t, r.get(t, "cas-key")).Value; got != "second" {
			t.Fatalf("value after a failed cas = %q, want it unchanged at %q", got, "second")
		}
	})

	t.Run("expect_absent with an expected value is a bad request", func(t *testing.T) {
		// The two conditions contradict each other, so the request cannot be
		// given a meaning. Guessing one would silently do the wrong thing.
		rec := r.cas(t, "cas-key", `{"expect_absent":true,"expected":"second","value":"fourth"}`)
		requireCode(t, rec, http.StatusBadRequest)
		if got := decodeJSON[errorResponse](t, rec); got.Error == "" {
			t.Fatal("400 response carried no error message")
		}
	})
}

// TestStatusAndHealth checks the two endpoints an operator and a load balancer
// depend on.
func TestStatusAndHealth(t *testing.T) {
	r := newSingleNodeFixture(t)

	requireCode(t, r.put(t, "s1", "a", nil), http.StatusOK)
	requireCode(t, r.put(t, "s2", "b", nil), http.StatusOK)

	st := r.status(t)
	if st.ID != 1 {
		t.Fatalf("status id = %d, want 1", st.ID)
	}
	if st.State != "leader" {
		t.Fatalf("status state = %q, want leader", st.State)
	}
	if st.Term == 0 {
		t.Fatal("status term = 0; an elected leader is always at a non-zero term")
	}
	if st.Keys != 2 {
		t.Fatalf("status keys = %d, want 2", st.Keys)
	}
	if st.LeaderURL != node1URL {
		t.Fatalf("status leader_url = %q, want %q", st.LeaderURL, node1URL)
	}

	rec := r.do(t, request{method: http.MethodGet, path: "/healthz"})
	requireCode(t, rec, http.StatusOK)
	if got := strings.TrimSpace(rec.Body.String()); got != "ok" {
		t.Fatalf("healthz body = %q, want %q", got, "ok")
	}
}

// TestRequestValidation covers the input the server must refuse. Every case
// here is something that would otherwise turn a client mistake into either an
// unbounded allocation or a silently wrong result.
func TestRequestValidation(t *testing.T) {
	r := newSingleNodeFixture(t)

	t.Run("oversized body", func(t *testing.T) {
		// One byte over the limit. A value that cannot be bounded cannot be
		// replicated safely, so it is rejected before it reaches the log.
		oversized := bytes.Repeat([]byte("a"), maxValueBytes+1)
		rec := r.do(t, request{method: http.MethodPut, path: "/kv/big", body: oversized})
		requireCode(t, rec, http.StatusBadRequest)
		if got := decodeJSON[errorResponse](t, rec).Error; !strings.Contains(got, "limit") {
			t.Fatalf("error = %q, want it to mention the limit", got)
		}

		// A body exactly at the limit is still accepted, so the check is a
		// boundary and not an off-by-one that rejects valid writes.
		atLimit := bytes.Repeat([]byte("a"), maxValueBytes)
		requireCode(t, r.do(t, request{method: http.MethodPut, path: "/kv/big", body: atLimit}), http.StatusOK)
	})

	t.Run("malformed cas json", func(t *testing.T) {
		rec := r.cas(t, "broken", `{"expected": `)
		requireCode(t, rec, http.StatusBadRequest)
		if got := decodeJSON[errorResponse](t, rec).Error; !strings.Contains(got, "JSON") {
			t.Fatalf("error = %q, want it to mention the JSON body", got)
		}
	})

	t.Run("client id without sequence", func(t *testing.T) {
		// Half an identity is worse than none: the server would have no way to
		// de-duplicate, but the client would believe it was protected.
		rec := r.put(t, "ident", "v", map[string]string{clientIDHeader: "5"})
		requireCode(t, rec, http.StatusBadRequest)
	})

	t.Run("sequence without client id", func(t *testing.T) {
		rec := r.put(t, "ident", "v", map[string]string{seqHeader: "1"})
		requireCode(t, rec, http.StatusBadRequest)
	})

	t.Run("zero client id", func(t *testing.T) {
		// Zero is the state machine's "no session" sentinel, so accepting it
		// would silently disable de-duplication for that client.
		rec := r.put(t, "ident", "v", map[string]string{clientIDHeader: "0", seqHeader: "1"})
		requireCode(t, rec, http.StatusBadRequest)
	})

	t.Run("non-numeric identity", func(t *testing.T) {
		rec := r.put(t, "ident", "v", map[string]string{clientIDHeader: "abc", seqHeader: "1"})
		requireCode(t, rec, http.StatusBadRequest)
	})
}

// TestExactlyOnceHeaders is the point of the identity headers: a client that
// retries after a timeout must not have its command applied twice.
//
// The proof uses a delete, because a delete is not idempotent as far as its
// *answer* is concerned. Applied once it reports found=true and returns the old
// value; applied a second time it would report found=false. Getting the same
// answer twice therefore means the command really was applied once.
func TestExactlyOnceHeaders(t *testing.T) {
	r := newSingleNodeFixture(t)

	requireCode(t, r.put(t, "once", "original", nil), http.StatusOK)

	identity := map[string]string{clientIDHeader: "42", seqHeader: "7"}

	first := r.del(t, "once", identity)
	requireCode(t, first, http.StatusOK)
	if got := decodeJSON[writeResponse](t, first); !got.OK || !got.Found || got.Previous != "original" {
		t.Fatalf("first delete = %+v, want ok, found and previous %q", got, "original")
	}

	second := r.del(t, "once", identity)
	requireCode(t, second, http.StatusOK)

	if first.Code != second.Code || first.Body.String() != second.Body.String() {
		t.Fatalf("retry produced a different answer:\n  first:  %d %s\n  second: %d %s",
			first.Code, strings.TrimSpace(first.Body.String()),
			second.Code, strings.TrimSpace(second.Body.String()))
	}

	// A retry that used a fresh sequence number would be a genuinely new
	// command, and would see the key already gone.
	fresh := r.del(t, "once", map[string]string{clientIDHeader: "42", seqHeader: "8"})
	requireCode(t, fresh, http.StatusOK)
	if got := decodeJSON[writeResponse](t, fresh); got.OK || got.Found {
		t.Fatalf("new-sequence delete = %+v, want neither ok nor found", got)
	}
}

// TestFollowerRedirectsWrites covers how a write that lands on the wrong node is
// handled. The follower answers with a redirect rather than proxying, so the
// client learns which node actually holds its write; a leader never redirects,
// which is what makes a redirect loop impossible.
func TestFollowerRedirectsWrites(t *testing.T) {
	peers := []uint64{1, 2}
	peerURLs := map[uint64]string{1: node1URL, 2: node2URL}

	nw := newTestNetwork()

	// Node 1 times out quickly and wins. Node 2 is given an election timeout it
	// cannot reach within the test, so leadership cannot move underneath the
	// assertions and make this test flaky.
	leader := newReplica(t, nodeOptions{
		id: 1, peers: peers, electionTick: 10, heartbeatTick: 1,
		transport: nw.transport(), peerURLs: peerURLs,
	})
	follower := newReplica(t, nodeOptions{
		id: 2, peers: peers, electionTick: 2000, heartbeatTick: 1,
		transport: nw.transport(), peerURLs: peerURLs,
	})
	nw.register(leader.id, leader.node)
	nw.register(follower.id, follower.node)

	ctx, cancel := context.WithCancel(context.Background())
	go nw.run(ctx)
	t.Cleanup(func() {
		cancel()
		<-nw.done
	})

	runNode(t, leader.node)
	runNode(t, follower.node)

	leader.waitForLeadership(t)
	follower.waitForStatus(t, "a follower that knows the leader", func(st statusResponse) bool {
		return st.State == "follower" && st.Leader == leader.id
	})

	t.Run("a follower redirects", func(t *testing.T) {
		rec := follower.put(t, "redirected", "value", nil)
		requireCode(t, rec, http.StatusTemporaryRedirect)

		// 307 preserves the method and body, so the client's PUT stays a PUT.
		if got, want := rec.Header().Get("Location"), node1URL+"/kv/redirected"; got != want {
			t.Fatalf("Location = %q, want %q", got, want)
		}
		body := decodeJSON[errorResponse](t, rec)
		if body.Leader != node1URL {
			t.Fatalf("body leader = %q, want %q", body.Leader, node1URL)
		}
		if !strings.Contains(body.Error, "not the leader") {
			t.Fatalf("body error = %q, want it to say this node is not the leader", body.Error)
		}
	})

	t.Run("a leader never redirects", func(t *testing.T) {
		rec := leader.put(t, "direct", "value", nil)
		requireCode(t, rec, http.StatusOK)
		if loc := rec.Header().Get("Location"); loc != "" {
			t.Fatalf("the leader set Location = %q; it must never redirect", loc)
		}
		if got := decodeJSON[writeResponse](t, rec); !got.OK {
			t.Fatalf("leader write = %+v, want ok", got)
		}
	})

	t.Run("the redirected write reaches the leader", func(t *testing.T) {
		// Following the redirect by hand must succeed, which is what makes the
		// redirect useful rather than merely correct.
		rec := leader.put(t, "redirected", "value", nil)
		requireCode(t, rec, http.StatusOK)
	})
}

// TestWriteWithoutAKnownLeaderIsUnavailable covers the startup and partition
// case: a node that has no idea who leads cannot redirect and must not accept
// the write itself. 503 tells the client to retry, which is the only honest
// answer available.
func TestWriteWithoutAKnownLeaderIsUnavailable(t *testing.T) {
	// A three-node cluster whose only member is never ticked: no election can
	// ever start, so Lead stays unset.
	r := newReplica(t, nodeOptions{
		id:       1,
		peers:    []uint64{1, 2, 3},
		peerURLs: map[uint64]string{1: node1URL, 2: node2URL},
	})
	t.Cleanup(func() { _ = r.node.Stop() })

	if st := r.status(t); st.State != "follower" || st.Leader != 0 {
		t.Fatalf("status = %+v, want a follower with no leader", st)
	}

	rec := r.put(t, "unavailable", "value", nil)
	requireCode(t, rec, http.StatusServiceUnavailable)
	if got := decodeJSON[errorResponse](t, rec); !strings.Contains(got.Error, "no leader") {
		t.Fatalf("error = %q, want it to say no leader is known", got.Error)
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Fatalf("Location = %q, want it unset when there is nowhere to redirect to", loc)
	}

	// A read cannot be served either: without a leader there is no way to
	// establish a read index, so serving local state would not be linearizable.
	rec = r.get(t, "unavailable")
	requireCode(t, rec, http.StatusServiceUnavailable)
}

// TestConcurrentWritesAllCommit is a small sanity check that the handlers are
// safe to use from many goroutines at once, which is how net/http will call
// them. It is the case the race detector is most likely to catch something in.
func TestConcurrentWritesAllCommit(t *testing.T) {
	r := newSingleNodeFixture(t)

	const writers = 8
	var wg sync.WaitGroup
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("concurrent-%d", i)
			rec := r.put(t, key, key, map[string]string{
				clientIDHeader: fmt.Sprint(i + 1),
				seqHeader:      "1",
			})
			if rec.Code != http.StatusOK {
				t.Errorf("put %s = %d, want 200 (body %s)", key, rec.Code, strings.TrimSpace(rec.Body.String()))
			}
		}(i)
	}
	wg.Wait()

	for i := 0; i < writers; i++ {
		key := fmt.Sprintf("concurrent-%d", i)
		rec := r.get(t, key)
		requireCode(t, rec, http.StatusOK)
		if got := decodeJSON[valueResponse](t, rec).Value; got != key {
			t.Fatalf("get %s = %q, want %q", key, got, key)
		}
	}
}
