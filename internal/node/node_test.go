package node

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/internal/wal"
	"github.com/jereenv/raftlet/proto/kvpb"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// These are integration tests for the driver: a real Raft core, a real key-value
// state machine and (where durability is the point) the real on-disk WAL, wired
// together by an in-test transport.
//
// The harness runs the whole cluster in the test's own goroutine. Nothing is
// concurrent, nothing sleeps, and a message is only delivered when the harness
// chooses to deliver it, so every run is deterministic and a failure is
// reproducible rather than a coin flip.
//
// internal/simulation does the same thing at a much larger scale, but it imports
// this package, so importing it here would create a cycle. Hence the small
// private harness below.

// maxDrainRounds bounds how many request/response rounds one delivery pass may
// take. Raft always settles; a run that does not means the code under test is
// looping, and failing loudly beats hanging until the test binary times out.
const maxDrainRounds = 500

// fixedRand gives every node a distinct, constant election-timeout jitter.
//
// The real jitter is randomized to break vote splits. In a test that randomness
// is a liability: it makes "which node wins" depend on a PRNG stream that any
// unrelated edit can shift. Fixing it per node makes the lowest id always time
// out first, so the leader is predictable.
type fixedRand struct{ jitter int }

func (r fixedRand) IntN(n int) int {
	if n <= 0 {
		return 0
	}
	return r.jitter % n
}

// testFSM adapts the real key-value store to the driver's StateMachine
// interface. Using the real store rather than a stub is deliberate: the tests
// below assert on *kvpb.Result values and on snapshot bytes, which only means
// something if the state machine is the production one.
type testFSM struct {
	store *kv.Store
}

func (f *testFSM) Apply(data []byte) (any, error) { return f.store.Apply(data) }
func (f *testFSM) Snapshot() ([]byte, error)      { return f.store.Snapshot() }
func (f *testFSM) Restore(data []byte) error      { return f.store.Restore(data) }

// testLog is a durable log that can also report what a restarting node would
// recover from it. The driver only needs DurableLog; the harness additionally
// needs the replay result in order to rebuild a Node.
type testLog interface {
	DurableLog

	// recovered returns the state a node starting from this log would see.
	recovered() *wal.State
}

// memLog is an in-memory stand-in for the WAL, used by the tests that are not
// about durability. It behaves like a disk and not like memory: dropping the
// Node keeps everything that reached the log, so a "restart" genuinely has to
// go through the replay path.
type memLog struct {
	hardState *pb.HardState
	entries   []*pb.Entry
	snapshot  *pb.Snapshot
}

func newMemLog() *memLog { return &memLog{} }

// Save deep-copies what it is given, so that a later mutation by the caller
// cannot retroactively change what was "written".
func (m *memLog) Save(hs *pb.HardState, ents []*pb.Entry) error {
	if hs != nil {
		m.hardState = proto.Clone(hs).(*pb.HardState)
	}
	for _, e := range ents {
		m.entries = appendDurable(m.entries, proto.Clone(e).(*pb.Entry))
	}
	return nil
}

func (m *memLog) SaveSnapshot(snap *pb.Snapshot) error {
	if snap == nil || snap.GetMetadata().GetIndex() == 0 {
		return errors.New("memlog: refusing to save an empty snapshot")
	}
	if m.snapshot != nil && snap.GetMetadata().GetIndex() < m.snapshot.GetMetadata().GetIndex() {
		return nil
	}
	m.snapshot = proto.Clone(snap).(*pb.Snapshot)

	// A snapshot makes the log prefix it covers redundant, exactly as the real
	// WAL releases the segments below it.
	index := snap.GetMetadata().GetIndex()
	kept := m.entries[:0]
	for _, e := range m.entries {
		if e.Index > index {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

// Close is a no-op: crashing a process does not erase its disk.
func (m *memLog) Close() error { return nil }

func (m *memLog) recovered() *wal.State {
	st := &wal.State{Entries: make([]*pb.Entry, 0, len(m.entries))}
	if m.hardState != nil {
		st.HardState = proto.Clone(m.hardState).(*pb.HardState)
	}
	if m.snapshot != nil {
		st.Snapshot = proto.Clone(m.snapshot).(*pb.Snapshot)
	}
	for _, e := range m.entries {
		st.Entries = append(st.Entries, proto.Clone(e).(*pb.Entry))
	}
	return st
}

func (m *memLog) snapshotIndex() uint64 { return m.snapshot.GetMetadata().GetIndex() }

// appendDurable mirrors the WAL's replay rule: Raft rewrites conflicting
// suffixes, so an entry at an index already held replaces it and everything
// after it.
func appendDurable(ents []*pb.Entry, e *pb.Entry) []*pb.Entry {
	if n := len(ents); n > 0 && e.Index <= ents[n-1].Index {
		if e.Index <= ents[0].Index {
			ents = ents[:0]
		} else {
			ents = ents[:e.Index-ents[0].Index]
		}
	}
	return append(ents, e)
}

// diskLog is the real on-disk write-ahead log. Only the crash-recovery test
// uses it, because it is the only test whose subject is durability.
type diskLog struct {
	dir   string
	w     *wal.WAL
	state *wal.State
}

func openDiskLog(t *testing.T, dir string) *diskLog {
	t.Helper()
	w, state, err := wal.Open(dir)
	if err != nil {
		t.Fatalf("open wal at %s: %v", dir, err)
	}
	return &diskLog{dir: dir, w: w, state: state}
}

func (l *diskLog) Save(hs *pb.HardState, ents []*pb.Entry) error { return l.w.Save(hs, ents) }
func (l *diskLog) SaveSnapshot(snap *pb.Snapshot) error          { return l.w.SaveSnapshot(snap) }
func (l *diskLog) Close() error                                  { return l.w.Close() }
func (l *diskLog) recovered() *wal.State                         { return l.state }

// testTransport is the driver's Transport. It does not deliver anything: it
// hands the message to the harness, which delivers it later, in the test's own
// goroutine. Send is called while the sending node holds its lock, so anything
// that tried to deliver inline would deadlock the moment a reply came back.
type testTransport struct {
	h    *harness
	from uint64
}

func (t *testTransport) Send(msgs []*pb.Message) { t.h.enqueue(msgs) }

// appliedEntry is one observation from the OnApply hook, flattened so that
// tests can compare applied streams without comparing protobuf messages.
type appliedEntry struct {
	index uint64
	term  uint64
	kind  pb.EntryType
	data  string
}

// harnessConfig describes the cluster a test wants.
type harnessConfig struct {
	// peers is the full static membership. Every node is configured with it,
	// whether or not it is actually running.
	peers []uint64
	// running lists the ids to start immediately. Nil means all of peers.
	running []uint64

	electionTick  int
	heartbeatTick int

	snapshotThreshold      uint64
	snapshotCatchUpEntries uint64

	preVote     bool
	checkQuorum bool

	// newLog builds the durable log for a node. Nil means an in-memory log.
	newLog func(id uint64) testLog
}

// harness is a set of Nodes wired together by testTransport.
type harness struct {
	t   *testing.T
	cfg harnessConfig

	peers  []uint64
	nodes  map[uint64]*Node
	stores map[uint64]*kv.Store
	logs   map[uint64]testLog

	// applied and restored record what the OnApply and OnSnapshotRestore hooks
	// saw, per node.
	applied  map[uint64][]appliedEntry
	restored map[uint64][]uint64

	// isolated nodes keep running but neither send nor receive, which is how a
	// network partition is simulated.
	isolated map[uint64]bool

	queue []*pb.Message
}

func newHarness(t *testing.T, cfg harnessConfig) *harness {
	t.Helper()

	if len(cfg.peers) == 0 {
		cfg.peers = []uint64{1}
	}
	if cfg.running == nil {
		cfg.running = cfg.peers
	}
	if cfg.electionTick == 0 {
		cfg.electionTick = 10
	}
	if cfg.heartbeatTick == 0 {
		cfg.heartbeatTick = 1
	}

	h := &harness{
		t:        t,
		cfg:      cfg,
		peers:    append([]uint64(nil), cfg.peers...),
		nodes:    make(map[uint64]*Node, len(cfg.peers)),
		stores:   make(map[uint64]*kv.Store, len(cfg.peers)),
		logs:     make(map[uint64]testLog, len(cfg.peers)),
		applied:  make(map[uint64][]appliedEntry, len(cfg.peers)),
		restored: make(map[uint64][]uint64, len(cfg.peers)),
		isolated: make(map[uint64]bool, len(cfg.peers)),
	}
	t.Cleanup(h.stopAll)

	for _, id := range cfg.running {
		h.logs[id] = h.newLog(id)
		h.start(id)
	}
	return h
}

func (h *harness) newLog(id uint64) testLog {
	if h.cfg.newLog != nil {
		return h.cfg.newLog(id)
	}
	return newMemLog()
}

// start builds a fresh Node from whatever the node's durable log currently
// holds. This is exactly what a process restart does, so restart tests reuse it.
func (h *harness) start(id uint64) {
	h.t.Helper()

	lg, ok := h.logs[id]
	if !ok {
		h.t.Fatalf("harness: no durable log for node %d", id)
	}
	store := kv.New()

	n, err := New(Config{
		ID:                     id,
		Peers:                  h.peers,
		Log:                    lg,
		Recovered:              lg.recovered(),
		FSM:                    &testFSM{store: store},
		Transport:              &testTransport{h: h, from: id},
		ElectionTick:           h.cfg.electionTick,
		HeartbeatTick:          h.cfg.heartbeatTick,
		SnapshotThreshold:      h.cfg.snapshotThreshold,
		SnapshotCatchUpEntries: h.cfg.snapshotCatchUpEntries,
		PreVote:                h.cfg.preVote,
		CheckQuorum:            h.cfg.checkQuorum,
		// The lowest id gets the shortest timeout, so it always wins the first
		// election and the tests do not depend on a lucky schedule.
		Rand: fixedRand{jitter: int(id-1) * 2},
		OnApply: func(e *pb.Entry, _ any) {
			h.applied[id] = append(h.applied[id], appliedEntry{
				index: e.Index,
				term:  e.Term,
				kind:  e.Type,
				data:  string(e.Data),
			})
		},
		OnSnapshotRestore: func(index uint64) {
			h.restored[id] = append(h.restored[id], index)
		},
	})
	if err != nil {
		h.t.Fatalf("harness: start node %d: %v", id, err)
	}
	h.nodes[id] = n
	h.stores[id] = store
}

// crash drops a node's in-memory state without touching the Node again. Only
// what reached the durable log survives, which is what a process kill leaves.
func (h *harness) crash(id uint64) {
	delete(h.nodes, id)
	delete(h.stores, id)
	h.applied[id] = nil
	h.restored[id] = nil
}

func (h *harness) stopAll() {
	for _, n := range h.nodes {
		_ = n.Stop()
	}
}

func (h *harness) enqueue(msgs []*pb.Message) {
	h.queue = append(h.queue, msgs...)
}

// deliver drains the message queue. Delivery is synchronous, so a message that
// provokes a reply has that reply processed in the same pass; the loop ends
// only when the cluster has nothing left to say.
func (h *harness) deliver() {
	h.t.Helper()

	for round := 0; len(h.queue) > 0; round++ {
		if round >= maxDrainRounds {
			h.t.Fatalf("harness: message queue did not settle after %d rounds", maxDrainRounds)
		}
		batch := h.queue
		h.queue = nil

		for _, m := range batch {
			if h.isolated[m.From] || h.isolated[m.To] {
				continue
			}
			n, ok := h.nodes[m.To]
			if !ok {
				// The destination is crashed or was never started; a real
				// network would simply drop the message.
				continue
			}
			if err := n.Recv(m); err != nil {
				h.t.Fatalf("harness: node %d receiving %v from %d: %v", m.To, m.Type, m.From, err)
			}
		}
	}
}

// tick advances every running node by one logical tick and then delivers
// everything that produced.
func (h *harness) tick() {
	h.t.Helper()

	for _, id := range h.peers {
		n, ok := h.nodes[id]
		if !ok {
			continue
		}
		if err := n.Tick(); err != nil {
			h.t.Fatalf("harness: node %d tick: %v", id, err)
		}
	}
	h.deliver()
}

func (h *harness) runTicks(n int) {
	h.t.Helper()
	for i := 0; i < n; i++ {
		h.tick()
	}
}

// leader returns the running node that claims leadership at the highest term.
func (h *harness) leader() *Node {
	var (
		best     *Node
		bestTerm uint64
	)
	for _, id := range h.peers {
		n, ok := h.nodes[id]
		if !ok {
			continue
		}
		st := n.Status()
		if st.RaftState == raft.StateLeader && st.Term >= bestTerm {
			best, bestTerm = n, st.Term
		}
	}
	return best
}

// waitLeader ticks until a leader has been elected and has committed its own
// no-op entry. Until that entry commits the leader cannot serve reads or commit
// anything inherited from an earlier term, so it is not yet usable.
func (h *harness) waitLeader(maxTicks int) *Node {
	h.t.Helper()

	for i := 0; i < maxTicks; i++ {
		h.tick()
		if l := h.leader(); l != nil {
			if st := l.Status(); st.Commit >= st.LastIndex {
				return l
			}
		}
	}
	h.t.Fatalf("harness: no leader elected within %d ticks", maxTicks)
	return nil
}

// await drives the cluster until a proposal resolves.
func (h *harness) await(p *Pending, maxTicks int) Response {
	h.t.Helper()

	h.deliver()
	for i := 0; i < maxTicks; i++ {
		select {
		case resp := <-p.Done:
			return resp
		default:
		}
		h.tick()
	}
	select {
	case resp := <-p.Done:
		return resp
	default:
	}
	h.t.Fatalf("harness: proposal did not resolve within %d ticks", maxTicks)
	return Response{}
}

// commit proposes data on n and drives the cluster until the outcome is known.
func (h *harness) commit(n *Node, data []byte, maxTicks int) Response {
	h.t.Helper()

	p, err := n.Propose(data)
	if err != nil {
		h.t.Fatalf("harness: propose on node %d: %v", n.ID(), err)
	}
	return h.await(p, maxTicks)
}

// mustEncodePut builds a Put command carrying a client session identity, so the
// exactly-once path in the state machine is exercised along the way.
func mustEncodePut(t *testing.T, clientID, seq uint64, key, value string) []byte {
	t.Helper()
	data, err := kv.EncodePut(clientID, seq, key, []byte(value))
	if err != nil {
		t.Fatalf("encode put %q: %v", key, err)
	}
	return data
}

func mustResult(t *testing.T, resp Response) *kvpb.Result {
	t.Helper()
	if resp.Err != nil {
		t.Fatalf("proposal failed: %v", resp.Err)
	}
	result, ok := resp.Result.(*kvpb.Result)
	if !ok {
		t.Fatalf("expected a *kvpb.Result, got %T", resp.Result)
	}
	return result
}

// storeSnapshot returns the store's serialized state. kv.Store marshals
// deterministically, so two stores in the same logical state produce identical
// bytes and can be compared directly.
func storeSnapshot(t *testing.T, s *kv.Store) []byte {
	t.Helper()
	data, err := s.Snapshot()
	if err != nil {
		t.Fatalf("snapshot store: %v", err)
	}
	return data
}

// storeContents decodes a store into a plain map, for readable failure output.
func storeContents(t *testing.T, s *kv.Store) map[string]string {
	t.Helper()
	state := &kvpb.State{}
	if err := proto.Unmarshal(storeSnapshot(t, s), state); err != nil {
		t.Fatalf("decode store snapshot: %v", err)
	}
	out := make(map[string]string, len(state.Pairs))
	for _, p := range state.Pairs {
		out[p.Key] = string(p.Value)
	}
	return out
}

// assertConverged checks that every listed node holds byte-identical state.
func (h *harness) assertConverged(ids ...uint64) {
	h.t.Helper()

	if len(ids) == 0 {
		return
	}
	want := storeSnapshot(h.t, h.stores[ids[0]])
	for _, id := range ids[1:] {
		if !bytes.Equal(want, storeSnapshot(h.t, h.stores[id])) {
			h.t.Fatalf("node %d and node %d diverged:\n  %d: %v\n  %d: %v",
				ids[0], id,
				ids[0], storeContents(h.t, h.stores[ids[0]]),
				id, storeContents(h.t, h.stores[id]))
		}
	}
}

// TestSingleNodeElectsItselfAndAppliesProposal is the smallest end-to-end path
// through the driver: an election with nobody to ask, then persist, apply and
// resolve the caller's Pending with what the state machine returned.
func TestSingleNodeElectsItselfAndAppliesProposal(t *testing.T) {
	h := newHarness(t, harnessConfig{peers: []uint64{1}})

	leader := h.waitLeader(50)
	if leader.ID() != 1 {
		t.Fatalf("expected node 1 to lead, got node %d", leader.ID())
	}

	first := mustResult(t, h.commit(leader, mustEncodePut(t, 7, 1, "alpha", "one"), 20))
	if !first.Ok {
		t.Fatalf("first put did not apply: %+v", first)
	}
	if first.Found {
		t.Fatalf("first put reported a previous value for a fresh key: %q", first.Value)
	}

	// The second put must report what the key held before it, which is the only
	// way the caller can tell a create from an overwrite.
	second := mustResult(t, h.commit(leader, mustEncodePut(t, 7, 2, "alpha", "two"), 20))
	if !second.Ok || !second.Found {
		t.Fatalf("second put should have found the key: %+v", second)
	}
	if got := string(second.Value); got != "one" {
		t.Fatalf("previous value = %q, want %q", got, "one")
	}

	if got, ok := h.stores[1].Get("alpha"); !ok || string(got) != "two" {
		t.Fatalf("store holds (%q, %v), want (%q, true)", got, ok, "two")
	}
}

// TestProposeOnFollowerIsRejected pins down where writes are allowed to happen.
// Silently accepting a write on a follower would break linearizability, so the
// core refuses and the caller is expected to retry against the leader.
func TestProposeOnFollowerIsRejected(t *testing.T) {
	h := newHarness(t, harnessConfig{peers: []uint64{1, 2, 3}})

	leader := h.waitLeader(100)
	for _, id := range h.peers {
		if id == leader.ID() {
			continue
		}
		if _, err := h.nodes[id].Propose(mustEncodePut(t, 1, 1, "k", "v")); !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("propose on follower %d: err = %v, want %v", id, err, raft.ErrNotLeader)
		}
	}
}

// TestCrashRecoveryWithRealWAL is the test the whole durability story rests on.
//
// A cluster commits real writes to real files, then every Node object is thrown
// away without being touched again and all three are rebuilt purely from what
// wal.Open replays off disk. If the driver ever sent a message before the
// corresponding record was durable, or if the WAL's framing, replay or
// truncation disagreed with what the core expects, the rebuilt cluster would
// disagree with the one that died.
func TestCrashRecoveryWithRealWAL(t *testing.T) {
	root := t.TempDir()
	peers := []uint64{1, 2, 3}
	dirs := make(map[uint64]string, len(peers))
	for _, id := range peers {
		dirs[id] = filepath.Join(root, fmt.Sprintf("node-%d", id))
	}

	h := newHarness(t, harnessConfig{
		peers:  peers,
		newLog: func(id uint64) testLog { return openDiskLog(t, dirs[id]) },
	})

	leader := h.waitLeader(100)

	const writes = 12
	for i := 0; i < writes; i++ {
		key := fmt.Sprintf("key-%02d", i)
		value := fmt.Sprintf("value-%02d", i)
		if result := mustResult(t, h.commit(leader, mustEncodePut(t, 1, uint64(i+1), key, value), 50)); !result.Ok {
			t.Fatalf("write %d did not apply: %+v", i, result)
		}
	}
	// Let the last commit index reach the followers so all three are level.
	h.runTicks(5)

	committed := leader.AppliedIndex()
	if committed < writes {
		t.Fatalf("applied index %d is below the %d writes made", committed, writes)
	}
	h.assertConverged(peers...)

	wantContents := storeContents(t, h.stores[leader.ID()])
	wantBytes := storeSnapshot(t, h.stores[leader.ID()])
	wantApplied := append([]appliedEntry(nil), h.applied[leader.ID()]...)

	// Crash. Every Node is dropped without being touched again; only the files
	// survive. The WAL handles are closed simply to release the descriptors -
	// Save fsyncs before it returns, so a kill would have left the same bytes.
	for _, id := range peers {
		if err := h.logs[id].Close(); err != nil {
			t.Fatalf("close node %d log: %v", id, err)
		}
		h.crash(id)
	}

	// Rebuild every node from disk.
	for _, id := range peers {
		h.logs[id] = openDiskLog(t, dirs[id])
	}

	// (a) Every node must replay the same committed entries. Comparing the raw
	// replay output is the most direct statement of that: it is what the driver
	// will feed back into the core.
	var reference []*pb.Entry
	for _, id := range peers {
		state := h.logs[id].recovered()
		if state.HardState.GetCommit() < committed {
			t.Fatalf("node %d recovered commit %d, want at least %d",
				id, state.HardState.GetCommit(), committed)
		}
		if reference == nil {
			reference = state.Entries
			continue
		}
		if len(state.Entries) != len(reference) {
			t.Fatalf("node %d recovered %d entries, node %d recovered %d",
				id, len(state.Entries), peers[0], len(reference))
		}
		for i, got := range state.Entries {
			want := reference[i]
			if got.Index != want.Index || got.Term != want.Term ||
				got.Type != want.Type || !bytes.Equal(got.Data, want.Data) {
				t.Fatalf("node %d entry %d = (index %d, term %d) but node %d has (index %d, term %d)",
					id, i, got.Index, got.Term, peers[0], want.Index, want.Term)
			}
		}
	}

	for _, id := range peers {
		h.start(id)
	}

	newLeader := h.waitLeader(100)
	h.runTicks(10)

	for _, id := range peers {
		if got := h.nodes[id].AppliedIndex(); got < committed {
			t.Fatalf("node %d applied %d after recovery, want at least %d", id, got, committed)
		}

		// (b) The state machines must hold exactly what they held before.
		if got := storeSnapshot(t, h.stores[id]); !bytes.Equal(got, wantBytes) {
			t.Fatalf("node %d state after recovery = %v, want %v",
				id, storeContents(t, h.stores[id]), wantContents)
		}

		// Replay must produce the same applied stream, not merely the same end
		// state: an entry skipped or reordered could still land on the right
		// map by luck.
		replayed := h.applied[id]
		if len(replayed) < len(wantApplied) {
			t.Fatalf("node %d replayed %d entries, want at least %d", id, len(replayed), len(wantApplied))
		}
		for i, want := range wantApplied {
			if replayed[i] != want {
				t.Fatalf("node %d replayed entry %d = %+v, want %+v", id, i, replayed[i], want)
			}
		}
	}

	// (c) The recovered cluster is not merely readable, it is writable again.
	result := mustResult(t, h.commit(newLeader, mustEncodePut(t, 2, 1, "after-recovery", "yes"), 50))
	if !result.Ok {
		t.Fatalf("post-recovery write did not apply: %+v", result)
	}
	h.runTicks(5)
	h.assertConverged(peers...)

	if got, ok := h.stores[newLeader.ID()].Get("after-recovery"); !ok || string(got) != "yes" {
		t.Fatalf("post-recovery read = (%q, %v), want (%q, true)", got, ok, "yes")
	}
}

// TestSingleNodeRestartCatchesUpFromLeader covers the common operational case:
// one replica is bounced while the cluster keeps serving. It must recover its
// own durable prefix and then be brought up to date by the leader.
func TestSingleNodeRestartCatchesUpFromLeader(t *testing.T) {
	peers := []uint64{1, 2, 3}
	h := newHarness(t, harnessConfig{peers: peers})

	leader := h.waitLeader(100)

	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("before-%d", i)
		mustResult(t, h.commit(leader, mustEncodePut(t, 1, uint64(i+1), key, "x"), 50))
	}
	h.runTicks(3)

	// Take node 3 down. The remaining two are still a majority, so the cluster
	// keeps committing without it.
	h.crash(3)

	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("during-%d", i)
		if result := mustResult(t, h.commit(leader, mustEncodePut(t, 1, uint64(i+5), key, "y"), 50)); !result.Ok {
			t.Fatalf("write %d during the outage did not apply: %+v", i, result)
		}
	}
	h.runTicks(3)

	if h.nodes[3] != nil {
		t.Fatal("node 3 should be down")
	}

	// Bring it back from its own durable log and let the leader fill the gap.
	h.start(3)
	h.runTicks(30)

	h.assertConverged(peers...)
	for _, id := range peers {
		if got, want := h.nodes[id].AppliedIndex(), leader.AppliedIndex(); got != want {
			t.Fatalf("node %d applied %d, leader applied %d", id, got, want)
		}
	}
	if got, ok := h.stores[3].Get("during-3"); !ok || string(got) != "y" {
		t.Fatalf("restarted node missed a write made while it was down: (%q, %v)", got, ok)
	}
}

// TestSnapshotCatchUpThroughInstallSnapshot exercises the path a follower takes
// when the entries it needs no longer exist. Once the leader has compacted its
// log, AppendEntries cannot help: the only way to catch the follower up is to
// ship the state machine itself.
func TestSnapshotCatchUpThroughInstallSnapshot(t *testing.T) {
	peers := []uint64{1, 2, 3}
	h := newHarness(t, harnessConfig{
		peers: peers,
		// Node 3 is deliberately absent, so it has no log at all when it
		// eventually appears.
		running: []uint64{1, 2},
		// Small enough that a handful of writes forces compaction; production
		// values are orders of magnitude larger.
		snapshotThreshold:      4,
		snapshotCatchUpEntries: 1,
	})

	leader := h.waitLeader(100)

	const writes = 12
	for i := 0; i < writes; i++ {
		key := fmt.Sprintf("key-%02d", i)
		mustResult(t, h.commit(leader, mustEncodePut(t, 1, uint64(i+1), key, fmt.Sprintf("v%02d", i)), 50))
	}
	h.runTicks(3)

	leaderLog, ok := h.logs[leader.ID()].(*memLog)
	if !ok {
		t.Fatalf("expected an in-memory log, got %T", h.logs[leader.ID()])
	}
	if leaderLog.snapshotIndex() == 0 {
		t.Fatal("the leader never took a snapshot, so InstallSnapshot cannot be under test")
	}

	// Start node 3 with an empty log. Its Next index sits below everything the
	// leader still holds, so the leader has to send a snapshot.
	h.logs[3] = newMemLog()
	h.start(3)
	h.runTicks(60)

	if len(h.restored[3]) == 0 {
		t.Fatal("node 3 was caught up without OnSnapshotRestore firing, so no snapshot was installed")
	}
	if got := h.restored[3][0]; got == 0 {
		t.Fatalf("snapshot restored at index %d, want a positive index", got)
	}

	h.assertConverged(peers...)
	if got, want := h.nodes[3].AppliedIndex(), leader.AppliedIndex(); got != want {
		t.Fatalf("node 3 applied %d, leader applied %d", got, want)
	}
	if got, ok := h.stores[3].Get("key-00"); !ok || string(got) != "v00" {
		t.Fatalf("node 3 missing a key that only the snapshot could have carried: (%q, %v)", got, ok)
	}
}

// TestStopFailsOutstandingRequests checks the shutdown contract. A client
// blocked on Done must be released rather than left waiting for a node that
// will never make progress again.
func TestStopFailsOutstandingRequests(t *testing.T) {
	h := newHarness(t, harnessConfig{peers: []uint64{1, 2, 3}})

	leader := h.waitLeader(100)

	// Cut the leader off so that nothing it starts can finish: the proposal
	// cannot be committed and the read's quorum round cannot be confirmed.
	for _, id := range h.peers {
		if id != leader.ID() {
			h.isolated[id] = true
		}
	}

	pending, err := leader.Propose(mustEncodePut(t, 1, 1, "stranded", "value"))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	read, err := leader.StartRead()
	if err != nil {
		t.Fatalf("start read: %v", err)
	}
	h.deliver() // The messages are dropped; nothing can resolve.

	select {
	case resp := <-pending.Done:
		t.Fatalf("proposal resolved before Stop: %+v", resp)
	default:
	}

	if err := leader.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	select {
	case resp := <-pending.Done:
		if !errors.Is(resp.Err, ErrStopped) {
			t.Fatalf("pending resolved with %v, want %v", resp.Err, ErrStopped)
		}
	default:
		t.Fatal("Stop left a proposal unresolved")
	}

	select {
	case <-read.Done:
		if !errors.Is(read.Err(), ErrStopped) {
			t.Fatalf("read failed with %v, want %v", read.Err(), ErrStopped)
		}
	default:
		t.Fatal("Stop left a read unresolved")
	}

	t.Run("further calls are refused", func(t *testing.T) {
		if _, err := leader.Propose(mustEncodePut(t, 1, 2, "k", "v")); !errors.Is(err, ErrStopped) {
			t.Errorf("Propose after Stop: %v, want %v", err, ErrStopped)
		}
		if _, err := leader.StartRead(); !errors.Is(err, ErrStopped) {
			t.Errorf("StartRead after Stop: %v, want %v", err, ErrStopped)
		}
		if err := leader.Tick(); !errors.Is(err, ErrStopped) {
			t.Errorf("Tick after Stop: %v, want %v", err, ErrStopped)
		}
		if err := leader.Campaign(); !errors.Is(err, ErrStopped) {
			t.Errorf("Campaign after Stop: %v, want %v", err, ErrStopped)
		}
		msg := &pb.Message{Type: pb.MessageType_MESSAGE_TYPE_HEARTBEAT, To: leader.ID(), From: 2, Term: 1}
		if err := leader.Recv(msg); !errors.Is(err, ErrStopped) {
			t.Errorf("Recv after Stop: %v, want %v", err, ErrStopped)
		}
		// Stopping twice is not an error: shutdown paths are allowed to be
		// called more than once.
		if err := leader.Stop(); err != nil {
			t.Errorf("second Stop: %v, want nil", err)
		}
	})

	// The harness cleanup would otherwise call Stop on a node it no longer owns.
	h.crash(leader.ID())
}

// TestLeadershipLossFailsOutstandingProposals covers the genuinely ambiguous
// case. A leader that loses its position cannot say whether an in-flight
// proposal committed, so it must fail it rather than let the client block; the
// client retries with the same identity and the state machine de-duplicates.
func TestLeadershipLossFailsOutstandingProposals(t *testing.T) {
	h := newHarness(t, harnessConfig{
		peers: []uint64{1, 2, 3},
		// CheckQuorum is what makes the isolated leader notice: without it, it
		// would keep believing it leads forever.
		checkQuorum: true,
		preVote:     true,
	})

	leader := h.waitLeader(100)
	old := leader.ID()

	// Partition the leader away, then propose. The entry reaches its own disk
	// but can never reach a majority.
	h.isolated[old] = true

	pending, err := leader.Propose(mustEncodePut(t, 1, 1, "lost", "value"))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}

	var resp Response
	resolved := false
	for i := 0; i < 200 && !resolved; i++ {
		h.tick()
		select {
		case resp = <-pending.Done:
			resolved = true
		default:
		}
	}
	if !resolved {
		t.Fatal("the isolated leader never failed its outstanding proposal")
	}
	if !errors.Is(resp.Err, ErrLeadershipLost) {
		t.Fatalf("proposal resolved with %v, want %v", resp.Err, ErrLeadershipLost)
	}

	if st := leader.Status(); st.RaftState == raft.StateLeader {
		t.Fatalf("node %d still believes it leads at term %d", old, st.Term)
	}

	// The surviving majority must have elected somebody else, otherwise the
	// test proved only that a lone node gives up.
	var elected uint64
	for i := 0; i < 200 && elected == 0; i++ {
		h.tick()
		for _, id := range h.peers {
			if id == old {
				continue
			}
			if h.nodes[id].Status().RaftState == raft.StateLeader {
				elected = id
			}
		}
	}
	if elected == 0 {
		t.Fatal("the remaining majority never elected a new leader")
	}
}

// TestOnApplyObservesEveryEntryExactlyOnce guards the apply loop. Applying an
// entry twice, or out of order, would silently corrupt any non-idempotent state
// machine, and the corruption would only show up much later as a divergence.
func TestOnApplyObservesEveryEntryExactlyOnce(t *testing.T) {
	peers := []uint64{1, 2, 3}
	h := newHarness(t, harnessConfig{peers: peers})

	leader := h.waitLeader(100)

	const writes = 8
	for i := 0; i < writes; i++ {
		mustResult(t, h.commit(leader, mustEncodePut(t, 1, uint64(i+1), fmt.Sprintf("key-%d", i), "v"), 50))
	}
	h.runTicks(5)

	byIndex := make(map[uint64]map[uint64]appliedEntry, len(peers))
	for _, id := range peers {
		stream := h.applied[id]
		if len(stream) == 0 {
			t.Fatalf("node %d applied nothing", id)
		}

		seen := make(map[uint64]appliedEntry, len(stream))
		var prev uint64
		for i, e := range stream {
			if e.index <= prev {
				t.Fatalf("node %d applied index %d at position %d after index %d: "+
					"the applied stream must be strictly increasing", id, e.index, i, prev)
			}
			seen[e.index] = e
			prev = e.index
		}

		// Strictly increasing plus a contiguous range from 1 means nothing was
		// skipped and nothing was replayed.
		if stream[0].index != 1 {
			t.Fatalf("node %d started applying at index %d, want 1", id, stream[0].index)
		}
		if uint64(len(stream)) != prev {
			t.Fatalf("node %d applied %d entries ending at index %d, so the stream has a hole",
				id, len(stream), prev)
		}
		if got := h.nodes[id].AppliedIndex(); got != prev {
			t.Fatalf("node %d reports applied index %d but the hook last saw %d", id, got, prev)
		}
		byIndex[id] = seen
	}

	// Every replica must have applied the same entry at the same index; that is
	// the state machine safety property the whole protocol exists to provide.
	reference := byIndex[peers[0]]
	for _, id := range peers[1:] {
		if !maps.Equal(reference, byIndex[id]) {
			t.Fatalf("node %d applied a different stream from node %d", id, peers[0])
		}
	}
}
