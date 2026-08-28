// Package simulation runs a whole Raft cluster inside a single goroutine
// against a simulated network, with logical time and a seeded PRNG.
//
// Because the Raft core does no I/O of its own, everything that happens in a
// run - which node's election timer fires first, how long a message spends in
// flight, which messages are lost or duplicated, when a node crashes - is a
// pure function of the seed. A failing run is therefore reproducible: rerun
// the test with the same seed and the identical sequence of events replays.
//
// The point of the exercise is not to run the cluster but to watch it. While
// it runs, Invariants continuously checks Raft's four safety properties, and
// the client operations are recorded as a history that is checked for
// linearizability at the end.
package simulation

import (
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/node"
	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/internal/wal"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// simLog is the durable log a simulated replica writes to. Both the in-memory
// MemLog and the real on-disk WAL satisfy it, so the same chaos test can be
// run against either.
type simLog interface {
	node.DurableLog

	// State returns what a restarting replica would recover.
	State() *wal.State
	// EntryAt returns a retained durable entry.
	EntryAt(index uint64) (*pb.Entry, bool)
	// SnapshotAt returns the index and term of the durable snapshot.
	SnapshotAt() (index, term uint64)
	// LastIndex returns the highest durable entry index.
	LastIndex() uint64
	// SetOnSave installs a callback fired when entries become durable.
	SetOnSave(fn func(ents []*pb.Entry))
}

// ClusterConfig configures a simulated cluster.
type ClusterConfig struct {
	// Nodes is the number of replicas. Must be odd for a sensible quorum.
	Nodes int
	// Seed drives every random decision in the run.
	Seed uint64

	ElectionTick  int
	HeartbeatTick int

	// SnapshotThreshold is how many entries may be applied beyond the last
	// snapshot before compaction. Keep it small in tests so that snapshotting
	// and InstallSnapshot are exercised rather than being dead code.
	SnapshotThreshold      uint64
	SnapshotCatchUpEntries uint64

	PreVote     bool
	CheckQuorum bool

	Network NetworkConfig

	// NewLog builds the durable log for a replica. When nil, an in-memory log
	// is used. Restarting a replica calls this again with the same id, so an
	// implementation must return a log backed by the same storage.
	NewLog func(id uint64) (simLog, error)

	Logger raft.Logger
}

func (c *ClusterConfig) withDefaults() {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 2
	}
	if c.SnapshotCatchUpEntries == 0 {
		c.SnapshotCatchUpEntries = 8
	}
	if c.Network == (NetworkConfig{}) {
		c.Network = DefaultNetworkConfig()
	}
}

// Replica is one simulated node: the driver, its state machine and its disk.
type Replica struct {
	ID    uint64
	Node  *node.Node
	Store *kv.Store
	Log   simLog

	down     bool
	restarts uint64
}

// Down reports whether the replica is currently crashed.
func (r *Replica) Down() bool { return r.down }

// Cluster is a set of replicas wired together by a simulated network.
type Cluster struct {
	cfg   ClusterConfig
	peers []uint64

	net        *Network
	rnd        *rand.Rand
	replicas   map[uint64]*Replica
	invariants *Invariants

	tick uint64
}

// NewCluster builds a cluster. Every replica starts up and is connected.
func NewCluster(cfg ClusterConfig) (*Cluster, error) {
	cfg.withDefaults()
	if cfg.Nodes <= 0 {
		return nil, fmt.Errorf("simulation: cluster needs at least one node")
	}

	peers := make([]uint64, cfg.Nodes)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}

	// Two independent streams keep the network's randomness from shifting when
	// the chaos schedule changes, which makes seeds more stable across edits.
	c := &Cluster{
		cfg:        cfg,
		peers:      peers,
		rnd:        rand.New(rand.NewPCG(cfg.Seed, 0x9E3779B97F4A7C15)),
		replicas:   make(map[uint64]*Replica, cfg.Nodes),
		invariants: NewInvariants(),
	}
	c.net = NewNetwork(rand.New(rand.NewPCG(cfg.Seed, 0xBF58476D1CE4E5B9)), cfg.Network)

	for _, id := range peers {
		lg, err := c.newLog(id)
		if err != nil {
			return nil, err
		}
		r := &Replica{ID: id, Log: lg}
		c.replicas[id] = r
		if err := c.start(r); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) newLog(id uint64) (simLog, error) {
	if c.cfg.NewLog != nil {
		return c.cfg.NewLog(id)
	}
	return NewMemLog(), nil
}

// start builds a fresh Raft node and state machine for the replica from
// whatever its durable log currently holds. This is exactly what a process
// restart does, so Restart can reuse it.
func (c *Cluster) start(r *Replica) error {
	r.Store = kv.New()

	id := r.ID
	r.Log.SetOnSave(func(ents []*pb.Entry) {
		c.invariants.ObserveDurable(c.tick, id, r.Log, ents)
	})

	n, err := node.New(node.Config{
		ID:                     id,
		Peers:                  c.peers,
		Log:                    r.Log,
		Recovered:              r.Log.State(),
		FSM:                    &kvStateMachine{store: r.Store},
		Transport:              c.net.TransportFor(id, c.now),
		ElectionTick:           c.cfg.ElectionTick,
		HeartbeatTick:          c.cfg.HeartbeatTick,
		SnapshotThreshold:      c.cfg.SnapshotThreshold,
		SnapshotCatchUpEntries: c.cfg.SnapshotCatchUpEntries,
		PreVote:                c.cfg.PreVote,
		CheckQuorum:            c.cfg.CheckQuorum,
		Logger:                 c.cfg.Logger,
		// Each incarnation gets its own jitter stream, derived from the run
		// seed, so restarts do not replay the same election timings but the
		// whole run still depends only on the seed.
		Rand: rand.New(rand.NewPCG(c.cfg.Seed^(id*0x100000001B3), r.restarts+1)),
		OnApply: func(e *pb.Entry, _ any) {
			c.invariants.ObserveApply(c.tick, id, e)
		},
		OnSnapshotRestore: func(index uint64) {
			c.invariants.ObserveSnapshotRestore(id, index)
		},
	})
	if err != nil {
		return fmt.Errorf("simulation: start node %d: %w", id, err)
	}
	r.Node = n
	r.down = false
	c.net.SetDown(id, false)
	c.invariants.ObserveStart(id, n.AppliedIndex())
	return nil
}

func (c *Cluster) now() uint64 { return c.tick }

// Tick advances logical time by one: deliver everything that is due, then tick
// every live replica, then check the invariants.
func (c *Cluster) Tick() error {
	c.tick++

	for _, m := range c.net.Deliver(c.tick) {
		r, ok := c.replicas[m.To]
		if !ok || r.down {
			continue
		}
		if err := r.Node.Recv(m); err != nil {
			return fmt.Errorf("simulation: node %d receive: %w", m.To, err)
		}
	}

	// Iterate in sorted id order so the schedule is deterministic.
	for _, id := range c.peers {
		r := c.replicas[id]
		if r.down {
			continue
		}
		if err := r.Node.Tick(); err != nil {
			return fmt.Errorf("simulation: node %d tick: %w", id, err)
		}
	}

	for _, id := range c.peers {
		r := c.replicas[id]
		if r.down {
			continue
		}
		c.invariants.ObserveStatus(c.tick, r.Node.Status(), r.Log)
	}

	return c.invariants.Err()
}

// Crash stops a replica abruptly. Everything volatile is discarded; only what
// reached the durable log survives.
func (c *Cluster) Crash(id uint64) {
	r, ok := c.replicas[id]
	if !ok || r.down {
		return
	}
	// Stop resolves outstanding requests so no client waits forever, and
	// closes the log. The Raft core and state machine are simply dropped.
	_ = r.Node.Stop()
	r.Node = nil
	r.Store = nil
	r.down = true
	c.net.SetDown(id, true)
}

// Restart brings a crashed replica back, recovering from its durable log.
func (c *Cluster) Restart(id uint64) error {
	r, ok := c.replicas[id]
	if !ok || !r.down {
		return nil
	}
	r.restarts++

	if c.cfg.NewLog != nil {
		// Re-open the underlying storage so that recovery genuinely goes
		// through the log's replay path rather than reusing live state.
		lg, err := c.cfg.NewLog(id)
		if err != nil {
			return err
		}
		r.Log = lg
	}
	return c.start(r)
}

// Replicas returns the replicas in id order.
func (c *Cluster) Replicas() []*Replica {
	out := make([]*Replica, 0, len(c.replicas))
	for _, id := range c.peers {
		out = append(out, c.replicas[id])
	}
	return out
}

// Replica returns one replica by id.
func (c *Cluster) Replica(id uint64) *Replica { return c.replicas[id] }

// Network returns the simulated network, for injecting partitions.
func (c *Cluster) Network() *Network { return c.net }

// Invariants returns the safety checker.
func (c *Cluster) Invariants() *Invariants { return c.invariants }

// Rand returns the cluster's PRNG, which tests use to make their own
// scheduling decisions without breaking reproducibility.
func (c *Cluster) Rand() *rand.Rand { return c.rnd }

// Now returns the current logical tick.
func (c *Cluster) Now() uint64 { return c.tick }

// Leader returns the replica that currently believes it is leader at the
// highest term, or nil if there is none. More than one replica may claim
// leadership at different terms during a transition; the highest term wins.
func (c *Cluster) Leader() *Replica {
	var (
		best     *Replica
		bestTerm uint64
	)
	for _, id := range c.peers {
		r := c.replicas[id]
		if r.down {
			continue
		}
		st := r.Node.Status()
		if st.RaftState == raft.StateLeader && st.Term >= bestTerm {
			best, bestTerm = r, st.Term
		}
	}
	return best
}

// LiveReplicas returns the replicas that are currently running.
func (c *Cluster) LiveReplicas() []*Replica {
	var out []*Replica
	for _, id := range c.peers {
		if r := c.replicas[id]; !r.down {
			out = append(out, r)
		}
	}
	return out
}

// RunUntilLeader ticks until a leader is established, giving up after
// maxTicks. It returns the leader or an error.
func (c *Cluster) RunUntilLeader(maxTicks int) (*Replica, error) {
	for i := 0; i < maxTicks; i++ {
		if err := c.Tick(); err != nil {
			return nil, err
		}
		if l := c.Leader(); l != nil {
			// A leader is only useful once it has committed its no-op entry,
			// because until then it cannot serve reads or advance the commit
			// index for entries inherited from earlier terms.
			if st := l.Node.Status(); st.Commit >= st.LastIndex {
				return l, nil
			}
		}
	}
	return nil, fmt.Errorf("simulation: no leader elected within %d ticks", maxTicks)
}

// Stop shuts down every replica.
func (c *Cluster) Stop() {
	for _, id := range c.peers {
		r := c.replicas[id]
		if r.down || r.Node == nil {
			continue
		}
		_ = r.Node.Stop()
	}
}

// AppliedStates returns each live replica's key-value contents, for asserting
// that the replicas converged.
func (c *Cluster) AppliedStates() map[uint64]map[string]string {
	out := make(map[uint64]map[string]string)
	for _, r := range c.LiveReplicas() {
		snap, err := r.Store.Snapshot()
		if err != nil {
			continue
		}
		out[r.ID] = decodeStateForCompare(snap)
	}
	return out
}

// kvStateMachine adapts the key-value store to the driver's StateMachine
// interface.
type kvStateMachine struct {
	store *kv.Store
}

func (s *kvStateMachine) Apply(data []byte) (any, error) { return s.store.Apply(data) }
func (s *kvStateMachine) Snapshot() ([]byte, error)      { return s.store.Snapshot() }
func (s *kvStateMachine) Restore(data []byte) error      { return s.store.Restore(data) }

// sortedKeys is a small helper used when comparing replica states.
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
