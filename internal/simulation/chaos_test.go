package simulation

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"testing"
)

// chaosConfig describes one randomized run.
type chaosConfig struct {
	nodes int
	ticks int

	crashRate     float64
	restartRate   float64
	partitionRate float64
	healRate      float64

	network  NetworkConfig
	workload WorkloadConfig

	snapshotThreshold uint64

	// newLog, when set, backs the replicas with real on-disk logs.
	newLog func(id uint64) (simLog, error)
}

func defaultChaosConfig() chaosConfig {
	wl := DefaultWorkloadConfig()
	wl.Clients = 4
	wl.Keys = 8
	wl.MaxOps = 300
	wl.Timeout = 200
	// Keep the start rate low enough that the operations are spread across the
	// whole run rather than all being issued in the first few hundred ticks,
	// so that client traffic actually overlaps the crashes and partitions.
	wl.StartRate = 0.02

	return chaosConfig{
		nodes: 5,
		ticks: 6000,

		crashRate:     0.0015,
		restartRate:   0.010,
		partitionRate: 0.0025,
		healRate:      0.012,

		network: NetworkConfig{
			MinDelay:      1,
			MaxDelay:      6,
			DropRate:      0.03,
			DuplicateRate: 0.03,
		},
		workload:          wl,
		snapshotThreshold: 25,
	}
}

// chaosResult summarizes a run, so a failure message can say what actually
// happened rather than just that something went wrong.
type chaosResult struct {
	seed       uint64
	ticks      int
	history    int
	completed  int
	abandoned  int
	rejected   int
	applied    int
	crashes    int
	partitions int
	netStats   NetworkStats
}

func (r chaosResult) String() string {
	return fmt.Sprintf(
		"seed=%d ticks=%d history=%d completed=%d abandoned=%d rejected=%d appliedIndexes=%d "+
			"crashes=%d partitions=%d sent=%d delivered=%d dropped=%d duplicated=%d blocked=%d",
		r.seed, r.ticks, r.history, r.completed, r.abandoned, r.rejected, r.applied,
		r.crashes, r.partitions,
		r.netStats.Sent, r.netStats.Delivered, r.netStats.Dropped,
		r.netStats.Duplicated, r.netStats.Partitiond)
}

// TestChaos is the heart of the test suite. For each seed it runs a cluster
// through thousands of logical ticks while crashing nodes, restarting them,
// partitioning the network, and dropping, delaying and duplicating messages,
// all the while checking Raft's safety invariants after every single tick.
// Client traffic runs throughout and the resulting history is checked for
// linearizability at the end.
//
// Every decision comes from the seed, so a failure reproduces exactly:
//
//	go test ./internal/simulation/ -run 'TestChaos/seed=17' -v
func TestChaos(t *testing.T) {
	t.Parallel()
	for _, seed := range chaosSeeds(t) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runChaos(t, seed, defaultChaosConfig())
		})
	}
}

// TestChaosOnDiskWAL runs a smaller version of the same scenario against the
// real write-ahead log, so crash recovery goes through actual file replay,
// checksum verification and segment compaction rather than an in-memory stand
// in.
func TestChaosOnDiskWAL(t *testing.T) {
	t.Parallel()

	cfg := defaultChaosConfig()
	cfg.nodes = 3
	cfg.ticks = 1500
	cfg.workload.MaxOps = 80
	cfg.snapshotThreshold = 15

	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			runCfg := cfg
			runCfg.newLog = func(id uint64) (simLog, error) {
				return OpenWALLog(filepath.Join(dir, fmt.Sprintf("node-%d", id)))
			}
			runChaos(t, seed, runCfg)
		})
	}
}

// TestChaosIsReproducible demonstrates the property the whole design is for:
// two runs of the same seed produce byte-identical results.
func TestChaosIsReproducible(t *testing.T) {
	t.Parallel()

	cfg := defaultChaosConfig()
	cfg.ticks = 3000
	cfg.workload.MaxOps = 120
	// Crash often and restart slowly, so that more than one node is frequently
	// down at once. Any code that then has to *choose* between them is where
	// accidental non-determinism hides, and this test is what finds it.
	cfg.crashRate = 0.012
	cfg.restartRate = 0.006

	first := fingerprintRun(t, 4242, cfg)
	second := fingerprintRun(t, 4242, cfg)

	if first != second {
		t.Fatalf("the same seed produced different runs:\n first: %s\nsecond: %s", first, second)
	}
	if first == "" {
		t.Fatal("fingerprint is empty, so the comparison proves nothing")
	}
}

// chaosSeeds returns the seeds to run. The default set keeps a full `go test
// ./... -race` under a minute; RAFTLET_SEEDS raises it for longer soak runs.
func chaosSeeds(t *testing.T) []uint64 {
	t.Helper()

	count := 12
	if testing.Short() {
		count = 3
	}
	if v := os.Getenv("RAFTLET_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("RAFTLET_SEEDS must be a positive integer, got %q", v)
		}
		count = n
	}

	seeds := make([]uint64, count)
	for i := range seeds {
		seeds[i] = uint64(i) + 1
	}
	return seeds
}

func runChaos(t *testing.T, seed uint64, cfg chaosConfig) {
	t.Helper()

	c, err := NewCluster(ClusterConfig{
		Nodes:                  cfg.nodes,
		Seed:                   seed,
		ElectionTick:           12,
		HeartbeatTick:          2,
		SnapshotThreshold:      cfg.snapshotThreshold,
		SnapshotCatchUpEntries: 5,
		PreVote:                true,
		CheckQuorum:            true,
		Network:                cfg.network,
		NewLog:                 cfg.newLog,
	})
	if err != nil {
		t.Fatalf("new cluster: %v", err)
	}
	defer c.Stop()

	workload := NewWorkload(c, cfg.workload)
	result := chaosResult{seed: seed, ticks: cfg.ticks}

	// A minority may be crashed at once. Partitions can still take the cluster
	// below quorum, which is the point: safety must hold even when liveness
	// does not.
	maxDown := (cfg.nodes - 1) / 2
	down := map[uint64]bool{}

	for i := 0; i < cfg.ticks; i++ {
		rnd := c.Rand()

		if len(down) < maxDown && rnd.Float64() < cfg.crashRate {
			if live := c.LiveReplicas(); len(live) > 0 {
				victim := live[rnd.IntN(len(live))]
				c.Crash(victim.ID)
				down[victim.ID] = true
				result.crashes++
			}
		}
		if len(down) > 0 && rnd.Float64() < cfg.restartRate {
			ids := crashedIDs(down)
			id := ids[rnd.IntN(len(ids))]
			if err := c.Restart(id); err != nil {
				t.Fatalf("restart node %d: %v", id, err)
			}
			delete(down, id)
		}
		if rnd.Float64() < cfg.partitionRate {
			c.Network().Partition(randomSplit(c, rnd.IntN(2) == 0))
			result.partitions++
		} else if rnd.Float64() < cfg.healRate {
			c.Network().Heal()
		}

		if err := c.Tick(); err != nil {
			t.Fatalf("%v\nreproduce with: go test ./internal/simulation/ -run '%s' -v\nrun so far: %s",
				err, t.Name(), result)
		}
		workload.Step()
	}

	// Recovery phase: heal everything, bring every node back, and let the
	// cluster settle. A correct implementation converges; a broken one either
	// violates an invariant on the way or never agrees.
	workload.Finish()
	c.Network().Heal()
	for _, id := range crashedIDs(down) {
		if err := c.Restart(id); err != nil {
			t.Fatalf("restart node %d: %v", id, err)
		}
	}

	if err := runUntilConverged(c, 4000); err != nil {
		t.Fatalf("%v\nrun: %s", err, result)
	}

	result.history = len(workload.History())
	result.completed, result.abandoned, result.rejected = countStats(workload)
	result.applied = c.Invariants().AppliedCount()
	result.netStats = c.Network().Stats()
	t.Logf("%s", result)

	if err := c.Invariants().Err(); err != nil {
		for _, v := range c.Invariants().Violations() {
			t.Errorf("%s", v)
		}
		t.Fatalf("safety invariant violated; reproduce with -run '%s'", t.Name())
	}

	// The run has to have actually done something, otherwise a broken build
	// that elects nobody would pass by doing nothing.
	if result.completed == 0 {
		t.Fatalf("no client operation ever completed: %s", result)
	}

	assertReplicasConverged(t, c)

	if err := CheckLinearizable(workload.History()); err != nil {
		if errors.Is(err, ErrInconclusive) {
			t.Logf("linearizability: %v", err)
			return
		}
		t.Fatalf("%v\nreproduce with: go test ./internal/simulation/ -run '%s' -v", err, t.Name())
	}
}

// crashedIDs returns the crashed node ids in a stable order.
//
// Ranging over the map directly would pick an arbitrary node to restart, and
// Go randomizes map iteration, so the run would stop being a function of its
// seed. TestChaosIsReproducible catches exactly this.
func crashedIDs(down map[uint64]bool) []uint64 {
	ids := make([]uint64, 0, len(down))
	for id := range down {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func countStats(w *Workload) (completed, abandoned, rejected int) {
	_, completed, abandoned, rejected = w.Stats()
	return completed, abandoned, rejected
}

// randomSplit produces a partition. When minorityIsolation is true it isolates
// a single node, which is the classic "the leader gets cut off" case; otherwise
// it splits the cluster roughly in half so that neither side may be able to
// elect anybody.
func randomSplit(c *Cluster, minorityIsolation bool) []uint64 {
	replicas := c.Replicas()
	rnd := c.Rand()

	if minorityIsolation {
		return []uint64{replicas[rnd.IntN(len(replicas))].ID}
	}

	var group []uint64
	for _, r := range replicas {
		if rnd.IntN(2) == 0 {
			group = append(group, r.ID)
		}
	}
	if len(group) == 0 || len(group) == len(replicas) {
		group = []uint64{replicas[0].ID}
	}
	return group
}

// runUntilConverged ticks until every live replica has applied the same log
// prefix and nothing is left in flight.
func runUntilConverged(c *Cluster, maxTicks int) error {
	for i := 0; i < maxTicks; i++ {
		if err := c.Tick(); err != nil {
			return err
		}
		if converged(c) {
			return nil
		}
	}
	return fmt.Errorf("cluster did not converge within %d ticks: %s", maxTicks, describe(c))
}

// converged reports whether every live replica holds the same log and has
// applied all of it. Heartbeats mean the network is never idle, so quiescence
// is defined by agreement rather than by an empty queue.
func converged(c *Cluster) bool {
	live := c.LiveReplicas()
	if len(live) == 0 {
		return false
	}

	want := live[0].Node.Status()
	if want.Commit != want.Applied || want.Commit != want.LastIndex {
		return false
	}
	for _, r := range live[1:] {
		st := r.Node.Status()
		if st.Commit != want.Commit || st.Applied != want.Applied || st.LastIndex != want.LastIndex {
			return false
		}
	}
	return true
}

func describe(c *Cluster) string {
	s := ""
	for _, r := range c.Replicas() {
		if r.Down() {
			s += fmt.Sprintf("[node %d down] ", r.ID)
			continue
		}
		st := r.Node.Status()
		s += fmt.Sprintf("[node %d %s term=%d commit=%d applied=%d last=%d",
			r.ID, st.RaftState, st.Term, st.Commit, st.Applied, st.LastIndex)
		// A leader's per-follower replication state is what explains a
		// follower that is not catching up.
		if len(st.Progress) > 0 {
			ids := make([]uint64, 0, len(st.Progress))
			for id := range st.Progress {
				ids = append(ids, id)
			}
			sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
			for _, id := range ids {
				pr := st.Progress[id]
				s += fmt.Sprintf(" pr[%d]=%s", id, pr.String())
			}
		}
		s += "] "
	}
	return s
}

func assertReplicasConverged(t *testing.T, c *Cluster) {
	t.Helper()

	states := c.AppliedStates()
	var (
		refID    uint64
		refState map[string]string
	)
	for _, r := range c.Replicas() {
		state, ok := states[r.ID]
		if !ok {
			continue
		}
		if refState == nil {
			refID, refState = r.ID, state
			continue
		}
		if !reflect.DeepEqual(refState, state) {
			t.Fatalf("replicas diverged: node %d has %d keys %v, node %d has %d keys %v",
				refID, len(refState), sortedKeys(refState),
				r.ID, len(state), sortedKeys(state))
		}
	}
}

// fingerprintRun executes a run and returns a summary that captures everything
// observable about it, so two runs can be compared for exact equality.
func fingerprintRun(t *testing.T, seed uint64, cfg chaosConfig) string {
	t.Helper()

	c, err := NewCluster(ClusterConfig{
		Nodes:                  cfg.nodes,
		Seed:                   seed,
		ElectionTick:           12,
		HeartbeatTick:          2,
		SnapshotThreshold:      cfg.snapshotThreshold,
		SnapshotCatchUpEntries: 5,
		PreVote:                true,
		CheckQuorum:            true,
		Network:                cfg.network,
	})
	if err != nil {
		t.Fatalf("new cluster: %v", err)
	}
	defer c.Stop()

	workload := NewWorkload(c, cfg.workload)
	down := map[uint64]bool{}
	maxDown := (cfg.nodes - 1) / 2

	for i := 0; i < cfg.ticks; i++ {
		rnd := c.Rand()
		if len(down) < maxDown && rnd.Float64() < cfg.crashRate {
			if live := c.LiveReplicas(); len(live) > 0 {
				victim := live[rnd.IntN(len(live))]
				c.Crash(victim.ID)
				down[victim.ID] = true
			}
		}
		if len(down) > 0 && rnd.Float64() < cfg.restartRate {
			ids := crashedIDs(down)
			id := ids[rnd.IntN(len(ids))]
			if err := c.Restart(id); err != nil {
				t.Fatalf("restart: %v", err)
			}
			delete(down, id)
		}
		if rnd.Float64() < cfg.partitionRate {
			c.Network().Partition(randomSplit(c, rnd.IntN(2) == 0))
		} else if rnd.Float64() < cfg.healRate {
			c.Network().Heal()
		}
		if err := c.Tick(); err != nil {
			t.Fatalf("tick: %v", err)
		}
		workload.Step()
	}
	workload.Finish()

	fingerprint := describe(c) + "| " + fmt.Sprint(c.Network().Stats()) + " | history:"
	for _, op := range workload.History() {
		fingerprint += fmt.Sprintf(" {%d %s %s ok=%t found=%t read=%q unknown=%t %d-%d}",
			op.ClientID, op.Kind, op.Key, op.Ok, op.Found, op.Read, op.Unknown, op.Call, op.Return)
	}
	return fingerprint
}
