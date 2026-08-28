package simulation

import (
	"fmt"
	"testing"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/proto/kvpb"
)

// perfectNetwork is a network that never loses, duplicates or delays beyond
// one tick. It is used for the tests that assert progress rather than
// resilience.
func perfectNetwork() NetworkConfig {
	return NetworkConfig{MinDelay: 1, MaxDelay: 1}
}

func newTestCluster(t *testing.T, cfg ClusterConfig) *Cluster {
	t.Helper()
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("new cluster: %v", err)
	}
	t.Cleanup(c.Stop)
	return c
}

func TestElectsSingleLeader(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{
		Nodes:       5,
		Seed:        1,
		Network:     perfectNetwork(),
		PreVote:     true,
		CheckQuorum: true,
	})

	leader, err := c.RunUntilLeader(500)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}

	leaders := 0
	for _, r := range c.LiveReplicas() {
		st := r.Node.Status()
		if st.RaftState == raft.StateLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected exactly one leader, got %d", leaders)
	}
	if leader.Node.Status().Term == 0 {
		t.Fatal("leader has term 0")
	}
	if err := c.Invariants().Err(); err != nil {
		t.Fatal(err)
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{Nodes: 1, Seed: 7, Network: perfectNetwork()})

	leader, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}
	if leader.ID != 1 {
		t.Fatalf("expected node 1 to lead, got %d", leader.ID)
	}

	if err := proposeAndWait(t, c, leader, "solo", "value"); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatesToAllNodes(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{Nodes: 3, Seed: 2, Network: perfectNetwork()})

	leader, err := c.RunUntilLeader(500)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}

	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k%d", i)
		if err := proposeAndWait(t, c, leader, key, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("propose %s: %v", key, err)
		}
	}

	// Give the followers time to catch up on the final commit index.
	tickN(t, c, 50)

	for _, r := range c.LiveReplicas() {
		for i := 0; i < 20; i++ {
			key := fmt.Sprintf("k%d", i)
			got, ok := r.Store.Get(key)
			if !ok {
				t.Fatalf("node %d is missing %s", r.ID, key)
			}
			if want := fmt.Sprintf("v%d", i); string(got) != want {
				t.Fatalf("node %d has %s=%q, want %q", r.ID, key, got, want)
			}
		}
	}
	if err := c.Invariants().Err(); err != nil {
		t.Fatal(err)
	}
}

func TestNewLeaderElectedAfterLeaderCrash(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{
		Nodes:       3,
		Seed:        3,
		Network:     perfectNetwork(),
		PreVote:     true,
		CheckQuorum: true,
	})

	first, err := c.RunUntilLeader(500)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}
	if err := proposeAndWait(t, c, first, "before", "crash"); err != nil {
		t.Fatal(err)
	}

	firstTerm := first.Node.Status().Term
	c.Crash(first.ID)

	var second *Replica
	for i := 0; i < 1000 && second == nil; i++ {
		if err := c.Tick(); err != nil {
			t.Fatal(err)
		}
		if l := c.Leader(); l != nil && l.ID != first.ID {
			st := l.Node.Status()
			if st.Commit >= st.LastIndex {
				second = l
			}
		}
	}
	if second == nil {
		t.Fatal("no new leader elected after the old one crashed")
	}
	if second.Node.Status().Term <= firstTerm {
		t.Fatalf("new leader is at term %d, which does not exceed the old leader's %d",
			second.Node.Status().Term, firstTerm)
	}

	// The entry committed by the old leader must have survived the election.
	if v, ok := second.Store.Get("before"); !ok || string(v) != "crash" {
		t.Fatalf("new leader lost a committed entry: got %q ok=%v", v, ok)
	}
	if err := proposeAndWait(t, c, second, "after", "election"); err != nil {
		t.Fatal(err)
	}
	if err := c.Invariants().Err(); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerCatchesUpAfterRestart(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{
		Nodes:                  3,
		Seed:                   4,
		Network:                perfectNetwork(),
		SnapshotThreshold:      10,
		SnapshotCatchUpEntries: 2,
	})

	leader, err := c.RunUntilLeader(500)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}

	var follower *Replica
	for _, r := range c.LiveReplicas() {
		if r.ID != leader.ID {
			follower = r
			break
		}
	}
	c.Crash(follower.ID)

	// Write enough while the follower is down that the leader compacts past
	// what the follower holds, forcing a snapshot transfer on recovery.
	for i := 0; i < 40; i++ {
		if err := proposeAndWait(t, c, leader, fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
	}

	if err := c.Restart(follower.ID); err != nil {
		t.Fatalf("restart: %v", err)
	}
	follower = c.Replica(follower.ID)

	tickN(t, c, 400)

	if got := follower.Store.Len(); got != 40 {
		t.Fatalf("restarted follower has %d keys, want 40", got)
	}
	if err := c.Invariants().Err(); err != nil {
		t.Fatal(err)
	}
}

func TestLinearizableReadFromFollower(t *testing.T) {
	c := newTestCluster(t, ClusterConfig{Nodes: 3, Seed: 5, Network: perfectNetwork()})

	leader, err := c.RunUntilLeader(500)
	if err != nil {
		t.Fatalf("no leader: %v", err)
	}
	if err := proposeAndWait(t, c, leader, "colour", "green"); err != nil {
		t.Fatal(err)
	}

	var follower *Replica
	for _, r := range c.LiveReplicas() {
		if r.ID != leader.ID {
			follower = r
			break
		}
	}

	read, err := follower.Node.StartRead()
	if err != nil {
		t.Fatalf("start read: %v", err)
	}

	done := false
	for i := 0; i < 200 && !done; i++ {
		if err := c.Tick(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-read.Done:
			done = true
		default:
		}
	}
	if !done {
		t.Fatal("follower read never completed")
	}
	if err := read.Err(); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	// The read must observe the write that completed before it started.
	if v, ok := follower.Store.Get("colour"); !ok || string(v) != "green" {
		t.Fatalf("linearizable read on follower saw %q ok=%v, want %q", v, ok, "green")
	}
}

// tickN advances the cluster by n ticks, failing on any invariant violation.
func tickN(t *testing.T, c *Cluster, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := c.Tick(); err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
	}
}

// proposeAndWait proposes a Put on the given leader and ticks until it is
// applied.
func proposeAndWait(t *testing.T, c *Cluster, leader *Replica, key, value string) error {
	t.Helper()

	data, err := kv.EncodePut(0, 0, key, []byte(value))
	if err != nil {
		return err
	}
	pending, err := leader.Node.Propose(data)
	if err != nil {
		return err
	}

	for i := 0; i < 500; i++ {
		if err := c.Tick(); err != nil {
			return err
		}
		select {
		case resp := <-pending.Done:
			if resp.Err != nil {
				return resp.Err
			}
			if _, ok := resp.Result.(*kvpb.Result); !ok {
				return fmt.Errorf("unexpected result type %T", resp.Result)
			}
			return nil
		default:
		}
	}
	return fmt.Errorf("proposal of %s=%s never completed", key, value)
}
