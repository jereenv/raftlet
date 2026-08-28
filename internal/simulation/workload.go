package simulation

import (
	"fmt"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/node"
	"github.com/jereenv/raftlet/proto/kvpb"
)

// WorkloadConfig controls the client traffic the simulation generates.
type WorkloadConfig struct {
	// Clients is the number of concurrent clients. Each has at most one
	// operation in flight, which is what makes the recorded history a valid
	// input to the linearizability checker.
	Clients int
	// Keys is the size of the key space. A small key space concentrates
	// contention, which is what makes conflicts and CAS failures common.
	Keys int
	// StartRate is the probability per tick that an idle client starts an
	// operation.
	StartRate float64
	// ReadFraction is the share of operations that are linearizable reads.
	ReadFraction float64
	// Timeout is how many ticks a client waits before abandoning an
	// operation.
	Timeout uint64
	// MaxOps caps the recorded history. The linearizability check is
	// exponential in the worst case, so histories must stay bounded.
	MaxOps int
}

// DefaultWorkloadConfig is a contended read-write mix.
func DefaultWorkloadConfig() WorkloadConfig {
	return WorkloadConfig{
		Clients:      4,
		Keys:         6,
		StartRate:    0.35,
		ReadFraction: 0.35,
		Timeout:      120,
		MaxOps:       400,
	}
}

// client is one simulated client.
type client struct {
	index    int
	clientID uint64
	seq      uint64
	op       *inflightOp
}

type inflightOp struct {
	op       Operation
	pending  *node.Pending
	read     *node.Read
	store    *kv.Store
	deadline uint64
}

// Workload drives clients against a Cluster and records what they observed as
// a history that can be checked for linearizability.
type Workload struct {
	cfg     WorkloadConfig
	cluster *Cluster

	clients []*client
	keys    []string
	// lastSeen is the value a client most recently observed for a key. It is
	// used as the expectation for compare-and-swap so that some of them
	// actually succeed instead of every CAS being a trivial rejection.
	lastSeen map[string][]byte

	history []Operation
	clock   int64

	started   int
	completed int
	abandoned int
	rejected  int
}

// NewWorkload creates a workload bound to a cluster.
func NewWorkload(c *Cluster, cfg WorkloadConfig) *Workload {
	if cfg.Clients == 0 {
		cfg = DefaultWorkloadConfig()
	}
	w := &Workload{
		cfg:      cfg,
		cluster:  c,
		lastSeen: make(map[string][]byte),
		keys:     make([]string, cfg.Keys),
	}
	for i := range w.keys {
		w.keys[i] = fmt.Sprintf("key-%d", i)
	}
	for i := 0; i < cfg.Clients; i++ {
		w.clients = append(w.clients, &client{
			index: i,
			// Client ids start above zero because zero disables the state
			// machine's de-duplication.
			clientID: uint64(i + 1),
		})
	}
	return w
}

// Step advances the workload by one tick. It must be called once per cluster
// tick, after the tick.
func (w *Workload) Step() {
	for _, c := range w.clients {
		if c.op != nil {
			w.poll(c)
			continue
		}
		if len(w.history) >= w.cfg.MaxOps {
			continue
		}
		if w.cluster.Rand().Float64() < w.cfg.StartRate {
			w.start(c)
		}
	}
}

// History returns the recorded operations.
func (w *Workload) History() []Operation { return w.history }

// Stats returns counts of what happened, for test output.
func (w *Workload) Stats() (started, completed, abandoned, rejected int) {
	return w.started, w.completed, w.abandoned, w.rejected
}

// Finish abandons any operation still in flight so the history is complete.
// A write whose outcome was never observed is kept with an unknown result: it
// may or may not have taken effect, and the checker accounts for both.
func (w *Workload) Finish() {
	for _, c := range w.clients {
		if c.op == nil {
			continue
		}
		w.poll(c)
		if c.op != nil {
			w.abandon(c)
		}
	}
}

func (w *Workload) next() int64 {
	w.clock++
	return w.clock
}

func (w *Workload) start(c *client) {
	rnd := w.cluster.Rand()
	key := w.keys[rnd.IntN(len(w.keys))]

	if rnd.Float64() < w.cfg.ReadFraction {
		w.startRead(c, key)
		return
	}
	w.startWrite(c, key)
}

func (w *Workload) startRead(c *client, key string) {
	// Reads may be served by any replica: a follower forwards the read index
	// request to the leader, so this exercises that path too.
	live := w.cluster.LiveReplicas()
	if len(live) == 0 {
		return
	}
	r := live[w.cluster.Rand().IntN(len(live))]

	rd, err := r.Node.StartRead()
	if err != nil {
		w.rejected++
		return
	}
	w.started++
	c.op = &inflightOp{
		op: Operation{
			ClientID: c.index,
			Key:      key,
			Kind:     OpGet,
			Call:     w.next(),
		},
		read:     rd,
		store:    r.Store,
		deadline: w.cluster.Now() + w.cfg.Timeout,
	}
}

func (w *Workload) startWrite(c *client, key string) {
	leader := w.cluster.Leader()
	if leader == nil {
		w.rejected++
		return
	}

	rnd := w.cluster.Rand()
	c.seq++
	value := []byte(fmt.Sprintf("c%d-s%d", c.clientID, c.seq))

	var (
		data []byte
		err  error
		op   = Operation{ClientID: c.index, Key: key}
	)
	switch n := rnd.IntN(10); {
	case n < 5:
		op.Kind = OpPut
		op.Value = value
		data, err = kv.EncodePut(c.clientID, c.seq, key, value)
	case n < 7:
		op.Kind = OpDelete
		data, err = kv.EncodeDelete(c.clientID, c.seq, key)
	default:
		op.Kind = OpCAS
		op.Value = value
		expected, seen := w.lastSeen[key]
		// Half the time expect what we last saw, which sometimes still holds;
		// otherwise expect the key to be absent. Both outcomes are checked.
		if seen && rnd.IntN(2) == 0 {
			op.Expected = expected
		} else {
			op.ExpectAbsent = true
		}
		data, err = kv.EncodeCAS(c.clientID, c.seq, key, op.Expected, value, op.ExpectAbsent)
	}
	if err != nil {
		w.rejected++
		return
	}

	pending, err := leader.Node.Propose(data)
	if err != nil {
		w.rejected++
		return
	}

	w.started++
	op.Call = w.next()
	c.op = &inflightOp{
		op:       op,
		pending:  pending,
		store:    leader.Store,
		deadline: w.cluster.Now() + w.cfg.Timeout,
	}
}

// poll checks whether the client's operation finished.
func (w *Workload) poll(c *client) {
	op := c.op
	if op.read != nil {
		select {
		case <-op.read.Done:
			if err := op.read.Err(); err != nil {
				// A read has no effect, so an unanswered read simply is not
				// part of the history. Dropping it is sound; keeping it as
				// "unknown" would weaken the check for no reason.
				c.op = nil
				w.abandoned++
				return
			}
			value, found := op.store.Get(op.op.Key)
			op.op.Ok = true
			op.op.Found = found
			op.op.Read = value
			op.op.Return = w.next()
			if found {
				w.lastSeen[op.op.Key] = value
			} else {
				delete(w.lastSeen, op.op.Key)
			}
			w.history = append(w.history, op.op)
			w.completed++
			c.op = nil
		default:
			if w.cluster.Now() >= op.deadline {
				c.op = nil
				w.abandoned++
			}
		}
		return
	}

	select {
	case resp := <-op.pending.Done:
		if resp.Err != nil {
			// The proposal may still commit later, so record it as an
			// operation whose effect is unknown rather than dropping it.
			w.abandon(c)
			return
		}
		result, ok := resp.Result.(*kvpb.Result)
		if !ok {
			w.abandon(c)
			return
		}
		op.op.Ok = result.Ok
		op.op.Found = result.Found
		op.op.Read = result.Value
		op.op.Return = w.next()
		w.history = append(w.history, op.op)
		w.completed++
		w.recordSeen(op.op)
		c.op = nil
	default:
		if w.cluster.Now() >= op.deadline {
			w.abandon(c)
		}
	}
}

// abandon records a write whose outcome the client never learned.
func (w *Workload) abandon(c *client) {
	op := c.op
	op.op.Unknown = true
	op.op.Return = op.op.Call
	w.history = append(w.history, op.op)
	w.abandoned++
	c.op = nil
}

// recordSeen updates the client's idea of a key's value from a completed
// write, so that later compare-and-swaps have a plausible expectation.
func (w *Workload) recordSeen(op Operation) {
	switch op.Kind {
	case OpPut:
		w.lastSeen[op.Key] = op.Value
	case OpDelete:
		delete(w.lastSeen, op.Key)
	case OpCAS:
		if op.Ok {
			w.lastSeen[op.Key] = op.Value
		}
	}
}
