package simulation

import (
	"math/rand/v2"
	"sort"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// NetworkConfig describes how unpleasant the simulated network is.
//
// Every probability is evaluated against the run's seeded PRNG, so a run that
// exposes a bug replays identically from the same seed.
type NetworkConfig struct {
	// MinDelay and MaxDelay bound the delivery latency in logical ticks.
	// A range wider than one tick is what produces message reordering: two
	// messages sent in the same tick can arrive in either order.
	MinDelay int
	MaxDelay int

	// DropRate is the probability that a message is silently discarded.
	DropRate float64

	// DuplicateRate is the probability that a message is delivered twice, at
	// independently chosen times. Raft RPCs must be idempotent, and this is
	// what proves it.
	DuplicateRate float64
}

// DefaultNetworkConfig is a mildly hostile network: everything is delayed, a
// small fraction of messages is lost, and a smaller fraction arrives twice.
func DefaultNetworkConfig() NetworkConfig {
	return NetworkConfig{MinDelay: 1, MaxDelay: 4, DropRate: 0.02, DuplicateRate: 0.02}
}

// NetworkStats counts what the network did, for test output.
type NetworkStats struct {
	Sent       uint64
	Delivered  uint64
	Dropped    uint64
	Duplicated uint64
	Partitiond uint64
}

type inflight struct {
	at  uint64
	seq uint64
	m   *pb.Message
}

// Network is a deterministic, in-memory replacement for the gRPC transport.
//
// It holds messages in a queue keyed by the logical tick at which they become
// deliverable. Partitions and crashes are evaluated at delivery time rather
// than send time, which models a network that drops packets already in
// flight and lets a heal release whatever was still queued.
type Network struct {
	rnd *rand.Rand
	cfg NetworkConfig

	queue []inflight
	seq   uint64

	// partition maps a node to its partition group. Nodes in different groups
	// cannot communicate. Group 0 is the default, so an unconfigured network
	// is fully connected.
	partition map[uint64]int
	down      map[uint64]bool

	stats NetworkStats
}

// NewNetwork creates a network driven by the given PRNG.
func NewNetwork(rnd *rand.Rand, cfg NetworkConfig) *Network {
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	if cfg.MinDelay < 1 {
		// A message must take at least one tick, otherwise a node could
		// observe its own request answered within the tick that sent it.
		cfg.MinDelay = 1
		if cfg.MaxDelay < 1 {
			cfg.MaxDelay = 1
		}
	}
	return &Network{
		rnd:       rnd,
		cfg:       cfg,
		partition: make(map[uint64]int),
		down:      make(map[uint64]bool),
	}
}

// transport adapts the network to the node.Transport interface for one sender.
type transport struct {
	net  *Network
	from uint64
	now  func() uint64
}

// Send implements node.Transport.
func (t *transport) Send(msgs []*pb.Message) {
	t.net.send(t.now(), t.from, msgs)
}

// TransportFor returns the transport a given node should be built with. now
// supplies the current logical tick.
func (n *Network) TransportFor(id uint64, now func() uint64) *transport {
	return &transport{net: n, from: id, now: now}
}

func (n *Network) send(now uint64, from uint64, msgs []*pb.Message) {
	for _, m := range msgs {
		n.stats.Sent++
		if n.rnd.Float64() < n.cfg.DropRate {
			n.stats.Dropped++
			continue
		}
		n.enqueue(now, m)
		if n.rnd.Float64() < n.cfg.DuplicateRate {
			n.stats.Duplicated++
			n.enqueue(now, m)
		}
	}
	_ = from
}

func (n *Network) enqueue(now uint64, m *pb.Message) {
	span := n.cfg.MaxDelay - n.cfg.MinDelay + 1
	delay := n.cfg.MinDelay + n.rnd.IntN(span)
	n.seq++
	n.queue = append(n.queue, inflight{at: now + uint64(delay), seq: n.seq, m: m})
}

// Deliver returns every message due at or before now, in a deterministic
// order, removing them from the queue. Messages blocked by a partition or by a
// crashed endpoint are discarded here.
func (n *Network) Deliver(now uint64) []*pb.Message {
	if len(n.queue) == 0 {
		return nil
	}

	var (
		due       []inflight
		remaining = n.queue[:0]
	)
	for _, f := range n.queue {
		if f.at <= now {
			due = append(due, f)
			continue
		}
		remaining = append(remaining, f)
	}
	n.queue = remaining

	// Sort by scheduled time then by send sequence so that the delivery order
	// is a pure function of the seed.
	sort.Slice(due, func(i, j int) bool {
		if due[i].at != due[j].at {
			return due[i].at < due[j].at
		}
		return due[i].seq < due[j].seq
	})

	out := make([]*pb.Message, 0, len(due))
	for _, f := range due {
		if n.down[f.m.From] || n.down[f.m.To] {
			n.stats.Dropped++
			continue
		}
		if n.partition[f.m.From] != n.partition[f.m.To] {
			n.stats.Partitiond++
			continue
		}
		n.stats.Delivered++
		out = append(out, f.m)
	}
	return out
}

// Partition splits the cluster into the given groups. Nodes not named in any
// group stay in the default group.
func (n *Network) Partition(groups ...[]uint64) {
	n.partition = make(map[uint64]int)
	for i, group := range groups {
		for _, id := range group {
			// Group numbering starts at 1 so that unnamed nodes, which map to
			// the zero value, form their own group.
			n.partition[id] = i + 1
		}
	}
}

// Heal removes all partitions.
func (n *Network) Heal() {
	n.partition = make(map[uint64]int)
}

// SetDown marks a node as crashed or recovered. A crashed node neither sends
// nor receives.
func (n *Network) SetDown(id uint64, down bool) {
	if down {
		n.down[id] = true
		return
	}
	delete(n.down, id)
}

// Stats returns a copy of the network counters.
func (n *Network) Stats() NetworkStats { return n.stats }

// Pending reports how many messages are still in flight.
func (n *Network) Pending() int { return len(n.queue) }
