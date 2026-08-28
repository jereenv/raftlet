// Package transport carries Raft messages between peers over gRPC.
//
// The service is a single client-streaming RPC: a sender opens one long-lived
// stream per peer and pushes messages onto it. That shape is chosen because
// Raft traffic is high-rate, small and one-way — the reply to an AppendEntries
// is itself a Raft message travelling the other way, not an RPC response — so
// paying for a request/response round trip per message would waste a stream
// setup and a head-of-line block on every heartbeat.
//
// Delivery is best effort by design. Raft is defined to tolerate loss,
// duplication and reordering: the leader retries whatever a follower missed on
// the next heartbeat. That licence is what lets the send path drop instead of
// block, which is the single most important property of this package — see
// GRPCTransport.Send.
package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftpb "github.com/jereenv/raftlet/proto/raftpb"
)

const (
	// maxMessageBytes bounds a single Raft message on the wire. gRPC defaults
	// to a 4 MiB receive limit, which a snapshot message will blow straight
	// through: a snapshot carries the whole state machine in one Message.
	maxMessageBytes = 64 << 20 // 64 MiB

	// defaultQueueSize is the per-peer outbound buffer used when Options
	// leaves QueueSize unset. A few hundred messages is enough to absorb a
	// burst of AppendEntries while a stream is being re-established, without
	// letting a dead peer accumulate unbounded memory.
	defaultQueueSize = 256

	// Reconnect backoff bounds. A peer that is down is retried at a doubling
	// interval so a partitioned cluster does not spin at full speed, while a
	// peer that has merely restarted is picked back up within 50ms.
	minReconnectBackoff = 50 * time.Millisecond
	maxReconnectBackoff = 2 * time.Second
)

// Receiver is the local Raft node that inbound messages are delivered to.
//
// It is deliberately narrower than *node.Node: the transport has no business
// knowing anything else about the node, and the narrow interface is what makes
// the server testable without a real replica behind it.
type Receiver interface {
	Recv(m *raftpb.Message) error
}

// Logger matches internal/raft.Logger, so a caller can pass the same logger it
// gives the Raft core.
type Logger interface {
	Logf(format string, args ...any)
}

// nopLogger absorbs log output when the caller supplies no Logger. Storing a
// no-op rather than nil means the send path never has to nil-check.
type nopLogger struct{}

func (nopLogger) Logf(string, ...any) {}

// ServerOptions returns the grpc.ServerOption values a server must be built
// with so that large snapshot messages are accepted. Message size limits are
// enforced independently at each end, so a server that omits these will reject
// a snapshot the client was perfectly willing to send.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
	}
}

// Server implements raftpb.RaftTransportServer by handing every message it
// receives to the local Raft node.
type Server struct {
	raftpb.UnimplementedRaftTransportServer

	recv   Receiver
	logger Logger
}

// Compile-time proof that Server still satisfies the generated interface. If a
// regenerated stub changes the handler signature this line fails to build,
// which is a far better failure than a runtime registration panic.
var _ raftpb.RaftTransportServer = (*Server)(nil)

// NewServer builds a Server delivering into r. A nil logger is tolerated.
func NewServer(r Receiver, logger Logger) *Server {
	if logger == nil {
		logger = nopLogger{}
	}
	return &Server{recv: r, logger: logger}
}

// Send drains one peer's stream until the peer closes it.
//
// A message the node rejects is logged and skipped rather than returned as an
// error: returning would tear down the stream, and the peer would then have to
// reconnect and retransmit everything in flight because one message was
// malformed. Raft already treats a rejected message as a message that was
// never delivered, so dropping it is exactly the behaviour the core expects.
func (s *Server) Send(stream grpc.ClientStreamingServer[raftpb.Message, raftpb.Ack]) error {
	for {
		m, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// The peer closed its half of the stream: acknowledge and finish.
			return stream.SendAndClose(&raftpb.Ack{})
		}
		if err != nil {
			return err
		}
		if err := s.recv.Recv(m); err != nil {
			s.logger.Logf("transport: node rejected message from %d: %v", m.GetFrom(), err)
		}
	}
}

// Peer is a peer's identity and dial address.
type Peer struct {
	ID   uint64
	Addr string
}

// Options configures a GRPCTransport.
type Options struct {
	// Self is the local node's id, used only to skip it in Peers.
	Self uint64
	// Peers are the remote nodes. It may include Self, which is ignored.
	Peers []Peer
	// Logger receives connection-level diagnostics. Optional.
	Logger Logger
	// QueueSize is the per-peer outbound queue depth. Defaults to 256.
	QueueSize int
	// DialOptions are extra gRPC dial options, appended after the defaults so
	// a caller can override them (for example to supply real credentials).
	DialOptions []grpc.DialOption
}

// TransportStats is a snapshot of the transport's counters.
type TransportStats struct {
	// Sent is the number of messages written to a peer stream.
	Sent uint64
	// Dropped is the number of messages discarded without being attempted,
	// because the peer's queue was full, the peer is unknown, or the transport
	// is closed.
	Dropped uint64
	// Failed is the number of messages that were dequeued but could not be
	// handed to the wire because the stream was broken.
	Failed uint64
}

// peer is one remote node: its connection, its outbound queue, and nothing
// else. The ClientConn is created once and reused; only the stream on top of
// it is torn down and re-established when the link breaks.
type peer struct {
	id     uint64
	addr   string
	conn   *grpc.ClientConn
	client raftpb.RaftTransportClient
	queue  chan *raftpb.Message
}

// GRPCTransport sends Raft messages to peers over gRPC. It satisfies
// node.Transport.
//
// One goroutine per peer owns that peer's stream, so a slow or dead peer can
// never delay another peer or the node's driver loop.
type GRPCTransport struct {
	self   uint64
	logger Logger
	peers  map[uint64]*peer

	// ctx is cancelled by Close. Every peer goroutine and every stream is
	// derived from it, so cancelling unblocks even a send that is stuck on
	// gRPC flow control.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error

	sent    atomic.Uint64
	dropped atomic.Uint64
	failed  atomic.Uint64
}

// NewGRPCTransport creates the per-peer connections and starts their sender
// goroutines. The connections are lazy — grpc.NewClient does not block on the
// TCP handshake — so this succeeds even if every peer is currently down, which
// is the normal case when a whole cluster boots at once.
func NewGRPCTransport(opts Options) (*GRPCTransport, error) {
	queueSize := opts.QueueSize
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}
	logger := opts.Logger
	if logger == nil {
		logger = nopLogger{}
	}

	// The defaults come first so that anything in opts.DialOptions overrides
	// them: gRPC applies options in order, last write wins.
	dialOpts := make([]grpc.DialOption, 0, 2+len(opts.DialOptions))
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(maxMessageBytes),
			grpc.MaxCallRecvMsgSize(maxMessageBytes),
		),
	)
	dialOpts = append(dialOpts, opts.DialOptions...)

	ctx, cancel := context.WithCancel(context.Background())
	t := &GRPCTransport{
		self:   opts.Self,
		logger: logger,
		peers:  make(map[uint64]*peer, len(opts.Peers)),
		ctx:    ctx,
		cancel: cancel,
	}

	for _, p := range opts.Peers {
		if p.ID == opts.Self {
			// Messages a node sends to itself are stepped locally by the
			// driver; they never reach the transport.
			continue
		}
		if p.ID == 0 {
			cancel()
			return nil, errors.New("transport: peer id must not be zero")
		}
		if p.Addr == "" {
			cancel()
			return nil, fmt.Errorf("transport: peer %d has no address", p.ID)
		}
		if _, dup := t.peers[p.ID]; dup {
			cancel()
			return nil, fmt.Errorf("transport: duplicate peer id %d", p.ID)
		}

		conn, err := grpc.NewClient(p.Addr, dialOpts...)
		if err != nil {
			cancel()
			// Roll back the connections already made so a failed constructor
			// leaks nothing.
			for _, made := range t.peers {
				_ = made.conn.Close()
			}
			return nil, fmt.Errorf("transport: create client for peer %d at %s: %w", p.ID, p.Addr, err)
		}

		t.peers[p.ID] = &peer{
			id:     p.ID,
			addr:   p.Addr,
			conn:   conn,
			client: raftpb.NewRaftTransportClient(conn),
			queue:  make(chan *raftpb.Message, queueSize),
		}
	}

	for _, p := range t.peers {
		t.wg.Add(1)
		go t.run(p)
	}
	return t, nil
}

// Send hands messages to their peers' queues. It never blocks.
//
// This is the rule the whole package is built around. Send is called from the
// node's driver loop while that loop holds the node's lock, so blocking here
// would stall ticks, proposals and applies for every peer at once — one slow
// follower would freeze the entire replica. Raft tolerates loss, so when a
// peer's queue is full the message is dropped and counted instead; the leader
// retransmits whatever the follower is missing on the next heartbeat.
func (t *GRPCTransport) Send(msgs []*raftpb.Message) {
	for _, m := range msgs {
		if m == nil {
			continue
		}
		p, ok := t.peers[m.GetTo()]
		if !ok {
			t.dropped.Add(1)
			t.logger.Logf("transport: no peer %d for message from %d", m.GetTo(), m.GetFrom())
			continue
		}

		select {
		case <-t.ctx.Done():
			// Closed: nothing will drain the queue any more. Counting the
			// message keeps the books balanced instead of swallowing it.
			t.dropped.Add(1)
			continue
		default:
		}

		select {
		case p.queue <- m:
		default:
			t.dropped.Add(1)
		}
	}
}

// Stats returns a snapshot of the counters. The three values are read
// independently, so they are consistent individually but not with each other —
// which is all a monitoring counter ever needs to be.
func (t *GRPCTransport) Stats() TransportStats {
	return TransportStats{
		Sent:    t.sent.Load(),
		Dropped: t.dropped.Load(),
		Failed:  t.failed.Load(),
	}
}

// Close stops every peer goroutine and closes every connection. It is
// idempotent and safe to call concurrently with Send.
func (t *GRPCTransport) Close() error {
	t.closeOnce.Do(func() {
		// Cancelling first unblocks any goroutine parked in a stream send or a
		// backoff sleep, so the wait below always terminates.
		t.cancel()
		t.wg.Wait()

		var errs []error
		for _, p := range t.peers {
			if err := p.conn.Close(); err != nil {
				errs = append(errs, fmt.Errorf("transport: close peer %d: %w", p.id, err))
			}
		}
		t.closeErr = errors.Join(errs...)
	})
	// sync.Once guarantees a second caller observes everything the first did,
	// so reading closeErr here is race-free.
	return t.closeErr
}

// run owns one peer's stream for the lifetime of the transport.
//
// The stream is established lazily — on the first message, not at startup — so
// a cluster whose members boot in any order does not log a wall of connection
// errors before it has anything to say.
func (t *GRPCTransport) run(p *peer) {
	defer t.wg.Done()

	var (
		stream  grpc.ClientStreamingClient[raftpb.Message, raftpb.Ack]
		cancel  context.CancelFunc
		backoff = minReconnectBackoff
	)
	// dropStream tears down the current stream so the next message rebuilds
	// it. Cancelling the stream's context is what releases its gRPC resources.
	dropStream := func() {
		if cancel != nil {
			cancel()
		}
		stream, cancel = nil, nil
	}
	defer dropStream()

	for {
		var m *raftpb.Message
		select {
		case <-t.ctx.Done():
			return
		case m = <-p.queue:
		}

		if stream == nil {
			s, c, err := t.openStream(p)
			if err != nil {
				t.failed.Add(1)
				t.logger.Logf("transport: connect to peer %d at %s: %v", p.id, p.addr, err)
				if !t.pause(backoff) {
					return
				}
				backoff = nextBackoff(backoff)
				continue
			}
			stream, cancel = s, c
			// A stream that opened resets the penalty; the next outage starts
			// retrying quickly again.
			backoff = minReconnectBackoff
		}

		if err := stream.Send(m); err != nil {
			// The message is lost. Raft's retransmission covers it, so the
			// only work left is to rebuild the stream for the next one.
			t.failed.Add(1)
			t.logger.Logf("transport: send to peer %d: %v", p.id, err)
			dropStream()
			if !t.pause(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		t.sent.Add(1)
	}
}

// openStream starts a new client stream to p. The returned cancel func must be
// called to release it.
func (t *GRPCTransport) openStream(p *peer) (grpc.ClientStreamingClient[raftpb.Message, raftpb.Ack], context.CancelFunc, error) {
	// Deriving from t.ctx means Close tears down in-flight streams too. There
	// is deliberately no dial deadline: gRPC parks stream creation until the
	// connection is ready and reconnects underneath us on its own schedule, so
	// a peer that comes back is picked up without this loop doing anything.
	// Messages that pile up meanwhile are shed by Send, not held here.
	ctx, cancel := context.WithCancel(t.ctx)
	stream, err := p.client.Send(ctx)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return stream, cancel, nil
}

// pause waits for d, reporting false if the transport was closed meanwhile.
func (t *GRPCTransport) pause(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-t.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// nextBackoff doubles d up to the cap. There is no jitter: a Raft cluster is a
// handful of peers reconnecting to distinct addresses, so the thundering herd
// that jitter defends against cannot form, and staying deterministic keeps the
// package free of any random source.
func nextBackoff(d time.Duration) time.Duration {
	next := d * 2
	if next > maxReconnectBackoff {
		return maxReconnectBackoff
	}
	return next
}
