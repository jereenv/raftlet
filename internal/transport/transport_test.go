package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftpb "github.com/jereenv/raftlet/proto/raftpb"
)

// testTimeout bounds every wait in this file. Tests synchronise on channels;
// the timeout exists only so a broken implementation fails instead of hanging.
const testTimeout = 10 * time.Second

// testLogger forwards transport diagnostics to the test log, but stops doing so
// once the test finishes. Background goroutines may still be unwinding then,
// and calling t.Logf after a test has completed panics.
type testLogger struct {
	mu   sync.Mutex
	t    *testing.T
	done bool
}

func newTestLogger(t *testing.T) *testLogger {
	l := &testLogger{t: t}
	t.Cleanup(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.done = true
	})
	return l
}

func (l *testLogger) Logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return
	}
	l.t.Logf(format, args...)
}

// collector is a Receiver that records everything delivered to it and
// optionally rejects selected messages.
type collector struct {
	got chan *raftpb.Message
	// rejectIndex, when set, is the message Index that Recv fails on. It
	// simulates a node that refuses one message without wanting the whole
	// stream torn down.
	rejectIndex uint64
	reject      bool
}

func newCollector(capacity int) *collector {
	return &collector{got: make(chan *raftpb.Message, capacity)}
}

func (c *collector) Recv(m *raftpb.Message) error {
	c.got <- m
	if c.reject && m.GetIndex() == c.rejectIndex {
		return errors.New("collector: rejected")
	}
	return nil
}

// startServer brings up a real gRPC server on an ephemeral loopback port and
// returns its address. The server is stopped when the test ends.
func startServer(t *testing.T, r Receiver) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer(ServerOptions()...)
	raftpb.RegisterRaftTransportServer(srv, NewServer(r, newTestLogger(t)))

	served := make(chan struct{})
	go func() {
		defer close(served)
		if err := srv.Serve(lis); err != nil {
			t.Errorf("serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		srv.Stop()
		// Wait for Serve to return so the goroutine cannot outlive the test.
		<-served
	})

	return lis.Addr().String()
}

// deadAddr returns a loopback address with nothing listening on it: we bind a
// port, learn its number, then release it.
func deadAddr(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

// message builds a distinguishable Raft message; Index doubles as its sequence
// number and Entries carry a payload we can check survived the round trip.
func message(from, to, index uint64) *raftpb.Message {
	return &raftpb.Message{
		Type:  raftpb.MessageType_MESSAGE_TYPE_APPEND,
		From:  from,
		To:    to,
		Term:  7,
		Index: index,
		Entries: []*raftpb.Entry{{
			Term:  7,
			Index: index + 1,
			Type:  raftpb.EntryType_ENTRY_TYPE_NORMAL,
			Data:  []byte(fmt.Sprintf("payload-%d", index)),
		}},
	}
}

// recvWithin takes one message from ch, failing the test if none arrives.
func recvWithin(t *testing.T, ch <-chan *raftpb.Message) *raftpb.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for a message")
		return nil
	}
}

// TestEndToEndDelivery is the happy path: a real server, a real transport, and
// every message arriving with its contents intact.
func TestEndToEndDelivery(t *testing.T) {
	t.Parallel()

	const (
		self  = uint64(1)
		other = uint64(2)
		count = 50
	)

	recvr := newCollector(count)
	addr := startServer(t, recvr)

	tr, err := NewGRPCTransport(Options{
		Self: self,
		Peers: []Peer{
			{ID: self, Addr: "127.0.0.1:1"}, // ignored: this is us
			{ID: other, Addr: addr},
		},
		Logger: newTestLogger(t),
	})
	if err != nil {
		t.Fatalf("NewGRPCTransport: %v", err)
	}
	defer func() {
		if err := tr.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	msgs := make([]*raftpb.Message, 0, count)
	for i := range count {
		msgs = append(msgs, message(self, other, uint64(i)))
	}
	tr.Send(msgs)

	// Index the arrivals rather than assuming an order: the stream preserves
	// order, but the assertion we actually care about is completeness.
	seen := make(map[uint64]*raftpb.Message, count)
	for range count {
		m := recvWithin(t, recvr.got)
		if _, dup := seen[m.GetIndex()]; dup {
			t.Fatalf("message %d delivered twice", m.GetIndex())
		}
		seen[m.GetIndex()] = m
	}

	for i := range count {
		idx := uint64(i)
		m, ok := seen[idx]
		if !ok {
			t.Fatalf("message %d never arrived", idx)
		}
		if m.GetFrom() != self || m.GetTo() != other || m.GetTerm() != 7 {
			t.Errorf("message %d: unexpected envelope: %+v", idx, m)
		}
		if m.GetType() != raftpb.MessageType_MESSAGE_TYPE_APPEND {
			t.Errorf("message %d: type = %v, want APPEND", idx, m.GetType())
		}
		ents := m.GetEntries()
		if len(ents) != 1 {
			t.Fatalf("message %d: got %d entries, want 1", idx, len(ents))
		}
		if want := fmt.Sprintf("payload-%d", idx); string(ents[0].GetData()) != want {
			t.Errorf("message %d: data = %q, want %q", idx, ents[0].GetData(), want)
		}
		if ents[0].GetIndex() != idx+1 {
			t.Errorf("message %d: entry index = %d, want %d", idx, ents[0].GetIndex(), idx+1)
		}
	}

	if got := tr.Stats().Dropped; got != 0 {
		t.Errorf("Dropped = %d, want 0", got)
	}
}

// TestSendDropsWhenQueueFull pins down the contract that matters most: Send
// returns promptly even when the peer is unreachable, shedding load instead of
// blocking the caller's driver loop.
func TestSendDropsWhenQueueFull(t *testing.T) {
	t.Parallel()

	const (
		self  = uint64(1)
		other = uint64(2)
		count = 500
	)

	tr, err := NewGRPCTransport(Options{
		Self:      self,
		Peers:     []Peer{{ID: other, Addr: deadAddr(t)}},
		Logger:    newTestLogger(t),
		QueueSize: 1,
	})
	if err != nil {
		t.Fatalf("NewGRPCTransport: %v", err)
	}
	defer func() {
		if err := tr.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range count {
			tr.Send([]*raftpb.Message{message(self, other, uint64(i))})
		}
	}()

	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Send blocked: it must shed load rather than stall the caller")
	}

	// With a queue of one and no reader keeping up, all but a couple of the
	// messages must have been dropped by the time Send returned.
	stats := tr.Stats()
	if stats.Dropped == 0 {
		t.Fatalf("Dropped = 0, want > 0 (stats: %+v)", stats)
	}
	if stats.Sent != 0 {
		t.Errorf("Sent = %d, want 0: nothing is listening on that address", stats.Sent)
	}
	if stats.Dropped+stats.Sent+stats.Failed > count+1 {
		// +1 because a message may be sitting in the queue, uncounted.
		t.Errorf("counters exceed messages offered: %+v", stats)
	}
}

// TestCloseIsIdempotent checks that shutting down twice, and using the
// transport afterwards, is harmless. Shutdown paths are exactly where a
// double-close panic would surface only in production.
func TestCloseIsIdempotent(t *testing.T) {
	t.Parallel()

	const (
		self  = uint64(1)
		other = uint64(2)
	)

	recvr := newCollector(4)
	addr := startServer(t, recvr)

	tr, err := NewGRPCTransport(Options{
		Self:   self,
		Peers:  []Peer{{ID: other, Addr: addr}},
		Logger: newTestLogger(t),
	})
	if err != nil {
		t.Fatalf("NewGRPCTransport: %v", err)
	}

	tr.Send([]*raftpb.Message{message(self, other, 0)})

	if err := tr.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Sending after Close must be a no-op, not a panic on a closed channel.
	before := tr.Stats().Dropped
	tr.Send([]*raftpb.Message{message(self, other, 1), message(self, other, 2)})
	if after := tr.Stats().Dropped; after != before+2 {
		t.Errorf("Dropped = %d, want %d: messages sent after Close must be counted as dropped", after, before+2)
	}

	// Concurrent Close and Send must not race or panic either.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr.Send([]*raftpb.Message{message(self, other, 3)})
			if err := tr.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	wg.Wait()
}

// TestServerToleratesReceiverError checks that one bad message does not take
// the connection down: the stream still completes cleanly and later messages
// are still delivered.
func TestServerToleratesReceiverError(t *testing.T) {
	t.Parallel()

	const count = 3

	recvr := newCollector(count)
	recvr.reject = true
	recvr.rejectIndex = 1 // the middle message
	addr := startServer(t, recvr)

	// A raw generated client is used here rather than GRPCTransport, because
	// the assertion is about the server half: the client must be able to close
	// the stream and read the Ack back.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close conn: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()

	stream, err := raftpb.NewRaftTransportClient(conn).Send(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	for i := range count {
		if err := stream.Send(message(9, 1, uint64(i))); err != nil {
			t.Fatalf("send message %d: %v", i, err)
		}
	}

	ack, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv: %v: a rejected message must not kill the stream", err)
	}
	if ack == nil {
		t.Fatal("CloseAndRecv returned a nil Ack")
	}

	// Every message reached the receiver, including the ones after the failure.
	for i := range count {
		m := recvWithin(t, recvr.got)
		if m.GetIndex() != uint64(i) {
			t.Fatalf("delivery %d: index = %d, want %d", i, m.GetIndex(), i)
		}
	}
}

// TestNewGRPCTransportRejectsBadPeers covers the constructor's validation: a
// misconfigured peer list is a startup bug and should fail loudly, not turn
// into a silent black hole at runtime.
func TestNewGRPCTransportRejectsBadPeers(t *testing.T) {
	t.Parallel()

	cases := map[string][]Peer{
		"zero id":      {{ID: 0, Addr: "127.0.0.1:1"}},
		"empty addr":   {{ID: 2, Addr: ""}},
		"duplicate id": {{ID: 2, Addr: "127.0.0.1:1"}, {ID: 2, Addr: "127.0.0.1:2"}},
	}

	for name, peers := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tr, err := NewGRPCTransport(Options{Self: 1, Peers: peers})
			if err == nil {
				_ = tr.Close()
				t.Fatal("expected an error, got none")
			}
		})
	}
}
