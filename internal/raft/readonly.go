package raft

import (
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// ReadState is the result of a linearizable read request. Once the caller's
// state machine has applied up to Index, reading it locally is guaranteed to
// observe every write that was committed before the read was issued.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// readIndexStatus tracks one in-flight ReadIndex request and the heartbeat
// acknowledgements gathered for it.
type readIndexStatus struct {
	// req is the originating message. For a read issued on the leader itself
	// it is a synthetic message whose From is the leader's own id.
	req *pb.Message
	// index is the leader's commit index at the moment the read was accepted.
	index uint64
	acks  map[uint64]struct{}
}

// readOnly implements the ReadIndex protocol's bookkeeping: requests are
// queued in arrival order and confirmed by a round of heartbeats carrying the
// request's context. Because a later request's heartbeat round also proves
// that every earlier request's leader was still current, confirming one
// request releases every request queued ahead of it.
type readOnly struct {
	pendingReadIndex map[string]*readIndexStatus
	readIndexQueue   [][]byte
}

func newReadOnly() *readOnly {
	return &readOnly{pendingReadIndex: make(map[string]*readIndexStatus)}
}

// addRequest records a read request. Duplicate contexts are ignored so a
// retrying client cannot corrupt the queue.
func (ro *readOnly) addRequest(index uint64, m *pb.Message) {
	ctx := string(m.Context)
	if _, ok := ro.pendingReadIndex[ctx]; ok {
		return
	}
	ro.pendingReadIndex[ctx] = &readIndexStatus{
		req:   m,
		index: index,
		acks:  make(map[uint64]struct{}),
	}
	ro.readIndexQueue = append(ro.readIndexQueue, m.Context)
}

// recvAck records a heartbeat response for the given context and returns the
// set of nodes that have now acknowledged it.
func (ro *readOnly) recvAck(id uint64, context []byte) map[uint64]struct{} {
	rs, ok := ro.pendingReadIndex[string(context)]
	if !ok {
		return nil
	}
	rs.acks[id] = struct{}{}
	return rs.acks
}

// advance releases every queued request up to and including the one matching
// the given context.
func (ro *readOnly) advance(context []byte) []*readIndexStatus {
	var (
		i       int
		found   bool
		release []*readIndexStatus
	)

	ctx := string(context)
	for _, queued := range ro.readIndexQueue {
		i++
		rs, ok := ro.pendingReadIndex[string(queued)]
		if !ok {
			panic("raft: read-only queue and pending map are out of sync")
		}
		release = append(release, rs)
		if string(queued) == ctx {
			found = true
			break
		}
	}

	if !found {
		return nil
	}
	ro.readIndexQueue = ro.readIndexQueue[i:]
	for _, rs := range release {
		delete(ro.pendingReadIndex, string(rs.req.Context))
	}
	return release
}

// lastPendingRequestCtx returns the context of the newest queued request,
// which is the one the leader attaches to its next heartbeat round.
func (ro *readOnly) lastPendingRequestCtx() []byte {
	if len(ro.readIndexQueue) == 0 {
		return nil
	}
	return ro.readIndexQueue[len(ro.readIndexQueue)-1]
}

func (ro *readOnly) reset() {
	ro.pendingReadIndex = make(map[string]*readIndexStatus)
	ro.readIndexQueue = nil
}
