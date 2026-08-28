// This file implements a linearizability checker for the key-value register
// model: given a recorded history of client operations, it decides whether some
// sequential ordering of those operations, consistent with real time, explains
// every observed result.
package simulation

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

// OpKind identifies the operation performed.
type OpKind int

const (
	OpPut OpKind = iota
	OpGet
	OpDelete
	OpCAS
)

func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "put"
	case OpGet:
		return "get"
	case OpDelete:
		return "delete"
	case OpCAS:
		return "cas"
	default:
		return fmt.Sprintf("OpKind(%d)", int(k))
	}
}

// Operation is one client operation in a recorded history.
type Operation struct {
	ClientID     int
	Key          string
	Kind         OpKind
	Value        []byte // new value for Put and CAS
	Expected     []byte // CAS: the value the client expected to find
	ExpectAbsent bool   // CAS: the client expected the key to be absent

	// Unknown is true when the client never learned the outcome (timeout or
	// lost leadership). Such an operation may or may not have taken effect,
	// and if it did, it may have done so at any point after Call.
	Unknown bool

	Ok    bool   // observed: the operation's conditional part succeeded
	Found bool   // observed: whether the key existed before the operation
	Read  []byte // observed: the value the key held before the operation

	Call   int64 // logical time the operation was invoked
	Return int64 // logical time the result was observed; ignored when Unknown
}

// linSearchBudget bounds the number of steps the Wing & Gong search may take on
// a single key. The search is worst-case exponential, so without a ceiling a
// pathological history would hang the test suite instead of failing it. Hitting
// the ceiling is explicitly *not* a linearizability violation, and the error
// returned in that case says so.
const linSearchBudget = 2_000_000

// ErrInconclusive wraps the error returned when the search budget runs out.
// Callers must treat it as "we do not know", never as a violation: a history
// that is too concurrent to decide is not a history that is wrong.
var ErrInconclusive = errors.New("linearizability check inconclusive")

// CheckLinearizable reports whether the history is linearizable under the
// key-value register model. It returns nil when it is, and an error naming the
// key whose sub-history could not be linearized otherwise.
//
// Every operation touches exactly one key and operations on distinct keys
// commute, so a history is linearizable exactly when each key's sub-history is.
// Checking per key turns one huge exponential search into several small ones.
//
// Note on the model: the post-state of a Put or a matching CAS is its Value, so
// a nil Value means "the key becomes absent". Callers that want to store an
// empty value should use a non-nil zero-length slice.
func CheckLinearizable(history []Operation) error {
	// First-appearance ordering (rather than map iteration order) keeps the
	// error reported for a multi-key failure stable across runs.
	order := make([]string, 0, len(history))
	byKey := make(map[string][]*Operation, len(history))
	for i := range history {
		key := history[i].Key
		if _, seen := byKey[key]; !seen {
			order = append(order, key)
		}
		byKey[key] = append(byKey[key], &history[i])
	}

	for _, key := range order {
		if err := linCheckKey(key, byKey[key]); err != nil {
			return err
		}
	}
	return nil
}

// linNode is one event (a call or a return) in the doubly linked list the
// search walks. Calls and returns are separate nodes so that "lifting" a
// linearized operation removes both of its endpoints in O(1) and restoring it
// during backtracking is just as cheap.
type linNode struct {
	prev, next *linNode
	match      *linNode // on a call node: its return node; nil on return nodes
	op         *Operation
	id         int // index of the operation within its key's sub-history
	isReturn   bool
	time       int64
}

// linLift removes a call node and its matching return node from the list.
// Because no other node is ever removed between the lift and the matching
// unlift, the neighbour pointers stored inside the removed nodes stay valid and
// linUnlift can splice them straight back in.
func (n *linNode) linLift() {
	n.prev.next = n.next
	n.next.prev = n.prev
	r := n.match
	r.prev.next = r.next
	r.next.prev = r.prev
}

// linUnlift reverses linLift. The return node is restored first so that a call
// adjacent to its own return is spliced back in the correct order.
func (n *linNode) linUnlift() {
	r := n.match
	r.prev.next = r
	r.next.prev = r
	n.prev.next = n
	n.next.prev = n
}

// linChoice records a linearization decision so backtracking can undo it.
type linChoice struct {
	call  *linNode
	state []byte // the state *before* the call was applied
}

// linBitset is a fixed-width set of operation indices. A bitset (rather than a
// map or a slice of bools) is used because it doubles as a cheap, fixed-length
// memoisation key.
type linBitset []uint64

func linNewBitset(n int) linBitset {
	return make(linBitset, (n+63)/64)
}

func (b linBitset) linSet(i int)   { b[i/64] |= 1 << (uint(i) % 64) }
func (b linBitset) linClear(i int) { b[i/64] &^= 1 << (uint(i) % 64) }

// linMemoKey encodes a (linearized-set, state) pair as a map key. The bitset is
// fixed-width for a given sub-history, so the state suffix can never be
// confused with bitset bytes. The single tag byte distinguishes an absent key
// (nil) from a present one, which a raw byte comparison could not.
func linMemoKey(b linBitset, state []byte) string {
	buf := make([]byte, 0, len(b)*8+1+len(state))
	var word [8]byte
	for _, w := range b {
		binary.LittleEndian.PutUint64(word[:], w)
		buf = append(buf, word[:]...)
	}
	if state == nil {
		buf = append(buf, 0)
	} else {
		buf = append(buf, 1)
		buf = append(buf, state...)
	}
	return string(buf)
}

// linApply runs one operation against the sequential model. state is the value
// the key holds, or nil when the key is absent. It returns the post-state and
// whether the operation's recorded output is consistent with having run here.
func linApply(op *Operation, state []byte) ([]byte, bool) {
	found := state != nil

	var ok bool
	var post []byte
	switch op.Kind {
	case OpPut:
		ok, post = true, op.Value
	case OpDelete:
		ok, post = found, nil
	case OpGet:
		ok, post = true, state
	case OpCAS:
		matched := (op.ExpectAbsent && state == nil) ||
			(!op.ExpectAbsent && state != nil && bytes.Equal(state, op.Expected))
		ok = matched
		if matched {
			post = op.Value
		} else {
			post = state
		}
	default:
		// An unrecognised kind has no model, so no ordering can justify it.
		return nil, false
	}

	// An operation whose outcome the client never learned constrains nothing
	// about the observed output, but it still moves the state: the request may
	// have been committed by the cluster even though the reply was lost.
	if op.Unknown {
		return post, true
	}

	if ok != op.Ok || found != op.Found {
		return nil, false
	}
	// Read is meaningless when the key was absent, so it is only compared when
	// the operation reports having found something.
	if found && !bytes.Equal(state, op.Read) {
		return nil, false
	}
	return post, true
}

// linCheckKey runs the Wing & Gong search over a single key's sub-history.
//
// The idea: repeatedly try to linearize the earliest still-pending call. If the
// model accepts it, commit to that choice and restart the scan from the front
// of the list. If the scan instead reaches a return event, every call before it
// failed, so the most recent choice must have been wrong and we backtrack.
// Memoising (linearized-set, state) pairs collapses the many orderings that
// reach the same configuration, which is what makes the search tractable.
func linCheckKey(key string, ops []*Operation) error {
	n := len(ops)
	if n == 0 {
		return nil
	}

	events := make([]*linNode, 0, 2*n)
	for i, op := range ops {
		ret := op.Return
		switch {
		case op.Unknown:
			// Treating the return as infinitely far in the future lets the
			// operation be ordered after everything else, which models "it may
			// never have taken effect at all".
			ret = math.MaxInt64
		case ret < op.Call:
			// A malformed record must not be able to invert a call and its own
			// return; the linked-list invariants depend on that ordering.
			ret = op.Call
		}
		call := &linNode{op: op, id: i, time: op.Call}
		call.match = &linNode{op: op, id: i, isReturn: true, time: ret}
		events = append(events, call, call.match)
	}

	// (time, isReturn, index) is a total order over the events, so the search
	// explores the same tree on every run and failures are reproducible.
	sort.Slice(events, func(a, b int) bool {
		x, y := events[a], events[b]
		if x.time != y.time {
			return x.time < y.time
		}
		if x.isReturn != y.isReturn {
			return !x.isReturn
		}
		return x.id < y.id
	})

	head := &linNode{}
	head.prev, head.next = head, head
	for _, e := range events {
		e.prev, e.next = head.prev, head
		head.prev.next = e
		head.prev = e
	}

	var state []byte // nil: the key is absent
	linearized := linNewBitset(n)
	visited := make(map[string]struct{})
	stack := make([]linChoice, 0, n)

	entry := head.next
	steps := 0
	for head.next != head {
		steps++
		if steps > linSearchBudget {
			return fmt.Errorf(
				"%w for key %q: the search budget of %d steps was exhausted, "+
					"so the history was neither proved nor disproved linearizable",
				ErrInconclusive, key, linSearchBudget)
		}

		// entry == head means the scan ran off the end of the list without
		// meeting a return event. That cannot happen while the list is
		// non-empty (the last event is always a return), but falling through to
		// backtracking keeps the loop safe rather than looping forever.
		if entry != head && !entry.isReturn {
			if post, ok := linApply(entry.op, state); ok {
				linearized.linSet(entry.id)
				memo := linMemoKey(linearized, post)
				if _, seen := visited[memo]; !seen {
					visited[memo] = struct{}{}
					stack = append(stack, linChoice{call: entry, state: state})
					entry.linLift()
					state = post
					entry = head.next
					continue
				}
				// This configuration was already explored and led nowhere, so
				// undo the tentative mark and move on.
				linearized.linClear(entry.id)
			}
			entry = entry.next
			continue
		}

		// A return whose call is still pending: no operation between here and
		// the front of the list can be linearized next, so the last committed
		// choice was wrong.
		if len(stack) == 0 {
			return fmt.Errorf("history is not linearizable: no valid ordering exists for the %d operation(s) on key %q", n, key)
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized.linClear(top.call.id)
		top.call.linUnlift()
		entry = top.call.next
	}

	return nil
}
