// Package kv implements the replicated key-value state machine.
//
// Every replica applies the same committed log entries in the same order, so
// the store must be a deterministic function of that sequence: no clocks, no
// randomness, no iteration over an unordered map in a way that affects output.
package kv

import (
	"bytes"
	"fmt"
	"sort"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/proto/kvpb"
)

// Store is a key-value map driven by the Raft log.
//
// Reads take a read lock so the HTTP layer can serve them from any goroutine;
// writes only ever come from the single apply goroutine.
type Store struct {
	mu   sync.RWMutex
	data map[string][]byte

	// sessions implements the exactly-once scheme from section 8 of the Raft
	// paper. A client that retries after a timeout re-proposes the same
	// (client, seq) pair; without this the command would be applied twice and
	// a CAS or a counter increment would produce the wrong answer.
	sessions map[uint64]*session
}

type session struct {
	seq    uint64
	result *kvpb.Result
}

// New returns an empty Store.
func New() *Store {
	return &Store{
		data:     make(map[string][]byte),
		sessions: make(map[uint64]*session),
	}
}

// Apply executes one committed command. The returned Result is what the
// originating client is told.
func (s *Store) Apply(data []byte) (*kvpb.Result, error) {
	cmd := &kvpb.Command{}
	if err := proto.Unmarshal(data, cmd); err != nil {
		return nil, fmt.Errorf("kv: decode command: %w", err)
	}
	if cmd.Key == "" {
		return nil, fmt.Errorf("kv: command has an empty key")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if cmd.ClientId != 0 {
		if sess, ok := s.sessions[cmd.ClientId]; ok && cmd.Seq <= sess.seq {
			if cmd.Seq == sess.seq {
				return proto.Clone(sess.result).(*kvpb.Result), nil
			}
			// A retry of something older than the last command we saw from
			// this client. The client is no longer waiting for it, and
			// re-applying it would undo newer writes.
			return &kvpb.Result{}, nil
		}
	}

	result, err := s.execute(cmd)
	if err != nil {
		return nil, err
	}

	if cmd.ClientId != 0 {
		s.sessions[cmd.ClientId] = &session{seq: cmd.Seq, result: proto.Clone(result).(*kvpb.Result)}
	}
	return result, nil
}

// execute applies cmd. The caller must hold the write lock.
func (s *Store) execute(cmd *kvpb.Command) (*kvpb.Result, error) {
	prev, found := s.data[cmd.Key]
	result := &kvpb.Result{Found: found}
	if found {
		result.Value = append([]byte(nil), prev...)
	}

	switch cmd.Op {
	case kvpb.Op_OP_PUT:
		s.data[cmd.Key] = append([]byte(nil), cmd.Value...)
		result.Ok = true

	case kvpb.Op_OP_DELETE:
		delete(s.data, cmd.Key)
		result.Ok = found

	case kvpb.Op_OP_CAS:
		matches := found && bytes.Equal(prev, cmd.Expected)
		if cmd.ExpectAbsent {
			matches = !found
		}
		if matches {
			s.data[cmd.Key] = append([]byte(nil), cmd.Value...)
			result.Ok = true
		}

	default:
		return nil, fmt.Errorf("kv: unsupported operation %v", cmd.Op)
	}
	return result, nil
}

// Get reads a key directly. Callers that need a linearizable read must first
// wait for the node to reach the index returned by ReadIndex.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), v...), true
}

// Len returns the number of keys held.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Snapshot serializes the whole store. Keys and sessions are emitted in sorted
// order so that two replicas in the same logical state produce byte-identical
// snapshots, which makes snapshots comparable in tests.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	state := &kvpb.State{
		Pairs:    make([]*kvpb.KVPair, 0, len(s.data)),
		Sessions: make([]*kvpb.Session, 0, len(s.sessions)),
	}
	for k, v := range s.data {
		state.Pairs = append(state.Pairs, &kvpb.KVPair{Key: k, Value: append([]byte(nil), v...)})
	}
	sort.Slice(state.Pairs, func(i, j int) bool { return state.Pairs[i].Key < state.Pairs[j].Key })

	for id, sess := range s.sessions {
		state.Sessions = append(state.Sessions, &kvpb.Session{
			ClientId: id,
			Seq:      sess.seq,
			Result:   proto.Clone(sess.result).(*kvpb.Result),
		})
	}
	sort.Slice(state.Sessions, func(i, j int) bool {
		return state.Sessions[i].ClientId < state.Sessions[j].ClientId
	})

	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("kv: encode snapshot: %w", err)
	}
	return data, nil
}

// Restore replaces the store's contents with a snapshot.
func (s *Store) Restore(data []byte) error {
	state := &kvpb.State{}
	if err := proto.Unmarshal(data, state); err != nil {
		return fmt.Errorf("kv: decode snapshot: %w", err)
	}

	values := make(map[string][]byte, len(state.Pairs))
	for _, p := range state.Pairs {
		values[p.Key] = append([]byte(nil), p.Value...)
	}
	sessions := make(map[uint64]*session, len(state.Sessions))
	for _, sess := range state.Sessions {
		result := sess.Result
		if result == nil {
			result = &kvpb.Result{}
		}
		sessions[sess.ClientId] = &session{seq: sess.Seq, result: proto.Clone(result).(*kvpb.Result)}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = values
	s.sessions = sessions
	return nil
}

// EncodePut builds a Put command.
func EncodePut(clientID, seq uint64, key string, value []byte) ([]byte, error) {
	return encode(&kvpb.Command{
		ClientId: clientID, Seq: seq, Op: kvpb.Op_OP_PUT, Key: key, Value: value,
	})
}

// EncodeDelete builds a Delete command.
func EncodeDelete(clientID, seq uint64, key string) ([]byte, error) {
	return encode(&kvpb.Command{
		ClientId: clientID, Seq: seq, Op: kvpb.Op_OP_DELETE, Key: key,
	})
}

// EncodeCAS builds a compare-and-swap command. Pass expectAbsent to require
// that the key does not currently exist.
func EncodeCAS(clientID, seq uint64, key string, expected, value []byte, expectAbsent bool) ([]byte, error) {
	return encode(&kvpb.Command{
		ClientId:     clientID,
		Seq:          seq,
		Op:           kvpb.Op_OP_CAS,
		Key:          key,
		Expected:     expected,
		Value:        value,
		ExpectAbsent: expectAbsent,
	})
}

func encode(cmd *kvpb.Command) ([]byte, error) {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("kv: encode command: %w", err)
	}
	return data, nil
}
