package kv

import (
	"bytes"
	"strconv"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/proto/kvpb"
)

// --- helpers ---------------------------------------------------------------

// encodeCommand marshals a command the way the RPC layer would. Commands and
// results are always handled as pointers: generated protobuf structs carry
// internal state that go vet's copylocks analyser refuses to see copied.
func encodeCommand(t *testing.T, cmd *kvpb.Command) []byte {
	t.Helper()
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(cmd)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return data
}

func applyCommand(t *testing.T, s *Store, cmd *kvpb.Command) *kvpb.Result {
	t.Helper()
	res, err := s.Apply(encodeCommand(t, cmd))
	if err != nil {
		t.Fatalf("Apply(%v): %v", cmd, err)
	}
	return res
}

func applyEncoded(t *testing.T, s *Store, data []byte, err error) *kvpb.Result {
	t.Helper()
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	res, applyErr := s.Apply(data)
	if applyErr != nil {
		t.Fatalf("Apply: %v", applyErr)
	}
	return res
}

// seedKey writes a value outside any client session, so it never interferes
// with the de-duplication state the test under inspection cares about.
func seedKey(t *testing.T, s *Store, key string, value []byte) {
	t.Helper()
	applyCommand(t, s, &kvpb.Command{Op: kvpb.Op_OP_PUT, Key: key, Value: value})
}

func wantResult(t *testing.T, got, want *kvpb.Result) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Errorf("result mismatch:\ngot:  %v\nwant: %v", got, want)
	}
}

func wantValue(t *testing.T, s *Store, key string, want []byte) {
	t.Helper()
	got, ok := s.Get(key)
	if !ok {
		t.Fatalf("Get(%q): key missing, want %q", key, want)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("Get(%q) = %q, want %q", key, got, want)
	}
}

func wantAbsent(t *testing.T, s *Store, key string) {
	t.Helper()
	if got, ok := s.Get(key); ok {
		t.Errorf("Get(%q) = %q, want the key to be absent", key, got)
	}
}

// --- tests -----------------------------------------------------------------

// The exact semantics of each operation are what every replica must agree on,
// including the value reported back to the client, which is always the value
// as it was *before* the command ran.
func TestApplySemantics(t *testing.T) {
	const key = "k"
	prior := []byte("before")

	tests := []struct {
		name string
		// seed, when non-nil, is written before the command runs.
		seed []byte
		cmd  *kvpb.Command
		want *kvpb.Result
		// wantStored is the value expected afterwards; nil means absent.
		wantStored []byte
	}{
		{
			name:       "put over absent key creates it",
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_PUT, Key: key, Value: []byte("v1")},
			want:       &kvpb.Result{Ok: true, Found: false},
			wantStored: []byte("v1"),
		},
		{
			name:       "put over existing key reports the old value",
			seed:       prior,
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_PUT, Key: key, Value: []byte("v1")},
			want:       &kvpb.Result{Ok: true, Found: true, Value: prior},
			wantStored: []byte("v1"),
		},
		{
			// Deleting nothing is not an error, but it is not "ok" either: the
			// client learns that there was nothing to remove.
			name: "delete of an absent key is not ok",
			cmd:  &kvpb.Command{Op: kvpb.Op_OP_DELETE, Key: key},
			want: &kvpb.Result{Ok: false, Found: false},
		},
		{
			name: "delete of an existing key returns it",
			seed: prior,
			cmd:  &kvpb.Command{Op: kvpb.Op_OP_DELETE, Key: key},
			want: &kvpb.Result{Ok: true, Found: true, Value: prior},
		},
		{
			name:       "cas with a matching expectation swaps",
			seed:       prior,
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_CAS, Key: key, Expected: prior, Value: []byte("v1")},
			want:       &kvpb.Result{Ok: true, Found: true, Value: prior},
			wantStored: []byte("v1"),
		},
		{
			name:       "cas with a mismatching expectation leaves the value alone",
			seed:       prior,
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_CAS, Key: key, Expected: []byte("other"), Value: []byte("v1")},
			want:       &kvpb.Result{Ok: false, Found: true, Value: prior},
			wantStored: prior,
		},
		{
			// ExpectAbsent exists because "expected is empty" cannot be told
			// apart from "expected is the empty value".
			name:       "cas expecting absence against an absent key creates it",
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_CAS, Key: key, Value: []byte("v1"), ExpectAbsent: true},
			want:       &kvpb.Result{Ok: true, Found: false},
			wantStored: []byte("v1"),
		},
		{
			name:       "cas expecting absence against a present key fails",
			seed:       prior,
			cmd:        &kvpb.Command{Op: kvpb.Op_OP_CAS, Key: key, Value: []byte("v1"), ExpectAbsent: true},
			want:       &kvpb.Result{Ok: false, Found: true, Value: prior},
			wantStored: prior,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			if tc.seed != nil {
				seedKey(t, s, key, tc.seed)
			}

			wantResult(t, applyCommand(t, s, tc.cmd), tc.want)

			if tc.wantStored == nil {
				wantAbsent(t, s, key)
				return
			}
			wantValue(t, s, key, tc.wantStored)
		})
	}
}

// Section 8 of the Raft paper: a client that times out re-proposes the same
// command, so the log legitimately contains it twice. Applying it twice would
// silently corrupt any non-idempotent operation.
func TestSessionDeduplication(t *testing.T) {
	t.Run("repeated cas applies once and repeats the answer", func(t *testing.T) {
		s := New()
		cmd := &kvpb.Command{
			ClientId: 7, Seq: 1,
			Op: kvpb.Op_OP_CAS, Key: "k", Value: []byte("v"), ExpectAbsent: true,
		}

		first := applyCommand(t, s, cmd)
		second := applyCommand(t, s, cmd)

		// A genuine second execution would see the key present and fail the
		// expect-absent CAS, so identical Ok=true results prove de-duplication.
		want := &kvpb.Result{Ok: true, Found: false}
		wantResult(t, first, want)
		wantResult(t, second, want)
		wantValue(t, s, "k", []byte("v"))
	})

	t.Run("repeated delete applies once and repeats the answer", func(t *testing.T) {
		s := New()
		seedKey(t, s, "k", []byte("v"))
		cmd := &kvpb.Command{ClientId: 7, Seq: 1, Op: kvpb.Op_OP_DELETE, Key: "k"}

		first := applyCommand(t, s, cmd)
		second := applyCommand(t, s, cmd)

		// A second execution would report Ok=false, Found=false.
		want := &kvpb.Result{Ok: true, Found: true, Value: []byte("v")}
		wantResult(t, first, want)
		wantResult(t, second, want)
	})

	t.Run("older sequence number is a no-op", func(t *testing.T) {
		s := New()
		applyCommand(t, s, &kvpb.Command{
			ClientId: 7, Seq: 2, Op: kvpb.Op_OP_PUT, Key: "k", Value: []byte("newest"),
		})

		// A stale retry must not undo the newer write; nobody is waiting on it.
		stale := applyCommand(t, s, &kvpb.Command{
			ClientId: 7, Seq: 1, Op: kvpb.Op_OP_DELETE, Key: "k",
		})

		wantResult(t, stale, &kvpb.Result{})
		wantValue(t, s, "k", []byte("newest"))
	})

	t.Run("client id zero disables de-duplication", func(t *testing.T) {
		s := New()
		seedKey(t, s, "k", []byte("v"))
		cmd := &kvpb.Command{ClientId: 0, Seq: 1, Op: kvpb.Op_OP_DELETE, Key: "k"}

		first := applyCommand(t, s, cmd)
		second := applyCommand(t, s, cmd)

		// Sessionless commands are for callers that do not need exactly-once
		// semantics, so the second delete really does run again.
		wantResult(t, first, &kvpb.Result{Ok: true, Found: true, Value: []byte("v")})
		wantResult(t, second, &kvpb.Result{Ok: false, Found: false})
	})
}

// A restoring replica must come back with the same data *and* the same session
// table, otherwise a client retry that arrives after the restore would be
// applied a second time.
func TestSnapshotRestoreRoundTrip(t *testing.T) {
	source := New()
	applyCommand(t, source, &kvpb.Command{
		ClientId: 1, Seq: 1, Op: kvpb.Op_OP_PUT, Key: "alpha", Value: []byte("a"),
	})
	dedupCmd := &kvpb.Command{
		ClientId: 2, Seq: 5, Op: kvpb.Op_OP_CAS, Key: "beta", Value: []byte("b"), ExpectAbsent: true,
	}
	original := applyCommand(t, source, dedupCmd)

	data, err := source.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	restored := New()
	// Pre-existing junk must be replaced, not merged.
	seedKey(t, restored, "stale", []byte("junk"))
	if err := restored.Restore(data); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if got := restored.Len(); got != 2 {
		t.Errorf("Len after restore = %d, want 2", got)
	}
	wantValue(t, restored, "alpha", []byte("a"))
	wantValue(t, restored, "beta", []byte("b"))
	wantAbsent(t, restored, "stale")

	// The session table survived: replaying client 2's command returns the
	// stored answer instead of re-running a CAS that would now fail.
	replayed := applyCommand(t, restored, dedupCmd)
	wantResult(t, replayed, original)
	wantResult(t, replayed, &kvpb.Result{Ok: true, Found: false})
}

// Two replicas that applied the same commands must produce byte-identical
// snapshots regardless of the order the underlying maps happen to iterate in.
// Without this, snapshots could not be compared or deduplicated across nodes.
func TestSnapshotIsDeterministic(t *testing.T) {
	// Each client touches its own key, so the recorded session results do not
	// depend on the order the commands ran in.
	commands := []*kvpb.Command{
		{ClientId: 1, Seq: 1, Op: kvpb.Op_OP_PUT, Key: "alpha", Value: []byte("1")},
		{ClientId: 2, Seq: 4, Op: kvpb.Op_OP_PUT, Key: "beta", Value: []byte("2")},
		{ClientId: 3, Seq: 9, Op: kvpb.Op_OP_PUT, Key: "gamma", Value: []byte("3")},
	}

	forward := New()
	for _, cmd := range commands {
		applyCommand(t, forward, cmd)
	}

	reverse := New()
	for i := len(commands) - 1; i >= 0; i-- {
		applyCommand(t, reverse, commands[i])
	}

	forwardSnap, err := forward.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot (forward): %v", err)
	}
	reverseSnap, err := reverse.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot (reverse): %v", err)
	}

	if !bytes.Equal(forwardSnap, reverseSnap) {
		t.Fatalf("snapshots differ for the same logical state:\nforward: %x\nreverse: %x",
			forwardSnap, reverseSnap)
	}
}

// Malformed commands must be rejected rather than half-applied: a state
// machine that diverges on bad input diverges on every replica differently.
func TestApplyRejectsInvalidCommands(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{
			// An empty key would be indistinguishable from "no key at all".
			name: "empty key",
			data: nil,
		},
		{
			// A truncated varint: field 1 announced with no value following.
			name: "undecodable payload",
			data: []byte{0x08},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			if _, err := s.Apply(tc.data); err == nil {
				t.Fatal("Apply returned nil error, want a rejection")
			}
			if got := s.Len(); got != 0 {
				t.Errorf("Len = %d, want 0 after a rejected command", got)
			}
		})
	}

	opTests := []struct {
		name string
		op   kvpb.Op
	}{
		{name: "unspecified op", op: kvpb.Op_OP_UNSPECIFIED},
		{name: "unknown op", op: kvpb.Op(99)},
	}

	for _, tc := range opTests {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			data := encodeCommand(t, &kvpb.Command{Op: tc.op, Key: "k", Value: []byte("v")})
			if _, err := s.Apply(data); err == nil {
				t.Fatalf("Apply with op %v returned nil error, want a rejection", tc.op)
			}
			if got := s.Len(); got != 0 {
				t.Errorf("Len = %d, want 0 after a rejected command", got)
			}
		})
	}
}

// Reads hand out copies. If callers received the store's own slice they could
// mutate committed state without going through the log, which would make
// replicas diverge.
func TestReadsReturnCopies(t *testing.T) {
	t.Run("get", func(t *testing.T) {
		s := New()
		seedKey(t, s, "k", []byte("value"))

		got, ok := s.Get("k")
		if !ok {
			t.Fatal("Get: key missing")
		}
		got[0] = 'X'

		wantValue(t, s, "k", []byte("value"))
	})

	t.Run("result value", func(t *testing.T) {
		s := New()
		seedKey(t, s, "k", []byte("value"))

		// A failing CAS leaves the value in place while still reporting it.
		res := applyCommand(t, s, &kvpb.Command{
			Op: kvpb.Op_OP_CAS, Key: "k", Expected: []byte("wrong"), Value: []byte("new"),
		})
		if !bytes.Equal(res.Value, []byte("value")) {
			t.Fatalf("result value = %q, want %q", res.Value, "value")
		}
		res.Value[0] = 'X'

		wantValue(t, s, "k", []byte("value"))
	})
}

// The Encode* helpers are what the API layer uses, so their output must survive
// a round trip through Apply with the semantics the caller intended.
func TestEncodeHelpersRoundTrip(t *testing.T) {
	s := New()

	put, err := EncodePut(11, 1, "k", []byte("v1"))
	wantResult(t, applyEncoded(t, s, put, err), &kvpb.Result{Ok: true, Found: false})
	wantValue(t, s, "k", []byte("v1"))

	cas, err := EncodeCAS(11, 2, "k", []byte("v1"), []byte("v2"), false)
	wantResult(t, applyEncoded(t, s, cas, err), &kvpb.Result{Ok: true, Found: true, Value: []byte("v1")})
	wantValue(t, s, "k", []byte("v2"))

	badCAS, err := EncodeCAS(11, 3, "k", []byte("v1"), []byte("v3"), false)
	wantResult(t, applyEncoded(t, s, badCAS, err), &kvpb.Result{Ok: false, Found: true, Value: []byte("v2")})
	wantValue(t, s, "k", []byte("v2"))

	del, err := EncodeDelete(11, 4, "k")
	wantResult(t, applyEncoded(t, s, del, err), &kvpb.Result{Ok: true, Found: true, Value: []byte("v2")})
	wantAbsent(t, s, "k")

	absentCAS, err := EncodeCAS(11, 5, "k", nil, []byte("v4"), true)
	wantResult(t, applyEncoded(t, s, absentCAS, err), &kvpb.Result{Ok: true, Found: false})
	wantValue(t, s, "k", []byte("v4"))
}

// Apply runs on the single apply goroutine while HTTP handlers read from many
// others. Run under -race, this asserts the RWMutex discipline actually holds.
func TestConcurrentReadsDuringApply(t *testing.T) {
	const (
		readers = 8
		writes  = 300
	)

	s := New()
	seedKey(t, s, "counter", []byte("0"))

	stop := make(chan struct{})
	errs := make(chan error, readers)
	var wg sync.WaitGroup

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s.Get("counter")
				s.Len()
				if _, err := s.Snapshot(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}

	for i := 1; i <= writes; i++ {
		data, err := EncodePut(0, 0, "counter", []byte(strconv.Itoa(i)))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		if _, err := s.Apply(data); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}

	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("reader goroutine: %v", err)
	}

	if got := s.Len(); got != 1 {
		t.Errorf("Len = %d, want 1", got)
	}
	wantValue(t, s, "counter", []byte(strconv.Itoa(writes)))
}
