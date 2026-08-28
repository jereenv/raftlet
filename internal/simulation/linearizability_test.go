package simulation

import (
	"fmt"
	"strings"
	"testing"
)

// linVal returns a pointer to s. The tests describe the state a key held just
// before an operation as a *string, where nil means "the key was absent"; that
// is exactly the distinction the checker's model draws.
func linVal(s string) *string { return &s }

// linObserved converts a prior state into the Found/Read fields a client would
// have observed.
func linObserved(prior *string) (bool, []byte) {
	if prior == nil {
		return false, nil
	}
	return true, []byte(*prior)
}

func linPut(key, value string, prior *string, call, ret int64) Operation {
	found, read := linObserved(prior)
	return Operation{
		Key: key, Kind: OpPut, Value: []byte(value),
		Ok: true, Found: found, Read: read,
		Call: call, Return: ret,
	}
}

func linGet(key string, prior *string, call, ret int64) Operation {
	found, read := linObserved(prior)
	return Operation{
		Key: key, Kind: OpGet,
		Ok: true, Found: found, Read: read,
		Call: call, Return: ret,
	}
}

func linDelete(key string, prior *string, call, ret int64) Operation {
	found, read := linObserved(prior)
	return Operation{
		Key: key, Kind: OpDelete,
		Ok: found, Found: found, Read: read,
		Call: call, Return: ret,
	}
}

// linCAS builds a compare-and-swap. expected == nil means the client expected
// the key to be absent.
func linCAS(key string, expected *string, value string, ok bool, prior *string, call, ret int64) Operation {
	found, read := linObserved(prior)
	op := Operation{
		Key: key, Kind: OpCAS, Value: []byte(value),
		Ok: ok, Found: found, Read: read,
		Call: call, Return: ret,
	}
	if expected == nil {
		op.ExpectAbsent = true
	} else {
		op.Expected = []byte(*expected)
	}
	return op
}

func TestLinearizabilityChecker(t *testing.T) {
	// linBadDelete claims success on a key that the history proves was absent.
	linBadDelete := linDelete("x", nil, 2, 3)
	linBadDelete.Ok = true

	tests := []struct {
		name string
		// linearizable states the expected verdict.
		linearizable bool
		// wantKey, when set, must appear in the error text.
		wantKey string
		history []Operation
	}{
		{
			name:         "empty history",
			linearizable: true,
			history:      nil,
		},
		{
			name:         "sequential put then get",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linGet("x", linVal("a"), 2, 3),
			},
		},
		{
			// The read is called after the second write returned, so real time
			// forces it last; seeing "a" is impossible.
			name:         "stale read after a completed write",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linPut("x", "b", linVal("a"), 2, 3),
				linGet("x", linVal("a"), 4, 5),
			},
		},
		{
			name:         "get concurrent with put sees the old value",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linPut("x", "b", linVal("a"), 2, 9),
				linGet("x", linVal("a"), 3, 4),
			},
		},
		{
			name:         "get concurrent with put sees the new value",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linPut("x", "b", linVal("a"), 2, 9),
				linGet("x", linVal("b"), 3, 4),
			},
		},
		{
			name:         "two concurrent writers, reader sees the second",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 10),
				linPut("x", "b", linVal("a"), 1, 11),
				linGet("x", linVal("b"), 12, 13),
			},
		},
		{
			// Same two overlapping writes, linearized in the opposite order.
			name:         "two concurrent writers, reader sees the first-called",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", linVal("b"), 0, 10),
				linPut("x", "b", nil, 1, 11),
				linGet("x", linVal("a"), 12, 13),
			},
		},
		{
			name:         "reader sees a value nobody wrote",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linPut("x", "a", nil, 0, 10),
				linPut("x", "b", linVal("a"), 1, 11),
				linGet("x", linVal("c"), 12, 13),
			},
		},
		{
			name:         "successful cas swaps the value",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linCAS("x", linVal("a"), "b", true, linVal("a"), 2, 3),
				linGet("x", linVal("b"), 4, 5),
			},
		},
		{
			// The CAS reports Ok while also reporting it read "a", which cannot
			// match the expected "z".
			name:         "cas reports success on an impossible expectation",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linCAS("x", linVal("z"), "b", true, linVal("a"), 2, 3),
			},
		},
		{
			name:         "failed cas leaves the value untouched",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linCAS("x", linVal("z"), "b", false, linVal("a"), 2, 3),
				linGet("x", linVal("a"), 4, 5),
			},
		},
		{
			name:         "cas expecting absence succeeds on an empty key",
			linearizable: true,
			history: []Operation{
				linCAS("x", nil, "a", true, nil, 0, 1),
				linGet("x", linVal("a"), 2, 3),
			},
		},
		{
			name:         "cas expecting absence cannot succeed on a present key",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linCAS("x", nil, "b", true, linVal("a"), 2, 3),
			},
		},
		{
			name:         "delete of an absent key reports not ok",
			linearizable: true,
			history: []Operation{
				linDelete("x", nil, 0, 1),
			},
		},
		{
			name:         "delete removes an existing value",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linDelete("x", linVal("a"), 2, 3),
				linGet("x", nil, 4, 5),
			},
		},
		{
			name:         "delete claims success on an absent key",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linGet("x", nil, 0, 1),
				linBadDelete,
			},
		},
		{
			// The client timed out on the write of "b" but the cluster did
			// commit it, which the later read proves.
			name:         "unknown write whose effect becomes visible",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				{Key: "x", Kind: OpPut, Value: []byte("b"), Unknown: true, Call: 2},
				linGet("x", linVal("b"), 10, 11),
			},
		},
		{
			// The control for the previous case: without the unknown write
			// there is nothing that could have produced "b".
			name:         "same history without the unknown write",
			linearizable: false,
			wantKey:      "x",
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linGet("x", linVal("b"), 10, 11),
			},
		},
		{
			// An unknown write may also be ordered after everything else, i.e.
			// behave as if it never happened.
			name:         "unknown write with no visible effect",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				{Key: "x", Kind: OpPut, Value: []byte("b"), Unknown: true, Call: 2},
				linGet("x", linVal("a"), 10, 11),
			},
		},
		{
			name:         "operations on different keys do not interfere",
			linearizable: true,
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linPut("y", "b", nil, 2, 3),
				linGet("x", linVal("a"), 4, 5),
				linGet("y", linVal("b"), 6, 7),
			},
		},
		{
			// Only key "y" is inconsistent; the checker must still notice and
			// must blame the right key.
			name:         "violation on one key of a multi-key history",
			linearizable: false,
			wantKey:      "y",
			history: []Operation{
				linPut("x", "a", nil, 0, 1),
				linPut("y", "b", nil, 2, 3),
				linGet("x", linVal("a"), 4, 5),
				linGet("y", linVal("a"), 6, 7),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckLinearizable(tc.history)
			if tc.linearizable {
				if err != nil {
					t.Fatalf("expected a linearizable history, got error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected a linearizability violation, got nil")
			}
			if strings.Contains(err.Error(), "INCONCLUSIVE") {
				t.Fatalf("expected a definitive violation, got an inconclusive result: %v", err)
			}
			if tc.wantKey != "" && !strings.Contains(err.Error(), fmt.Sprintf("%q", tc.wantKey)) {
				t.Fatalf("error should name key %q, got: %v", tc.wantKey, err)
			}
		})
	}
}

func TestLinOpKindString(t *testing.T) {
	tests := []struct {
		kind OpKind
		want string
	}{
		{OpPut, "put"},
		{OpGet, "get"},
		{OpDelete, "delete"},
		{OpCAS, "cas"},
		{OpKind(42), "OpKind(42)"},
	}
	for _, tc := range tests {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("OpKind(%d).String() = %q, want %q", int(tc.kind), got, tc.want)
		}
	}
}

// TestLinearizableGeneratedHistory feeds the checker a larger history built by
// running the model forward, so it is linearizable by construction. Consecutive
// operations overlap in time, which forces the search to do real work rather
// than accepting a single obvious ordering.
func TestLinearizableGeneratedHistory(t *testing.T) {
	history := linGenerateHistory(240)
	if err := CheckLinearizable(history); err != nil {
		t.Fatalf("history generated from the model should be linearizable: %v", err)
	}

	// Corrupting a single observed read must turn the verdict around; otherwise
	// the test above would pass even for a checker that accepts everything.
	for i := range history {
		if history[i].Kind == OpGet && history[i].Found {
			corrupted := make([]Operation, len(history))
			copy(corrupted, history)
			corrupted[i].Read = []byte("corrupted")
			if err := CheckLinearizable(corrupted); err == nil {
				t.Fatalf("corrupting the read of operation %d should break linearizability", i)
			}
			return
		}
	}
	t.Fatal("generated history contained no successful get to corrupt")
}

// linGenerateHistory builds n operations across a handful of keys. The outputs
// are computed here from an independent copy of the sequential model rather
// than by calling into the checker, so the test cannot pass merely because the
// checker agrees with itself.
func linGenerateHistory(n int) []Operation {
	keys := []string{"alpha", "beta", "gamma", "delta"}

	// A fixed-seed linear congruential generator (glibc's constants). A fixed
	// seed rather than a time-based one means a failure is always reproducible.
	seed := uint32(1)
	next := func(mod int) int {
		seed = seed*1103515245 + 12345
		return int((seed >> 16) % uint32(mod))
	}

	present := make(map[string]string, len(keys))
	history := make([]Operation, 0, n)

	for i := 0; i < n; i++ {
		key := keys[next(len(keys))]

		// Overlapping windows: operation i spans [2i, 2i+3] and so overlaps its
		// immediate neighbour, yet index order still respects real time and is
		// therefore a valid linearization.
		call, ret := int64(2*i), int64(2*i+3)

		var prior *string
		if v, ok := present[key]; ok {
			prior = linVal(v)
		}
		client := i % 5

		var op Operation
		switch next(4) {
		case 0:
			value := fmt.Sprintf("v%d", i)
			op = linPut(key, value, prior, call, ret)
			present[key] = value
		case 1:
			op = linGet(key, prior, call, ret)
		case 2:
			op = linDelete(key, prior, call, ret)
			delete(present, key)
		default:
			value := fmt.Sprintf("c%d", i)
			if next(2) == 0 {
				// Expect exactly what the key holds, so the swap must succeed.
				op = linCAS(key, prior, value, true, prior, call, ret)
				present[key] = value
			} else {
				// Expect a value no generated operation ever writes, so the
				// swap must fail and leave the state alone.
				op = linCAS(key, linVal("no-such-value"), value, false, prior, call, ret)
			}
		}
		op.ClientID = client
		history = append(history, op)
	}
	return history
}
