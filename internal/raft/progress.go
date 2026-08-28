package raft

import "fmt"

// ProgressState is the leader's replication mode for one follower.
type ProgressState uint8

const (
	// ProgressStateProbe means the leader has not yet found the follower's
	// last matching index. It sends one AppendEntries at a time and waits for
	// the reply before trying again.
	ProgressStateProbe ProgressState = iota
	// ProgressStateReplicate means the match index is known and the leader can
	// stream entries, optimistically advancing Next without waiting.
	ProgressStateReplicate
	// ProgressStateSnapshot means the follower is so far behind that the
	// entries it needs have been compacted, so a snapshot is in flight.
	ProgressStateSnapshot
)

func (s ProgressState) String() string {
	switch s {
	case ProgressStateProbe:
		return "probe"
	case ProgressStateReplicate:
		return "replicate"
	case ProgressStateSnapshot:
		return "snapshot"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(s))
	}
}

// Progress is the leader's view of how far replication to one peer has got.
// Only leaders maintain these; a node clears them when it steps down.
type Progress struct {
	// Match is the highest index known to be replicated on this peer.
	Match uint64
	// Next is the index of the next entry to send.
	Next uint64

	State ProgressState

	// PendingSnapshot is the index of the snapshot currently being sent.
	PendingSnapshot uint64

	// RecentActive records whether the peer has responded since the last
	// quorum check. CheckQuorum uses it to make a leader that has lost contact
	// with a majority step down instead of serving stale reads.
	RecentActive bool

	// ProbeSent throttles Probe state to one in-flight AppendEntries.
	ProbeSent bool

	// SnapshotWait counts leader ticks spent in Snapshot state. The transport
	// is best effort, so a snapshot can be dropped in flight and no reply will
	// ever arrive; without a timer the follower would stay paused forever.
	SnapshotWait int
}

func (pr *Progress) becomeProbe() {
	// On a failed snapshot, restart probing just above what the snapshot
	// covered rather than from Match, which the snapshot may have advanced.
	if pr.State == ProgressStateSnapshot {
		pendingSnapshot := pr.PendingSnapshot
		pr.resetState(ProgressStateProbe)
		pr.Next = max(pr.Match+1, pendingSnapshot+1)
		return
	}
	pr.resetState(ProgressStateProbe)
	pr.Next = pr.Match + 1
}

func (pr *Progress) becomeReplicate() {
	pr.resetState(ProgressStateReplicate)
	pr.Next = pr.Match + 1
}

func (pr *Progress) becomeSnapshot(snapshotIndex uint64) {
	pr.resetState(ProgressStateSnapshot)
	pr.PendingSnapshot = snapshotIndex
}

func (pr *Progress) resetState(state ProgressState) {
	pr.ProbeSent = false
	pr.PendingSnapshot = 0
	pr.SnapshotWait = 0
	pr.State = state
}

// maybeUpdate advances Match and Next after a successful AppendEntries.
// It returns false for a stale or reordered response.
func (pr *Progress) maybeUpdate(n uint64) bool {
	if pr.Match >= n {
		return false
	}
	pr.Match = n
	pr.Next = max(pr.Next, n+1)
	pr.ProbeSent = false
	return true
}

// optimisticUpdate moves Next forward in Replicate state without waiting for
// the follower to confirm, so the leader can keep the pipeline full.
func (pr *Progress) optimisticUpdate(n uint64) { pr.Next = n + 1 }

// maybeDecrTo backs Next up after a rejected AppendEntries. rejected is the
// index the follower refused and matchHint is the next index it suggested.
// It returns false when the rejection is stale and should be ignored.
func (pr *Progress) maybeDecrTo(rejected, matchHint uint64) bool {
	if pr.State == ProgressStateReplicate {
		// In Replicate state Match is authoritative, so any rejection at or
		// below it is a duplicate of one already handled.
		if rejected <= pr.Match {
			return false
		}
		pr.Next = pr.Match + 1
		return true
	}

	// In Probe state there is exactly one message in flight, so a rejection
	// for anything other than the index we probed is stale.
	if pr.Next-1 != rejected {
		return false
	}

	pr.Next = max(min(rejected, matchHint+1), 1)
	pr.ProbeSent = false
	return true
}

// isPaused reports whether the leader should hold off sending to this peer.
func (pr *Progress) isPaused() bool {
	switch pr.State {
	case ProgressStateProbe:
		return pr.ProbeSent
	case ProgressStateReplicate:
		return false
	case ProgressStateSnapshot:
		return true
	default:
		panic(fmt.Sprintf("raft: unexpected progress state %v", pr.State))
	}
}

func (pr *Progress) String() string {
	return fmt.Sprintf("state=%s match=%d next=%d", pr.State, pr.Match, pr.Next)
}
