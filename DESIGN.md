# Design

This document explains how raftlet is put together and, more importantly, why.
It assumes familiarity with the [Raft paper][raft-paper]; it does not re-explain
the algorithm, it explains the engineering decisions around it.

- [The deterministic core](#the-deterministic-core)
- [The Ready contract](#the-ready-contract)
- [Package layout](#package-layout)
- [Leader election](#leader-election)
- [Log replication](#log-replication)
- [Persistence](#persistence)
- [Snapshots and log compaction](#snapshots-and-log-compaction)
- [Linearizable reads with ReadIndex](#linearizable-reads-with-readindex)
- [Exactly-once client sessions](#exactly-once-client-sessions)
- [Simulation testing](#simulation-testing)
- [Safety invariants and how each is enforced](#safety-invariants-and-how-each-is-enforced)
- [Linearizability checking](#linearizability-checking)
- [Known limitations and simplifications](#known-limitations-and-simplifications)

## The deterministic core

`internal/raft` is a pure state machine. It has no goroutines, opens no files,
sends nothing over a network, and never calls `time.Now`. The only inputs are:

| Input | Meaning |
| --- | --- |
| `Tick()` | one unit of logical time has passed |
| `Step(*raftpb.Message)` | a message arrived from a peer |
| `Propose`, `Campaign`, `ReadIndex` | a local request |

and the only output is `Ready()`, a description of the work someone else must
do on the node's behalf. Even the election-timeout jitter comes from an injected
`Rand` interface rather than a package-level generator.

This is the design used by [etcd's raft library][etcd-raft], and the reason to
copy it is testability. Consensus bugs are the hardest kind to find, because
they only appear under a particular interleaving of timeouts, message reorderings
and crashes — exactly the things that are unreproducible in a normal
concurrent program. If the algorithm has no non-determinism of its own, an entire
cluster can be run inside one goroutine, with logical time, against a simulated
network, and every scheduling decision in the run becomes a function of a single
seed. A failure then reproduces exactly, forever, from that seed. That property
is what makes [the chaos suite](#simulation-testing) worth anything.

The cost is that the core cannot do anything by itself. A driver
(`internal/node`) has to own the real world and feed it in. That indirection is
the price of the property, and it is worth it.

## The Ready contract

`Ready` is a batch of work the driver must perform, in a specific order:

1. Persist `HardState`, `Snapshot` and `Entries` durably (fsync).
2. Apply `Snapshot` to the state machine, if present.
3. Send `Messages` to their destinations.
4. Apply `CommittedEntries` to the state machine.
5. Deliver `ReadStates` to waiting readers.
6. Call `Advance(rd)`.

**Steps 1 and 3 must not be swapped, and this is not a performance detail — it
is where Raft's safety argument lives.** When a follower answers a
RequestVote, the candidate is entitled to count that vote towards a majority and
become leader. If the follower crashes before its vote reached disk and comes
back having forgotten it, it can vote again in the same term, and two leaders
can be elected for one term. The same argument applies to AppendEntries: a
leader may commit an entry as soon as a majority has acknowledged it, so an
acknowledgement that was not durable can turn into a lost committed write.
Persisting before sending is what makes "I told you I did it" mean "I did it".

`Advance` is what tells the core that the batch is done, so it can move entries
out of its in-memory `unstable` buffer and advance the applied index. Calling
`Ready` twice without an intervening `Advance` panics: the driver would be about
to lose a batch, and failing loudly beats corrupting the log.

## Package layout

```
proto/raftpb        Raft wire types and the peer gRPC service
proto/kvpb          key-value commands, results and snapshot state
internal/raft       the pure state machine: election, replication, ReadIndex
internal/wal        the on-disk write-ahead log and snapshot store
internal/kv         the replicated key-value state machine
internal/node       the driver: persist, send, apply, advance
internal/transport  gRPC peer transport (client and server)
internal/httpapi    the client-facing HTTP API with leader redirect
internal/simulation the deterministic simulator, invariants and chaos suite
cmd/raftlet         the binary that wires it all together
```

The dependency direction is strictly one way: `raft` depends on nothing but the
generated protobuf types; `node` depends on `raft` and `wal`; `simulation` and
`cmd` depend on everything. The interfaces a component needs are declared where
they are *consumed*, not where they are implemented — `node.Transport` and
`node.StateMachine` live in `node`, so `transport` and `kv` know nothing about
the driver and cannot create an import cycle.

## Leader election

Standard Raft, with two extensions from the [Raft thesis][raft-thesis]:

**Randomized timeouts.** Each node picks its election timeout uniformly from
`[ElectionTick, 2*ElectionTick)` every time it resets. Without the jitter, nodes
whose timers expire together split the vote repeatedly and the cluster can go a
long time without a leader.

**PreVote** (`-pre-vote`, on by default). A node that has been partitioned away
keeps timing out and incrementing its term. When it rejoins, its inflated term
forces the healthy leader to step down, and the cluster loses a leader for no
reason. With PreVote, a node first asks "*would* you vote for me at term+1?"
without adopting that term. Peers that still have a leader say no, so the
returning node learns it is behind and rejoins as a follower instead of
disrupting anybody. The term is only incremented once a majority has said yes.

**CheckQuorum** (`-check-quorum`, on by default). A leader that stops hearing
from a majority steps down. Without it, a partitioned leader carries on
believing it leads, which matters for reads specifically: it would happily serve
stale data from its local state while a new leader on the other side of the
partition is accepting writes. CheckQuorum also powers the leader lease that
lets a node ignore a RequestVote from a candidate while it has heard from its
leader recently.

The election restriction (§5.4.1) is enforced in `raftLog.isUpToDate`: a vote is
only granted to a candidate whose last log entry has a higher term, or the same
term and at least as high an index. This is what guarantees that whoever wins
holds every committed entry.

## Log replication

The leader keeps a `Progress` per follower with `Match` (highest index known
replicated) and `Next` (index to send next), and a mode:

- **Probe** — the match point is unknown. One AppendEntries in flight at a time;
  anything more would be wasted while the leader is still searching.
- **Replicate** — the match point is known, so the leader streams entries and
  advances `Next` optimistically without waiting.
- **Snapshot** — the follower needs entries that have been compacted away, so a
  snapshot is in flight and normal appends are paused.

**Conflict backtracking.** When a follower rejects an AppendEntries, decrementing
`Next` by one per round trip costs one RTT per entry, which is unusable for a
follower that is thousands of entries behind. Instead the follower reports the
term of its conflicting entry and the first index it holds at or below that term
(`findConflictByTerm`), and the leader skips a whole term of entries per round
trip.

**The commitment rule.** `maybeCommit` takes the match indexes of all peers,
sorts them descending and picks the element at position `quorum-1`, which is the
highest index a majority has reached. Crucially it then refuses to commit unless
that entry belongs to the *current* term. This is the scenario in figure 8 of the
Raft paper: an entry from an earlier term can be present on a majority and still
be overwritten later, so counting replicas is not sufficient evidence that it is
committed. A new leader therefore appends an empty no-op entry
(`ENTRY_TYPE_NOOP`) on election; once that commits, everything before it is
committed too, by the Log Matching property.

## Persistence

`internal/wal` owns a directory containing numbered segment files
(`0000000000000001.wal`) and snapshot files (`<index>-<term>.snap`).

**Record framing.** Each record is:

```
| CRC32-C (4 bytes) | payload length (4) | record type (1) | protobuf payload |
```

The checksum covers the type byte and the payload, so a record whose header
survived a partial write but whose body did not is still caught. The length is
bounded (64 MiB) so that a corrupt header cannot make replay allocate an
arbitrary amount of memory. Castagnoli is used because it has hardware support
on both amd64 and arm64.

**Torn writes.** A crash in the middle of a write leaves a partial record at the
end of the last segment. Replay stops at the first record that is short or fails
its checksum, truncates the file to that offset, and continues. This is safe
precisely because the driver never acts on data it has not fsynced: anything lost
to a torn write is something no peer was ever told about.

**Conflicting rewrites.** Raft overwrites a conflicting log suffix, so the same
index legitimately appears more than once in the file. Replay applies the rule
that a later occurrence of an index truncates everything from that index
onwards, which reconstructs the log exactly as it was.

**HardState lives in every segment.** The term, vote and commit index are the
one thing a node must never forget, and compaction deletes whole segment files.
An earlier version of this code wrote HardState only when it changed, which meant
compaction could delete the only copy — a node would come back at term 0 having
forgotten a vote it had already given. Every new segment is therefore seeded with
the current HardState as its first record. The chaos suite found this, as a
monotonicity violation, on the third seed it ran.

**Snapshot files** are written to a temporary name, fsynced and renamed, so a
crash can never leave a half-written file that looks valid. The newest three are
retained. Because the newest one can itself be corrupt, `Open` walks them newest
first and picks the newest whose index joins up with the entries that survive on
disk; if none does, it refuses to start rather than silently coming up having
lost committed entries. For that fallback to be more than theatre, segments are
released only once the *oldest retained* snapshot covers them — releasing based
on the newest would delete exactly the entries an older snapshot needs.

## Snapshots and log compaction

Once `SnapshotThreshold` entries have been applied beyond the last snapshot, the
driver serializes the state machine, records the snapshot, and compacts the log.
It deliberately retains `SnapshotCatchUpEntries` entries after the snapshot
point, so a follower that is only slightly behind can be caught up with a few
AppendEntries instead of a full state transfer.

When a follower does need entries the leader no longer has, the leader sends
`MESSAGE_TYPE_SNAPSHOT` and moves that follower's `Progress` into Snapshot mode.
The follower restores it, jumps its commit index to the snapshot index, and
replies with an AppendEntries response at that index, which returns the leader to
normal replication.

A peer in Snapshot mode is paused, so nothing else is sent to it until that
reply arrives — and the transport is best effort, so the reply may never come.
etcd solves this by having the application report snapshot delivery back to the
core; raftlet instead times the attempt out inside the core
(`retryStalledSnapshots`), abandoning a snapshot that has gone unacknowledged for
an election timeout and returning the follower to probing. Without it a single
dropped snapshot strands that follower permanently: the rest of the cluster keeps
making progress while it sits frozen at an old index. This is a liveness bug with
no safety symptom, so no invariant catches it; the chaos suite found it as a
failure to converge, on seed 165 of a 400-seed run.

The key-value snapshot format writes keys and sessions in sorted order and uses
deterministic protobuf marshalling, so two replicas holding the same logical
state produce byte-identical snapshots. That is not required for correctness, but
it turns "did these replicas converge?" into a byte comparison in the tests.

## Linearizable reads with ReadIndex

**Why not just read the leader's local state?** Because a leader does not know
it is still the leader. Consider a leader that is partitioned away from the rest
of the cluster. It has not heard anything to the contrary, its state machine is
fully applied, and it will happily answer reads. Meanwhile the majority on the
other side has elected a new leader and is committing writes. The old leader now
returns values that are arbitrarily stale while claiming to be authoritative —
the read is not linearizable, and no amount of local state inspection can detect
it, because the whole problem is that no information is arriving.

Nor is it enough to check "am I the leader?" first: leadership can be lost
between the check and the read. The only way for a leader to know it was still
leader at a point in time is to hear from a majority *at that point in time*.

ReadIndex does exactly that:

1. The leader records its current commit index as the read index.
2. It refuses to answer until it has committed an entry from its own term — the
   no-op appended on election. Before that it cannot know which inherited
   entries are committed, so it has no safe index to name.
3. It broadcasts a heartbeat round carrying the request's identifier and waits
   for a majority to acknowledge it. A majority acknowledging means no other
   leader could have been elected before this point, so nothing committed after
   the read index can precede the read.
4. The caller waits until the local applied index reaches the read index, then
   reads the state machine directly.

Because a later request's heartbeat round also proves that every earlier
request's leader was still current, confirming one request releases every
request queued ahead of it — so a burst of concurrent reads costs one heartbeat
round, not one per read.

Followers get linearizable reads too: `ReadIndex` on a follower forwards the
request to the leader, which answers with the index, and the follower then waits
for its own applied index to reach it. This is why `GET /kv/{key}` is served by
any node while writes are redirected.

raftlet implements only the quorum-confirmed variant. The lease-based
optimisation, where a leader skips the heartbeat round while its lease is valid,
trades a clock assumption for a round trip; it is deliberately left out, because
a wrong bound on clock skew silently costs linearizability.

## Exactly-once client sessions

A client whose write times out does not know whether it committed. If it retries
and the original also commits, an idempotent `PUT` is harmless but a
compare-and-swap is not.

raftlet implements the session scheme from §8 of the Raft paper. Commands carry
a `(client_id, seq)` pair, and the state machine keeps the last sequence number
and result per client. A repeat of a sequence it has already applied returns the
cached result without re-applying. The session table is part of the snapshot, so
it survives compaction and transfers to new replicas along with the data.

Over HTTP this is opt-in via the `X-Raftlet-Client-Id` and
`X-Raftlet-Sequence` headers; a client that omits them gets at-least-once
semantics and is told so. Sessions are never expired, which is fine for a
demonstration and would not be for a real system — see the limitations below.

## Simulation testing

`internal/simulation` runs a whole cluster in one goroutine. `Cluster.Tick`
delivers every message due at the current logical tick, ticks each live replica
in id order, and then checks the invariants. Everything random — election
jitter, message latency, which messages are dropped or duplicated, when a node
crashes, how the network partitions — is drawn from PRNGs seeded from a single
run seed.

The simulated network models:

| Behaviour | How |
| --- | --- |
| Latency and reordering | each message is delivered after a random 1–6 tick delay, so messages sent together arrive in either order |
| Loss | a configurable fraction of messages is discarded |
| Duplication | a message is delivered twice at independently chosen times, which is what proves the RPCs are idempotent |
| Partitions | nodes are assigned to groups; cross-group messages are dropped at *delivery* time, so a heal releases what was still in flight |
| Crashes | the Raft core, state machine and all in-flight requests are thrown away; only what reached the durable log survives |

A crash is a genuine crash: `Cluster.Crash` drops the `*node.Node` and the
`*kv.Store` entirely, and `Restart` rebuilds them from the durable log's replay
path. Nothing carries over that was not persisted.

The same suite runs in two modes. `TestChaos` uses an in-memory durable log,
which is fast enough for thousands of ticks across a dozen seeds.
`TestChaosOnDiskWAL` points the identical scenario at the real `internal/wal` on
real files, so recovery goes through actual framing, checksum verification,
torn-write truncation and segment compaction.

`TestChaosIsReproducible` runs the same seed twice and compares a fingerprint of
the final cluster state, the network counters and the complete client history.
It is the test that keeps the whole premise honest.

To reproduce a failure, run its seed:

```sh
go test ./internal/simulation/ -run 'TestChaos/seed=17' -v
```

## Safety invariants and how each is enforced

`internal/simulation/invariants.go` checks Raft's four safety properties after
every tick, plus two monotonicity properties. The checker is deliberately
independent of the implementation: it looks only at what replicas persist, what
they apply, and what they claim to be, so a bug in the core cannot hide a
violation from it.

**Election Safety** — at most one leader per term. A map from term to leader id
is built from each replica's own status; a second, different id claiming the same
term is a violation.

**Log Matching** — if two logs hold an entry with the same index and term, the
entries are identical and so are all preceding entries. Comparing every pair of
logs on every tick would be too slow, so the checker keeps a map from
`(index, term)` to the command *and the term of the preceding entry*. Every
entry, at the moment it becomes durable, must agree with that map on both. Two
replicas that agree on the entry but disagree on its predecessor have divergent
prefixes, which is exactly what the property forbids.

**Leader Completeness** — a committed entry is present in the log of every future
leader. An entry that some replica has applied is by definition committed, so
when a replica first claims leadership of a term, the checker verifies that its
durable log holds every already-applied entry, with the same term and command
(skipping indexes covered by its snapshot).

**State Machine Safety** — no two replicas apply different commands at the same
index. The `OnApply` hook records the first command applied at each index; every
later apply of that index, by any replica, must match. This is the strongest of
the four: if it ever fails, the replicated state machines have diverged.

**Monotonicity** — a replica's term and commit index never go backwards, *including
across a crash and restart*, because both are persisted before being acted on.
And within one process incarnation, applies are contiguous with no skipped
indexes.

## Linearizability checking

The chaos suite records every client operation with the logical time it was
invoked and the time its result was observed, then checks that some sequential
ordering of those operations, consistent with real time, explains every result.

The checker (`linearizability.go`) implements the Wing & Gong algorithm with
memoisation. Two reductions keep it tractable:

- Every operation touches exactly one key and operations on different keys
  commute, so the history decomposes and each key is checked separately.
- Visited `(set of linearized operations, resulting state)` pairs are memoised,
  so the search does not re-explore configurations it has already rejected.

Operations whose outcome the client never learned — a write that timed out or
whose leader was lost — are the interesting case. They may or may not have taken
effect, so they are kept in the history as wildcards that accept any result, with
their return time set to infinity so they may be ordered anywhere after their
invocation, including last. Dropping them would be unsound: their effect can be
visible to later reads. Reads that fail, by contrast, are simply removed, because
a read has no effect.

The search is worst-case exponential, so it has a step budget. Exhausting the
budget returns an error wrapping `ErrInconclusive`, which the tests report and
treat as "we do not know" — never as a violation. A history too concurrent to
decide is not a history that is wrong.

One honesty note: timestamps come from a counter advanced at the points the
harness observes an invocation or a result, which is coarser than the true
instants. Coarser timestamps make the history *more* concurrent, which makes
linearizability easier to satisfy — so the check is conservative. It can miss a
violation; it cannot invent one.

## Known limitations and simplifications

These are deliberate. raftlet is a learning and portfolio implementation, not a
production data store.

**Static membership.** The cluster configuration is fixed at startup. There is no
joint consensus and no single-server membership change, so nodes cannot be added
or removed without restarting the cluster. This was left out rather than done
badly: membership change is where most hand-rolled Raft implementations go wrong,
and a half-implemented version would be worse than none.

**No leadership transfer.** There is no `TimeoutNow` message, so a graceful
handover before shutdown is not possible; the cluster waits out an election
timeout instead.

**No flow control window.** The leader limits the encoded size of the entries in
one AppendEntries and sends one at a time while probing, but there is no
inflight-message window as in etcd's `Inflights`. Under a very fast proposer and
a slow follower, more can be in flight than is ideal.

**Sessions are never expired.** The state machine's client session table grows
without bound and is carried in every snapshot. A real system would tie sessions
to leases and evict them.

**No TLS or authentication.** Peer traffic is plaintext gRPC and the client API is
unauthenticated. Do not expose either to a network you do not control.

**Single Raft group.** No sharding, no multi-raft. Throughput is whatever one
group can do.

**Values are UTF-8 over HTTP.** The log, the state machine and the snapshot
format are all byte-safe, but the JSON API represents values as strings, so the
HTTP layer specifically is not binary-safe.

**Applying is synchronous with the driver loop.** The state machine is applied
inline while the node lock is held, so a slow state machine stalls ticks. A real
system would apply asynchronously with its own backpressure.

**fsync per Ready.** Every batch is fsynced before any message is sent, which is
correct but not fast. There is no group commit across concurrent proposals.

[raft-paper]: https://raft.github.io/raft.pdf
[raft-thesis]: https://github.com/ongardie/dissertation
[etcd-raft]: https://github.com/etcd-io/raft
