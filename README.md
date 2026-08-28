# raftlet

A from-scratch implementation of the [Raft consensus algorithm][raft-paper] in
Go, with a replicated key-value store on top and a deterministic simulator that
tries hard to break it.

The Raft core is a **pure state machine**: no goroutines, no disk, no network, no
clock. That makes a whole cluster runnable inside a single goroutine against a
simulated network, so a run of thousands of logical ticks — with crashes,
partitions, dropped, delayed and duplicated messages — is a pure function of one
seed. Raft's safety invariants are checked after every tick, and the resulting
client history is checked for linearizability. When something fails, it fails the
same way every time you run that seed.

> **Scope.** This is a learning and portfolio project, not a production data
> store. It is complete and correct as far as its tests can show, but it has no
> dynamic membership changes, no TLS, no authentication, and none of the
> operational maturity a real system needs. See
> [Limitations](#what-it-does-not-do) and
> [DESIGN.md](DESIGN.md#known-limitations-and-simplifications) for the full,
> honest list. If you need Raft in production, use [etcd/raft][etcd-raft].

## Contents

- [Why it is built this way](#why-it-is-built-this-way)
- [Architecture](#architecture)
- [Quickstart](#quickstart)
- [Walkthrough: killing the leader](#walkthrough-killing-the-leader)
- [HTTP API](#http-api)
- [Tests](#tests)
- [What it does](#what-it-does)
- [What it does not do](#what-it-does-not-do)
- [Configuration](#configuration)
- [Repository layout](#repository-layout)

## Why it is built this way

Consensus bugs live in the interleavings. They need a particular ordering of
timeouts, a particular message to be dropped, and a crash at a particular
moment — and then they vanish when you rerun the test. The usual response is to
write more integration tests and hope.

The alternative, borrowed from [etcd][etcd-raft] and from
[FoundationDB's approach to simulation][fdb-testing], is to remove the
non-determinism from the algorithm itself:

- **All time is logical.** The core advances only when the caller calls `Tick()`.
- **All I/O is somebody else's job.** The core returns a `Ready` describing what
  it wants done — entries to persist, messages to send, entries to apply — and a
  driver does it.
- **All randomness is injected.** Election-timeout jitter comes from an interface,
  not a package-level generator.

With those three properties, an entire cluster becomes reproducible from a seed,
and the test suite can afford to be genuinely nasty to it. That is the point of
the whole design; [DESIGN.md](DESIGN.md) makes the argument in full.

## Architecture

```
                    clients (curl, anything HTTP)
                                 │
        ┌────────────────────────┼────────────────────────┐
        │ 307 redirect to leader │ writes                 │ ReadIndex reads
        ▼                        ▼                        ▼
  ┌───────────┐            ┌───────────┐            ┌───────────┐
  │ raftlet 1 │            │ raftlet 2 │            │ raftlet 3 │
  │ follower  │◀── gRPC ──▶│  leader   │◀── gRPC ──▶│ follower  │
  └───────────┘            └───────────┘            └───────────┘

  inside one node:

    ┌──────────────────────────────────────────────────────────┐
    │  internal/node — the driver (owns all I/O)               │
    │                                                          │
    │   Tick()/Recv(msg) ──▶ ┌────────────────────────────┐    │
    │                        │  internal/raft             │    │
    │                        │  PURE state machine        │    │
    │                        │  no goroutines/disk/net    │    │
    │                        │  no time.Now, no rand      │    │
    │                        └────────────┬───────────────┘    │
    │                             Ready() │                    │
    │            ┌────────────────────────┴──────────────┐     │
    │            ▼            ▼             ▼            ▼     │
    │       1. persist   2. snapshot   3. send      4. apply   │
    │            │            │             │            │     │
    │      internal/wal   internal/wal  transport   internal/kv│
    │      (CRC32 WAL)    (snapshots)   (gRPC)      (KV store) │
    │            └────────────────────┬──────────────────┘     │
    │                          5. Advance(rd)                  │
    └──────────────────────────────────────────────────────────┘
```

Steps 1 and 3 are ordered on purpose: a vote or an acknowledgement that is
announced before it is durable can be forgotten by a crash, and Raft's safety
argument assumes it cannot be. [DESIGN.md](DESIGN.md#the-ready-contract) spells
out why.

## Quickstart

Requires Go 1.25 or newer — the gRPC dependency sets the floor; developed on
1.26. No `protoc` needed, the generated code is committed.

```sh
git clone https://github.com/jereenv/raftlet && cd raftlet
make build          # builds bin/raftlet
make test           # full suite with the race detector
```

### Three nodes with Docker Compose

```sh
docker compose up --build
```

That starts three replicas whose client APIs are published on ports 8001, 8002
and 8003. In another terminal:

```sh
# Which node is the leader?
for p in 8001 8002 8003; do curl -s localhost:$p/status; echo; done
```

```json
{"id":1,"state":"leader","term":1,"leader":1,"leader_url":"http://localhost:8001","commit":1,"applied":1,"last_index":1,"keys":0}
{"id":2,"state":"follower","term":1,"leader":1,"leader_url":"http://localhost:8001","commit":1,"applied":1,"last_index":1,"keys":0}
{"id":3,"state":"follower","term":1,"leader":1,"leader_url":"http://localhost:8001","commit":1,"applied":1,"last_index":1,"keys":0}
```

```sh
# Write through the leader, then read it back from every replica.
curl -X PUT localhost:8001/kv/colour -d 'green'
for p in 8001 8002 8003; do curl -s localhost:$p/kv/colour; echo; done
```

```json
{"key":"colour","value":"green"}
{"key":"colour","value":"green"}
{"key":"colour","value":"green"}
```

Every one of those reads took a ReadIndex barrier first, so they are
linearizable — not just "whatever this replica happens to have applied".

### Three nodes without Docker

```sh
make build
PEERS=1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003
HTTP=1=http://127.0.0.1:8001,2=http://127.0.0.1:8002,3=http://127.0.0.1:8003
for i in 1 2 3; do
  ./bin/raftlet -id $i -peers "$PEERS" -http-peers "$HTTP" \
    -listen-peer 127.0.0.1:900$i -listen-http 127.0.0.1:800$i \
    -data-dir ./data/node-$i &
done
```

## Walkthrough: killing the leader

`scripts/demo.sh` runs this end to end against a Compose cluster
(`docker compose up -d` first, then `make demo`). Here it is by hand.

**1. Write something and confirm it is replicated.**

```sh
curl -X PUT localhost:8001/kv/colour -d 'green'
curl -s localhost:8003/kv/colour
# {"key":"colour","value":"green"}
```

**2. Writing to a follower gets you redirected, not silently proxied.**

```sh
curl -i -X PUT localhost:8002/kv/other -d 'blue'
```

```http
HTTP/1.1 307 Temporary Redirect
Location: http://localhost:8001/kv/other
Content-Type: application/json

{"error":"this node is not the leader","leader":"http://localhost:8001"}
```

A `307` preserves the method and body, so `curl -L` just works. The client now
knows which node actually holds its write.

**3. Kill the leader.** Which node wins the first election depends on whose
randomized timeout fires first, so check `/status` and stop that one — here it
was node 1.

```sh
docker compose stop raftlet-1
```

**4. Watch a new one get elected.** Within an election timeout — a couple of
seconds with the default settings — one of the survivors takes over at a
higher term:

```sh
for p in 8002 8003; do curl -s localhost:$p/status; echo; done
```

```json
{"id":2,"state":"leader","term":2,"leader":2,"leader_url":"http://localhost:8002","commit":7,"applied":7,"last_index":7,"keys":1}
{"id":3,"state":"follower","term":2,"leader":2,"leader_url":"http://localhost:8002","commit":7,"applied":7,"last_index":7,"keys":1}
```

**5. The committed write survived, and the cluster still accepts writes with one
node down.**

```sh
curl -s localhost:8003/kv/colour          # {"key":"colour","value":"green"}
curl -X PUT localhost:8002/kv/after -d 'failover'
```

**6. Bring the old leader back. It recovers from its write-ahead log and catches
up on everything it missed.**

```sh
docker compose start raftlet-1
sleep 5
curl -s localhost:8001/kv/after           # {"key":"after","value":"failover"}
```

Nothing about step 6 is special-cased: the node replays its WAL, discovers it is
behind, and the leader ships it the entries — or a snapshot, if the log has been
compacted past what it holds.

## HTTP API

Reads are served by any node. Writes are redirected to the leader with `307`.

| Method | Path | Body | Notes |
| --- | --- | --- | --- |
| `GET` | `/kv/{key}` | — | Linearizable read via ReadIndex. `404` if absent. |
| `PUT` | `/kv/{key}` | raw value | Returns the previous value. |
| `DELETE` | `/kv/{key}` | — | `ok` reports whether the key existed. |
| `POST` | `/kv/{key}/cas` | JSON | Compare-and-swap. `412` if the expectation did not hold. |
| `GET` | `/status` | — | Node id, role, term, leader, commit and applied indexes. |
| `GET` | `/healthz` | — | Liveness. |

Compare-and-swap:

```sh
# Swap only if the current value is "green".
curl -X POST localhost:8001/kv/colour/cas -d '{"expected":"green","value":"red"}'
# {"key":"colour","ok":true,"found":true,"previous":"green"}

# Create only if the key does not exist.
curl -X POST localhost:8001/kv/lock/cas -d '{"expect_absent":true,"value":"held"}'
```

### Exactly-once writes

A write that times out may still commit. If a client retries blindly, a `PUT` is
harmless but a compare-and-swap is not. Send an identity and the state machine
de-duplicates the retry, applying the command at most once
([Raft paper §8](DESIGN.md#exactly-once-client-sessions)):

```sh
curl -X PUT localhost:8001/kv/counter \
     -H 'X-Raftlet-Client-Id: 42' \
     -H 'X-Raftlet-Sequence: 7' \
     -d 'value'
```

Retry with the same pair and you get the original result back, not a second
application. Omit the headers and you get at-least-once semantics.

## Tests

```sh
make test           # everything, with -race
make test-short     # the fast subset
make soak SEEDS=200 # the randomized simulation across 200 seeds
make cover          # coverage summary
```

The suite is ~7,000 lines of tests against ~6,900 lines of implementation, in
four layers:

**Unit tests** cover the state machine's transitions directly — the election
restriction, the figure-8 commit rule, conflict backtracking, PreVote,
CheckQuorum, the `Ready`/`Advance` contract — plus the WAL's framing, torn-write
truncation and compaction, and the key-value store's semantics and session
de-duplication.

**Driver tests** exercise crash recovery against the real on-disk WAL: build a
three-node cluster, commit writes, destroy every node object, rebuild all three
from `wal.Open`, and assert they recover identical state and elect a leader
again.

**The chaos suite** is the one that matters. For each seed it runs a five-node
cluster for 6,000 logical ticks while crashing nodes, restarting them,
partitioning the network, and dropping, delaying and duplicating messages —
checking Raft's four safety invariants after *every tick*, with client traffic
running throughout:

```
seed=3 ticks=6000 history=301 completed=296 abandoned=16 rejected=27
appliedIndexes=221 crashes=10 partitions=18 sent=30841 delivered=28408
dropped=1803 duplicated=904 blocked=1518
```

`TestChaosOnDiskWAL` runs the same scenario against real files, so recovery goes
through actual checksum verification and segment compaction.

**A linearizability check** on the recorded client history, using the Wing & Gong
algorithm, verifies that some real-time-consistent sequential ordering explains
every result the clients observed — including writes whose outcome the client
never learned, which are kept as wildcards rather than dropped.

### Reproducing a failure

Every seed is self-contained. A failure prints the command to replay it:

```sh
go test ./internal/simulation/ -run 'TestChaos/seed=17' -v
```

The identical sequence of elections, message drops, partitions and crashes
replays, every time. `TestChaosIsReproducible` runs one seed twice and compares a
fingerprint of the final cluster state, the network counters and the whole client
history, so the guarantee itself is under test.

This is not theoretical. Three real bugs in this repository were found this way:

- **Log compaction could delete the only record of a node's term and vote**,
  letting it come back after a crash and vote twice in one term. It surfaced as
  a term-monotonicity violation after a restart, on the third seed ever run.
  ([DESIGN.md](DESIGN.md#persistence))
- **A dropped InstallSnapshot stranded a follower permanently**, because a peer
  awaiting a snapshot is paused and nothing retried it. Pure liveness, no safety
  symptom, so no invariant fired — it showed up as a cluster that would not
  converge, on seed 165 of a 400-seed run.
  ([DESIGN.md](DESIGN.md#snapshots-and-log-compaction))
- **The chaos harness itself was non-deterministic**, choosing which crashed
  node to restart by ranging over a map. `TestChaosIsReproducible` caught it —
  which is the argument for having that test at all, since without it every
  other seed-based guarantee in the suite would have been quietly false.

## What it does

- **Leader election** with randomized timeouts, persisted terms and votes, and
  the §5.4.1 election restriction.
- **PreVote**, so a node returning from a partition cannot depose a healthy
  leader with an inflated term.
- **CheckQuorum**, so a leader that loses contact with a majority steps down
  instead of serving stale reads.
- **Log replication** with the AppendEntries consistency check, term-based
  conflict backtracking, and commitment by majority match index — including the
  rule that a leader may only commit entries from its own term.
- **A write-ahead log** with CRC32-C per record, torn-write truncation on replay,
  segment rotation and compaction, and atomically written snapshot files.
- **Snapshotting** with log compaction, InstallSnapshot for lagging or new
  followers, and retained catch-up entries so small gaps do not need a full
  transfer.
- **Linearizable reads** via ReadIndex with quorum confirmation, from leaders and
  followers alike.
- **A key-value state machine** with Get, Put, Delete and compare-and-swap,
  applied deterministically, with exactly-once client sessions.
- **A gRPC peer transport** with per-peer streams, reconnection with backoff, and
  non-blocking sends that shed load rather than stalling the driver.
- **An HTTP client API** with leader redirect.
- **Deterministic simulation testing** with continuous invariant checking and a
  linearizability checker.

## What it does not do

- **No membership changes.** The cluster is static. Joint consensus is where
  hand-rolled Raft implementations usually go wrong, and a half-done version
  would be worse than none.
- **No leadership transfer**, so shutdown waits out an election timeout rather
  than handing over gracefully.
- **No TLS, no authentication, no authorization.** Do not expose this to a
  network you do not control.
- **No sharding or multi-raft.** One consensus group, so throughput is whatever
  one group can do.
- **No session expiry.** The client session table grows without bound.
- **No inflight-window flow control** on the leader's replication pipeline.
- **fsync per batch**, with no group commit — correct, but not fast.
- **The HTTP layer is not binary-safe**; the log and state machine are, but the
  JSON API represents values as UTF-8 strings.

[DESIGN.md](DESIGN.md#known-limitations-and-simplifications) explains each of
these and why it was left out.

## Configuration

```
-id                     this node's id (must be non-zero and present in -peers)
-peers                  id=host:port list of peer gRPC addresses
-http-peers             id=url list of peer client addresses, used for redirects
-listen-peer            address to serve the Raft gRPC transport on   (:9001)
-listen-http            address to serve the client HTTP API on       (:8001)
-data-dir               directory for the write-ahead log and snapshots
-tick                   duration of one Raft logical tick             (100ms)
-election-tick          ticks without a leader before an election      (10)
-heartbeat-tick         ticks between leader heartbeats                (1)
-snapshot-threshold     entries applied before the log is compacted    (10000)
-snapshot-catch-up      entries retained after compaction              (512)
-pre-vote               require a pre-vote round before an election    (true)
-check-quorum           step down when a majority stops responding     (true)
-request-timeout        how long a client request waits for consensus  (5s)
-verbose                log Raft state transitions                     (false)
```

With the defaults, an election takes 1–2 seconds to trigger (10–20 ticks of
100ms) and heartbeats go out every 100ms.

## Repository layout

```
cmd/raftlet            the binary
internal/raft          the pure Raft state machine
internal/node          the driver: persist, send, apply, advance
internal/wal           the on-disk write-ahead log and snapshot store
internal/kv            the replicated key-value state machine
internal/transport     the gRPC peer transport
internal/httpapi       the client HTTP API
internal/simulation    the deterministic simulator, invariants, chaos suite
proto/                 protobuf definitions and committed generated code
```

## Further reading

- [In Search of an Understandable Consensus Algorithm][raft-paper] — the Raft
  paper. Figure 2 is the specification; figure 8 is the subtlety everyone gets
  wrong.
- [Consensus: Bridging Theory and Practice][raft-thesis] — Ongaro's thesis, which
  covers PreVote, ReadIndex and membership change in far more depth.
- [etcd/raft][etcd-raft] — the production implementation whose
  pure-state-machine design this borrows.
- [Testing Distributed Systems w/ Deterministic Simulation][fdb-testing] —
  FoundationDB on why simulation beats hoping.

## License

MIT. See [LICENSE](LICENSE).

[raft-paper]: https://raft.github.io/raft.pdf
[raft-thesis]: https://github.com/ongardie/dissertation
[etcd-raft]: https://github.com/etcd-io/raft
[fdb-testing]: https://www.youtube.com/watch?v=4fFDFbi3toc
