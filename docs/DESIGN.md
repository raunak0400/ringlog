# Ringlog design

This document covers the whole architecture across all five milestones. It was written
before the broker code and kept up to date as each milestone landed; all five are now
built, and the "Status" line under each heading records when. When the code and this
document disagree, that is a bug in one of them and gets fixed, not explained away.

## 1. Goals and non-goals

Goals:

1. Unmodified Kafka clients and Apache Kafka's own tools work against it (gate G1).
2. A replicated, crash-safe log: an acknowledged `acks=all` record survives the loss of a
   minority of nodes and a crash of any node (gate G3).
3. The whole cluster can be run inside a deterministic simulator, where a seed fixes the
   entire execution, so rare interleavings of crashes, partitions and disk faults can be
   found and replayed (gate G3).
4. One static binary with no runtime dependencies.

Non-goals:

- Feature parity with Kafka. No Kafka Streams server side, share groups, tiered storage,
  quotas, ACLs, delegation tokens or KRaft-controller compatibility. ApiVersions
  advertises exactly what is implemented, so clients find out during the handshake, not
  half way through a workload.
- Cluster membership changes after bootstrap (adding or removing voters) and partition
  reassignment. A cluster's node set is fixed when it is formed.
- Beating Kafka on throughput. The target is "within the same order of magnitude on one
  node, much smaller and faster to start" (gate G4), reported whichever way it lands.

## 2. The central decision: a deterministic, event-driven core

Status: implemented (M1); the simulator that exploits it, M3 (section 9).

### 2.1 Shape

Everything that decides behaviour lives in `internal/core` and the packages it uses
(`internal/storage`, `internal/record`, `kmsg`). The core is a single-threaded state
machine with this surface:

```go
node := core.New(cfg, fs)               // the disk is injected; cfg.Seed seeds the randomness
node.Start(now)                         // recover logs, replay metadata
node.Handle(now, ev)                    // one input event; mutates state, buffers outputs
node.EndBatch(now)                      // group commit: fsync, advance commit points
outs := node.TakeOutputs()              // responses, peer messages, connection actions
next := node.NextDeadline()             // when the core next needs a Tick
```

Input events are plain values: a decoded client request on a connection, a connection
closing, a message from a peer node (M3), or a tick. Every event carries the current time.
Outputs are plain values too. The core never blocks, never starts a goroutine, never reads
a clock and never talks to a socket.

The four things a broker normally reaches out to the world for are behind interfaces:

| World     | In the core                                                        | Real server                    | Simulator / browser (M3, M5)        |
|-----------|--------------------------------------------------------------------|--------------------------------|-------------------------------------|
| Time      | `Now` on every event (monotonic ns and wall-clock ms); `NextDeadline()` | `time.Now`, one `time.Timer`  | virtual clock advanced by the event queue |
| Network   | request, response and peer-message values                          | TCP, one reader and one writer goroutine per connection | in-memory queues with seeded delay, drop, duplication, reordering, partitions |
| Disk      | `storage.FS` and `storage.File` (write, read, sync, truncate, rename, remove, sync-dir) | `os` files          | `memfs`: tracks synced versus unsynced bytes; a crash loses or tears the unsynced suffix |
| Randomness| `core.Rand` (a seeded PCG owned by the node)                       | seeded from `crypto/rand`      | seeded from the simulation seed     |

A host is a small loop around this. The real server (`internal/server`) is: read events
from a channel, call `Handle` for everything that is waiting, call `EndBatch` once, then
dispatch the outputs. The simulator (section 9) is: pop the next event from a priority queue
ordered by (virtual time, sequence number), deliver it to its node, push the outputs back
as future events.

### 2.2 The rules that make it deterministic

1. Core packages (`internal/core`, `internal/storage` except its one real-disk file,
   `internal/record`, `kmsg`) do not import `time`, `net`, `os`, `sync`, `math/rand`,
   `crypto/rand`, `runtime`, `context`, `log` or `unsafe`, and contain no `go` statement,
   no `select`, and no channel. A test (`internal/detlint`) parses the core packages and
   fails if any of this appears; a package that breaks every rule is its negative control.
2. No behaviour may depend on Go's map iteration order. Maps are used for lookup only;
   anything iterated (partitions, waiters, topics in a response) lives in a slice or is
   iterated through sorted keys. `detlint` flags every `range` over a map in the core
   unless the line carries a `// detlint:ordered` comment naming why order cannot leak.
3. All randomness (topic ids, election jitter in M3, member ids in M2) comes from the
   node's own seeded generator. Each start of a node is a new incarnation with its own
   stream: a boot counter, made durable before the stream is used, is mixed into the
   seed. Without that a restarted node replays its previous stream, which is how the
   determinism test found two topics sharing an id (`docs/BUILD_NOTES.md`, entry 1).
4. The proof is a test, not an argument: `core` runs a seeded workload (including
   restarts and torn-write crashes) twice on `memfs` and requires an identical hash over
   every output and every byte on disk. Go randomises map iteration per run, so hidden
   map-order dependence shows up as a mismatch; a handler made to range over a map behind
   a test-only flag is the negative control. M3 extends this to whole-cluster runs.

### 2.3 Alternatives considered

- **Goroutine per connection with locks around shared state** (the conventional Go
  design). Faster to write and uses all cores, but the schedule is chosen by the Go
  runtime and the OS, so a failure seen once cannot be replayed, and simulated time is
  impossible. Rejected: reproducible fault testing is the point of the project.
- **One actor (goroutine + mailbox) per partition.** Keeps some parallelism and each
  actor is deterministic in isolation, but the interleaving between actors is not, and
  cross-partition operations (a produce request touching several partitions, group
  offsets, transactions) need a second coordination layer.
- **Asynchronous disk I/O with completion events** (as TigerBeetle does). It lets the
  core keep working while an fsync is in flight. It also turns every storage call into a
  callback and multiplies the state space. Rejected for now in favour of synchronous disk
  calls with one fsync per batch of events (2.4); the cost is that the loop stalls for the
  duration of an fsync. If G4 shows that stall dominates, the fallback is a dedicated
  sync thread and a `SyncDone` event, which the event model already accommodates.

The price of the choice: the core uses one CPU. Work that is a pure function of its input
is done outside the core, on connection goroutines: frame reading, request decoding and
response encoding. A pure function cannot break determinism wherever it runs.

### 2.4 Batches of events and group commit

The host feeds the core every event that is ready, then calls `EndBatch`. Appends made
while handling those events are written to the file but not yet durable. `EndBatch` syncs
every dirty file once, then advances each partition's durable offset, then its high
watermark, then completes whatever was waiting on that (2.5). Under load many produce
requests share one fsync. That is group commit, and it falls out of the loop structure
with no extra machinery. The simulator chooses batch boundaries from its seed, so both
"one event per batch" and "many events per batch" get exercised.

Fsync policy (`--fsync`): `always` (default; nothing is acknowledged before it is synced),
`interval=<ms>` (sync on a timer; acknowledgements do not wait, as in Kafka's default) and
`never`. Under the last two a crash can lose acknowledged records on that node; in a
cluster the other replicas cover it, which is exactly Kafka's trade-off. The benchmark
(G4) compares like for like and says which policy each number used.

### 2.5 Requests complete on events, never inline

A handler never answers a write directly. It validates, appends, registers a *waiter* and
returns. The response is emitted later, when the condition the waiter names becomes true:

- Produce with `acks=all`: high watermark >= last offset of the appended batch.
- Produce with `acks=1`: the leader's own durable offset >= last offset.
- Produce with `acks=0`: no response at all; the connection is released immediately.
- Fetch (long poll): `min_bytes` available below the high watermark, or the deadline.
- Topic create and delete: the metadata command has been committed and applied.

There is one waiter mechanism for all of these (`pendingOp`, `produceWait` and
`commitWait` in `internal/core/partition.go`; `park` and `finish` answer exactly once,
and the node's timer heap in `node.go` holds the deadlines). In M1 the high watermark advances when the local log is durable, because a
single node is a quorum of one. In M3 it advances when Raft commits. No handler changes
between the two: that is the point of doing it this way from the start. Fetch never
returns data above the high watermark, in M1 as in M3.

Per-connection ordering: Kafka clients may pipeline requests and expect responses in
order. The host does not hand the core a connection's next request until the core has
emitted the response to the previous one (or a "no response" output for `acks=0`), with
one exception added in milestone 4: a run of consecutive Produce requests goes to the core
together (up to 8 in flight, `maxInFlight`), because a produce only needs to be appended after the
one before it, not to see it committed; that is what lets one fsync cover several
requests of one producer (`Server.pump` in `internal/server/server.go`, section 13.3).
Answers still go back in request order.

## 3. Wire protocol

Status: implemented (M1).

`internal/kgen` reads Apache Kafka's JSON message definitions, vendored unmodified from
tag 4.4.0 into `protocol/definitions/` (Apache-2.0; see `THIRD_PARTY.md`), and writes the
Go package `kmsg`: one struct per message and nested type, with `Encode`, `Decode` and
`SetDefaults`, for every valid version, including flexible versions, compact encodings,
tagged fields (known and unknown; unknown ones are retained and written back) and the
per-field `flexibleVersions` override in the request header. All 203 definition files are
generated, not only the ones the broker serves, so the property tests exercise every
feature the definition language has.

Ringlog's own formats (metadata commands, and later group records and Raft messages)
are defined in the same JSON language under `protocol/internal/` and go through the same
generator, so they get versioning, tagged fields and the round-trip tests for free. No
codec in the repository is written by hand.

Version policy: the set of (API key, min version, max version) the broker serves is one
table in `core/apis.go`, attached to the handlers themselves. The ApiVersions response,
the committed `protocol/SUPPORTED.md` table and the dispatch check are all derived from
it, and a test fails if they differ. A version is advertised only if its semantics are
implemented (for example leader-epoch fencing for Fetch v9+), and the minimum is the
lowest version any client in the matrix was captured sending to real Kafka
(`protocol/captures/`), so every advertised range is anchored to recorded traffic. Two
things that follow from this policy: ListOffsets stops at v8, because v9 and later ask
about tiered storage; and APIs only Kafka's own tools use are served at exactly the one
version those tools send. (One lesson from milestone 1 belongs here too: librdkafka
decides whether it may use LZ4 from whether FindCoordinator is advertised at all;
`docs/BUILD_NOTES.md`, entry 3.)

Fetch sessions (KIP-227) are not implemented: the broker always answers with session id 0,
which the protocol defines as "no session, send full requests", and every client handles.

Alternative considered: a reflection- or table-driven codec interpreting the schemas at
run time. Much less generated code, but slower, and errors surface at run time instead of
compile time. Generated straight-line code is also easier to read in a debugger.

