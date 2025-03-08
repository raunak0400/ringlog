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

## 4. Storage engine

Status: implemented (M1; compaction M2).

### 4.1 Layout

```
<data>/node                               cluster id, node id, boot counter
<data>/LOCK                               held (an OS lock) while a process owns the directory
<data>/metadata/                          the metadata log (same engine as a partition)
<data>/topics/<topic-id>-<partition>/
    00000000000000000000.log              record batches, Kafka format v2, as produced
    00000000000000000000.index            sparse offset index: (relative offset u32, position u32)
    00000000000000000000.timeindex        sparse time index: (max timestamp i64, relative offset u32)
    epochs                                leader-epoch table: (epoch, start offset) pairs
    hardstate                             current term and vote (M3; section 6)
```

Segment and index files use Kafka's own on-disk formats and naming, so Kafka's
`kafka-dump-log` tool can verify Ringlog's files; the matrix harness does this after
the Ringlog leg. Index files are written when a segment is sealed and on clean
shutdown; the active segment's indexes live in memory and are rebuilt by recovery.

A record batch is stored exactly as the client sent it, with only the base offset and the
partition leader epoch rewritten. Both fields sit outside the batch CRC by design of the
format, so no checksum is recomputed and no payload is decompressed.

### 4.2 Invariants

- I1. A segment is a sequence of whole batches. The base offsets strictly increase, and
  `batch[i+1].base > batch[i].last`.
- I2. Every batch in the log passed CRC-32C validation when it was appended.
- I3. Only the last segment (the active one) can contain bytes that were written but not
  synced. A segment is synced, with its indexes, before the next one is created.
- I4. `log start <= high watermark <= durable offset <= log end` when the fsync policy is
  `always` (otherwise `durable offset` is defined as `log end`).
- I5. The epoch table is strictly increasing in both epoch and start offset order, and no
  entry starts beyond the log end.
- I6. Index entries are advisory. A lookup uses them to find a starting position and then
  walks batch headers, so a missing index entry costs time, never correctness.
- I7. Every batch carries the epoch the epoch table gives for its offset. `Append` takes
  no epoch argument: it stamps the current one, and refuses to run before an epoch has
  been started.

### 4.3 Recovery

On open, sealed segments are trusted (I3) after a sanity check of their index files
(rebuilt by a scan if absent or inconsistent). The active segment is scanned from its
start: each batch must have a sane length, magic 2 and a correct CRC. The batch checksum
does not cover the base offset or the leader epoch (the format leaves them outside so a
broker can rewrite them), so those two are checked against what the log knows
independently: offsets must be contiguous (I1; merely increasing in a compacted log) and
the epoch must match the epoch table (I7). The scan stops at the first batch that fails,
the file is truncated there,
and the active segment's indexes are rebuilt from the scan. The epoch table is then cut
back to the log end (I5). A clean-shutdown marker skips the scan.

This keeps every batch that was fully written and synced, because a synced batch is
intact on disk, and removes anything torn or never completed. The G3 storage test checks
exactly that claim by cutting and corrupting files at random positions, and a deliberately
broken recovery (CRC check disabled behind a test-only flag) shows the test can fail.

The epoch table that recovery checks against is itself a file, so it carries a checksum
and is never trusted when missing or damaged: recovery then uses only the checks that
need no table and rebuilds the table from the batch headers. A rebuilt table has lost any
zero-width epochs (they left no batch behind), so the node may under-report its last
term. Section 6.7 says why that matters for voting and what a node does about it.

Directory entries: a new log's directory is made durable by syncing its parent, and the
simulated disk models this (an unsynced directory can vanish in a crash with everything
in it). Two things the simulated disk does *not* model, stated so they are not assumed
covered: a rename is treated as durable at once (the engine always syncs the directory
straight after), and on Windows the real disk cannot sync a directory at all, so the
durability of new entries and of atomic replaces there rests on NTFS behaviour that this
project has not tested. Linux is the platform the durability claims are made for.

Known limit: corruption *inside* synced data in the active segment (bit rot, not a torn
tail) cannot be told apart from a torn tail without a durable checkpoint, and is handled
the same way, by truncation. On a single node that silently loses whatever followed. In a
Raft group it is worse in principle: a replica that drops an entry it had acknowledged
can help elect a leader that lacks it. Most Raft implementations share this assumption
that synced data stays intact. The fix would be a recovery-point checkpoint plus refusing
to vote until re-synced from the leader. Not planned; written down so nobody assumes it.

### 4.4 Epochs, truncation and what Raft needs from the log

The log API is designed for Raft now, though M1 only exercises part of it:

```go
Append(batch) (base, last)              // leader path: assigns offsets, stamps the current epoch
AppendAt(batch)                         // follower path (M3): offset and epoch already assigned
TruncateToPosition(offset, epoch)       // drop a conflicting suffix: batches and newer markers (6.2)
Holds(offset, epoch)                    // is this position a cut of this log?
StartEpoch(epoch)                       // sync, then record (epoch, current log end) in the epoch table
EpochAt(offset), EndOffsetFor(epoch)    // position checks
LastPosition() (epoch, logEnd)          // the log's "last entry" for elections
Read(offset, maxBytes, upTo)            // whole batches below a bound (the high watermark)
OffsetForTimestamp(ts)
Sync(), Synced()                        // make everything appended so far durable; how far that is
Retain(now, upTo)                       // retention, never above the high watermark
```

### 4.5 Retention and compaction

Retention deletes whole segments from the front, by total size (`retention.bytes`) and by
age (`retention.ms`, judged by the segment's maximum timestamp), never the active segment.
Files are closed before they are renamed or removed and nothing is memory-mapped, which is
what makes this work on Windows where Kafka itself cannot delete a segment.

Compaction (`Log.Compact`) rewrites sealed segments keeping the records a callback
accepts; it is used for the internal `__consumer_offsets` log only, whose batches the
broker writes itself, uncompressed (section 7 has the rule for what may be dropped). Each
segment is replaced by writing a side file, removing the segment's index files, and
renaming the side file over the segment, so no crash can pair an old index with a new
segment; a test stops the disk after every single operation of a pass and reopens.
Compaction of arbitrary topics would need the broker to decompress client batches; it is
a stretch goal and would bring in the first third-party dependency (for snappy, lz4 and
zstd).

Consequence of never decompressing, stated here because it is a real difference from
Kafka: for a *compressed* batch the broker validates the header and CRC but not the
records inside, and a timestamp lookup that lands inside a compressed batch resolves to
that batch's first offset instead of the exact record.

## 5. Metadata

Status: implemented; replicated since M3 (section 6.5).

Cluster metadata (topics, their ids, partition counts, configs; in M3 replica assignments
and node registrations; in M2 producer-id blocks) is a state machine fed by a log of
commands. The commands are records in an ordinary log (`<data>/metadata/`), encoded with
generated codecs. A change is *proposed* (appended), and takes effect only when it is
*committed and applied*; the request that asked for it is completed by the apply step
(2.5). On restart the log is replayed to rebuild the image. In M3 this log becomes a Raft
group and "committed" becomes "committed by a quorum". Snapshots of the image, so the log
can be trimmed, are M3 work.

Topics are identified by a 16-byte id generated at creation, as in Kafka; names map to
ids. Partition directories are named by id, so deleting a topic and recreating one with
the same name cannot confuse old data with new.

