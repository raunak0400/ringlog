# Ringlog

**Author:** Raunak Kumar Jha ([@raunak0400](https://github.com/raunak0400))

A message broker written from scratch in Go that speaks Kafka's wire protocol, built
around a deterministic, event-driven core. Unmodified Kafka clients and Apache Kafka's own
command-line tools are the judge of whether it works. Scope: the generated codec covers
all 203 of Kafka's message definitions, and the broker serves 22 API keys
([`protocol/SUPPORTED.md`](protocol/SUPPORTED.md)): produce, fetch, classic consumer
groups and topic administration. No transactions, no fetch sessions.

**How this was built.** Ringlog was built by its owner directing AI coding agents
(Anthropic's Claude, through Claude Code; the commits say so); the code was not typed by
hand. What stands behind it is outside verification, not trust in
the author: every client test must pass against real Apache Kafka before it counts
against Ringlog; the wire codec is generated from Apache Kafka's own message
definitions and checked against bytes recorded from real clients talking to real Kafka;
Kafka's own `kafka-dump-log` reads the files Ringlog writes; and each correctness
checker (codec round trip, storage recovery, crash durability, determinism, exactly-once
produce, committed offsets) has a deliberately broken variant that it is shown to catch.

**Status: all five milestones built.** A broker that runs alone or as a cluster: every
partition and the cluster's metadata are replicated with Raft, a produce with `acks=all`
is answered once a quorum holds it durably, and clients fail over by themselves when a
leader dies. Idempotent produce, long-poll fetch, consumer groups with durable committed
offsets, topic create, describe and delete, offset lookup. A deterministic simulator runs
whole clusters under injected faults, with a checker and planted bugs, and runs in the
browser too. A single node has been measured against a single Apache Kafka node with
Kafka's own performance tools. Prometheus metrics, health and readiness endpoints, a web
console, a container image, a compose file and Kubernetes manifests, each exercised in
Linux CI (a rolling restart on a single-node kind cluster, not a production Kubernetes
cluster; the job's first run stalled acknowledgements for over a minute, a peer-link bug
since found and fixed: see [Limits](#limits-stated-plainly)). The broker advertises only
what it implements, so a client finds out in the handshake.

## Live demo

**[raunak0400.github.io/ringlog](https://raunak0400.github.io/ringlog/)**
runs the cluster simulator in your browser: the same Go code as `internal/sim`, built for
WebAssembly and run in a Web Worker, not a recording; `.github/workflows/pages.yml`
builds and deploys it. Locally, after `scripts/wasm.sh`:
`web/tools/assemble.sh .data/site && node web/test/serve.mjs .data/site`, then open
`http://127.0.0.1:8137/ringlog/` (the server mimics Pages, prefix included).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/demo-desktop-dark.jpg">
  <img alt="The demo page: three brokers drawn as tree cross-sections, with messages in flight between them, a timeline and the fault controls" src="docs/img/demo-desktop-light.jpg" width="720">
</picture>

Pull a broker's plug, drag a broker away to cut its links, stall a clock, slow a disk, or
add loss, duplicates and delay; plant one of the simulator's bugs and press **Finish and
judge**. Four guided scenarios each plant a bug (or none) and break the cluster at set
moments, and each flag the verdict lists (a few per broken invariant) has a button that
rewinds the cluster to that moment. The address bar
carries the seed, the planted bug and every input, so a copied link replays the same run,
and the hash shown is the one `cmd/simreplay` prints for the same inputs natively.
`scripts/web-e2e.sh` checks that in a headless browser: it plays each scenario and a
script of manual clicks through the page, replays each exported run natively, and
requires the same hash and verdict (`reports/web-e2e.json`).

<img alt="A caught violation: the planted ack-before-quorum bug breaks three invariants, and each flag has a button that rewinds the cluster to that moment" src="docs/img/demo-caught.jpg" width="720">

## Quickstart (about a minute)

Needs Go 1.27.4 or newer (the version in `go.mod`). Nothing else: the broker has no dependencies outside the standard
library.

<!-- quickstart: terminal -->
```sh
go build -o ringlog ./cmd/ringlog
./ringlog start --listen 127.0.0.1:9092 --admin 127.0.0.1:9644 --data ./ringlog-data
```

The web console is at http://127.0.0.1:9644/ (topics, partition leaders and replicas,
high watermarks, consumer groups and their lag, a live tail and a produce form), with
Prometheus metrics at `/metrics` and health and readiness at `/healthz` and `/readyz`.
Then, from another terminal, with any Kafka client or with Kafka's own tools (the
`bin/` directory of an Apache Kafka download):

<!-- quickstart: run -->
```sh
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo --partitions 3
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic demo
echo "hello ringlog" | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic demo
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic demo \
    --group demo-group --from-beginning --max-messages 1
kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group demo-group
```

A three-node cluster is the same binary started three times with the same `--cluster`
list (each entry is `id=client-address/peer-address`). Stop the single broker first
(Ctrl-C), then:

<!-- quickstart: stop -->
<!-- quickstart: run -->
```sh
C="1=127.0.0.1:9092/127.0.0.1:9192,2=127.0.0.1:9093/127.0.0.1:9193,3=127.0.0.1:9094/127.0.0.1:9194"
./ringlog start --node-id 1 --listen 127.0.0.1:9092 --cluster "$C" --admin 127.0.0.1:9644 --data ./data-1 &
./ringlog start --node-id 2 --listen 127.0.0.1:9093 --cluster "$C" --admin 127.0.0.1:9645 --data ./data-2 &
./ringlog start --node-id 3 --listen 127.0.0.1:9094 --cluster "$C" --admin 127.0.0.1:9646 --data ./data-3 &
until ./ringlog probe http://127.0.0.1:9644/readyz 2>/dev/null; do sleep 1; done
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo3 --partitions 3 --replication-factor 3
kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --describe --topic demo3
```

Kill any one of the three and clients carry on; start it again and it catches up. The
console of any node shows every partition's leader and replicas.

`ringlog start --help` lists every option; `ringlog api-versions` prints what it
serves. `scripts/quickstart.sh` runs the commands of this section, taken from this file,
and a CI job runs it on every push.

### In containers

```sh
docker build -t ringlog:dev .
docker run --rm -p 9092:9092 -p 9644:9644 ringlog:dev           # one node
docker compose -f deploy/compose.yaml up -d --wait                 # three nodes
kubectl apply -f deploy/k8s/ringlog.yaml                         # three pods (StatefulSet)
```

The image is one static binary on a distroless base, running as an unprivileged user.
In the compose file and on Kubernetes the brokers advertise their service names, so
clients run inside the same network (as the CI jobs' test client does). Kubernetes
derives each node's id from its pod's ordinal; readiness (`/readyz`) means every Raft
group on the node has a known leader, which is what a rolling restart waits for.

