package core

import (
	"container/heap"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// FsyncPolicy says when appended data is made durable and what an
// acknowledgement therefore promises (DESIGN.md 2.4).
type FsyncPolicy int

const (
	// FsyncAlways syncs at the end of every batch of events, before anything
	// appended in that batch is acknowledged. One sync covers every append in the
	// batch: group commit.
	FsyncAlways FsyncPolicy = iota
	// FsyncInterval syncs on a timer. Acknowledgements do not wait for it, so a
	// crash can lose acknowledged records on this node. This is Kafka's default
	// behaviour.
	FsyncInterval
	// FsyncNever leaves syncing to the operating system (segments are still
	// synced when they are sealed).
	FsyncNever
)

// Config configures a Node.
type Config struct {
	NodeID          int32
	AdvertisedHost  string
	AdvertisedPort  int32
	Fsync           FsyncPolicy
	FsyncIntervalMs int64
	// Log holds the defaults for every topic's log; topic configs override them.
	Log               storage.Config
	DefaultPartitions int32
	MaxMessageBytes   int   // largest record batch accepted by Produce
	RetentionCheckMs  int64 // how often retention and offsets compaction run
	// Consumer groups.
	OffsetsPartitions            int32 // partitions of __consumer_offsets, fixed when it is first created
	GroupInitialRebalanceDelayMs int64 // how long a new group waits for more members before its first assignment
	GroupMinSessionMs            int64
	GroupMaxSessionMs            int64
	Seed                         uint64
	// Peers lists every node of the cluster, this one included. Empty (or just
	// this node) means a single-node broker. Every node is a voter of every Raft
	// group, and the list cannot change while the cluster has data.
	Peers []Peer
	// ElectionTimeoutMs is the base election timeout; each timeout is drawn between
	// one and two times this. HeartbeatMs is how often a leader contacts followers.
	ElectionTimeoutMs int64
	HeartbeatMs       int64
	// MaxAppendBytes bounds the record batches in one replication message (at
	// least one batch is always sent).
	MaxAppendBytes int
	// Logf receives diagnostics. It must not feed anything back into the node.
	Logf func(format string, args ...any)
	// OnLeader, if set, is told each time this node becomes the leader of a Raft
	// group (the metadata group has partition -1). Like Logf it only observes; the
	// simulator's checker uses it to see that no term ever has two leaders.
	OnLeader func(topicID [16]byte, partition int32, term int32)

	// TestPlantMapOrder plants a determinism bug: Metadata lists all topics by
	// ranging over a map. It exists only so the determinism test can show it
	// notices (every checker needs a negative control). Nothing else sets it.
	TestPlantMapOrder bool
	// TestPlantNoDedup plants a correctness bug: a retried idempotent batch is
	// appended again instead of being recognised. It is the negative control of
	// the exactly-once checks (and one of the planted bugs gate G3 asks for).
	TestPlantNoDedup bool
	// The replication bugs of gate G3 (docs/DESIGN.md 9), each of which the
	// simulator's checker must catch:
	// TestPlantAckBeforeQuorum answers acks=all once the batch is durable on the
	// leader alone.
	TestPlantAckBeforeQuorum bool
	// TestPlantAckBeforeSync makes a follower acknowledge entries without syncing them.
	TestPlantAckBeforeSync bool
	// TestPlantNoTermCheck removes the term comparison from replication: a node
	// accepts AppendEntries from a leader of an older term, and a leader goes on
	// counting acknowledgements after a newer term has begun.
	TestPlantNoTermCheck bool
	// TestPlantCommitOldTerm counts a quorum's match as committed before the
	// leader's own marker is part of it.
	TestPlantCommitOldTerm bool
	// TestPlantVoteAnyLog grants votes without comparing last positions.
	TestPlantVoteAnyLog bool
	// TestPlantNoReadBarrier answers OffsetFetch from the coordinator's memory
	// without confirming it is still the leader.
	TestPlantNoReadBarrier bool
}

// DefaultConfig returns the defaults the real server starts from.
func DefaultConfig() Config {
	return Config{
		NodeID:            1,
		AdvertisedHost:    "127.0.0.1",
		AdvertisedPort:    9092,
		Fsync:             FsyncAlways,
		FsyncIntervalMs:   1000,
		Log:               storage.DefaultConfig(),
		DefaultPartitions: 1,
		MaxMessageBytes:   1048588, // Kafka's default max.message.bytes
		RetentionCheckMs:  300_000,
		// Kafka's defaults, except the partition count (Kafka: 50), which here costs
		// a directory and an fsync per partition at every start.
		OffsetsPartitions:            8,
		GroupInitialRebalanceDelayMs: 3000,
		GroupMinSessionMs:            6000,
		GroupMaxSessionMs:            1_800_000,
		ElectionTimeoutMs:            1000,
		HeartbeatMs:                  100,
	}
}

// Node is one broker's entire decision-making state.
type Node struct {
	cfg       Config
	fs        storage.FS
	rnd       *Rand
	now       Time
	started   bool
	clusterID string
	boots     uint64  // how many times this node has started: its incarnation
	voters    []int32 // every node's id, sorted; the voters of every group
	quorum    int

	meta     metadata
	metaPart *partition

	out    []Output
	dirty  []*partition // appended to since the last EndBatch, in first-touch order
	timers timerHeap
	seq    uint64
	conns  map[ConnID][]*pendingOp // the requests each connection has parked, oldest first
	pids   pidAllocator
	coord  coordinator

	Stats Stats
	// Failures lists every partition this node has declared failed, with the
	// reason. Tests and the simulator read it: a node refusing to do something
	// unsafe (truncating below its high watermark) shows up here.
	Failures []string
}

// Stats are counters for tests, logs and (M5) metrics. They never influence behaviour.
type Stats struct {
	Requests, Responses    uint64
	BatchesReplicated      uint64 // batches appended as a follower
	Truncations            uint64 // conflicting suffixes removed as a follower
	BatchesAppended        uint64
	BytesAppended          uint64
	Syncs                  uint64
	FetchesParked          uint64
	SegmentsRetentionFreed uint64
}

// New creates a node over a disk. Nothing is read or written until Start.
func New(cfg Config, fs storage.FS) *Node {
	n := &Node{cfg: cfg, fs: fs, rnd: NewRand(cfg.Seed), conns: map[ConnID][]*pendingOp{}}
	for _, p := range cfg.Peers {
		n.voters = append(n.voters, p.ID)
	}
	if len(n.voters) == 0 {
		n.voters = []int32{cfg.NodeID}
	}
	sort.Slice(n.voters, func(i, j int) bool { return n.voters[i] < n.voters[j] })
	n.quorum = len(n.voters)/2 + 1
	if n.cfg.ElectionTimeoutMs <= 0 {
		n.cfg.ElectionTimeoutMs = 1000
	}
	if n.cfg.HeartbeatMs <= 0 {
		n.cfg.HeartbeatMs = 100
	}
	if n.cfg.MaxAppendBytes <= 0 {
		n.cfg.MaxAppendBytes = 1 << 20
	}
	return n
}

// peerAddr returns the client-facing address of a node of the cluster.
func (n *Node) peerAddr(id int32) (string, int32, bool) {
	if id == n.cfg.NodeID && len(n.cfg.Peers) == 0 {
		return n.cfg.AdvertisedHost, n.cfg.AdvertisedPort, true
	}
	for _, p := range n.cfg.Peers {
		if p.ID == id {
			return p.Host, p.Port, true
		}
	}
	return "", -1, false
}

func (n *Node) logf(format string, args ...any) {
	if n.cfg.Logf != nil {
		n.cfg.Logf(format, args...)
	}
}

// ClusterID returns the cluster id (valid after Start).
func (n *Node) ClusterID() string { return n.clusterID }

const nodeFile = "node"

