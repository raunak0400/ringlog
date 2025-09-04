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

