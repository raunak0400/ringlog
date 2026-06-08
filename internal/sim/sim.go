// Package sim is Ringlog's deterministic cluster simulator (docs/DESIGN.md 9).
//
// It owns N broker cores, N simulated disks, a virtual clock and one seeded
// generator. Every message between nodes, every client request and every timer is
// an event in one queue ordered by (virtual time, sequence number); faults (crashes
// with lost or torn unsynced writes, restarts, partitions, message loss,
// duplication, delay and reordering, slow disks) are drawn from the seed. Simulated
// clients issue the same request values the real server decodes, and a checker
// judges what they saw.
//
// A run is a pure function of (profile, seed). The package is held to the same
// rules as the core by internal/detlint: no goroutines, no clock, no map-order
// dependence. Running many seeds in parallel is the business of the caller.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"sort"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// Profile describes a cluster and what is done to it.
type Profile struct {
	Name       string
	Nodes      int
	RunMs      int64 // virtual length of the phase in which faults happen
	Partitions int32 // partitions of the one data topic
	Producers  int   // every third one is not idempotent and uses acks=1 or acks=all in turn
	Committers int
	// Mean virtual milliseconds between faults of each kind; 0 disables the kind.
	CrashMeanMs     int64
	DownMaxMs       int64 // a crashed node restarts within this long
	MaxDown         int   // how many nodes may be down at once
	Torn            bool  // a crash may leave garbage where an unsynced write was in flight
	PartitionMeanMs int64
	PartitionMaxMs  int64
	SlowMeanMs      int64
	SlowMaxMs       int64
	// A stalled clock: for a while one node's clock stands still (as a suspended
	// virtual machine's does) while it goes on handling what reaches it. Its timers
	// are then late by that much for good. Nothing about safety may depend on it.
	StallMeanMs     int64
	StallMaxMs      int64
	DropPct, DupPct int   // per cent of messages lost or delivered twice
	MaxDelayMs      int64 // each message is delayed between 1 ms and this
}

// Result is the outcome of one run.
type Result struct {
	Profile    string
	Seed       uint64
	Violations []string // each begins with the number of the invariant it breaks (DESIGN.md 9)
	Converged  bool     // after healing, every group had a leader and every replica caught up
	Hash       uint64   // over every event delivered, every output produced and every disk byte at the end
	Stats      Stats
}

// Stats counts what happened in a run.
type Stats struct {
	Events, PeerMessages, Requests             int
	Crashes, Restarts, Partitions, SlowDisks   int
	ClockStalls                                int
	Dropped, Duplicated                        int
	ProduceAcked, RecordsAcked, ProduceUnknown int
	CommitsAcked, OffsetFetches, Fetches       int
	Elections, Truncations                     int
	FinalRecords                               int
	VirtualMs                                  int64
}

// Ops is the number of client operations that completed with a definite answer.
func (s Stats) Ops() int { return s.ProduceAcked + s.CommitsAcked + s.OffsetFetches + s.Fetches }

// Faults is the number of faults injected.
func (s Stats) Faults() int {
	return s.Crashes + s.Partitions + s.SlowDisks + s.ClockStalls + s.Dropped + s.Duplicated
}

const (
	ms          = core.Millisecond
	dataTopic   = "sim-data"
	settleMaxMs = 20_000
)

type eventKind int8

const (
	evTick eventKind = iota
	evPeer
	evRequest
	evConnClosed
	evResponse
	evClient
	evFault
	evCheckpoint
	evWake
)

type event struct {
	at     int64
	seq    uint64
	kind   eventKind
	node   int // index of the node concerned
	inc    int // its incarnation when the event was scheduled (ticks)
	from   int32
	data   []byte        // an encoded peer message
	req    *core.Request // a client request
	conn   core.ConnID
	client int
	corr   int32
	body   kmsg.Message // a response
	token  int          // client timers: stale ones are ignored
	fault  int8
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
