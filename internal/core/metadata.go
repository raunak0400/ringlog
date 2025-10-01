package core

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// Cluster metadata is a state machine fed by a log of records (DESIGN.md 5). A
// change is proposed by appending a record to the metadata log and takes effect
// only when that record is committed and applied here; the request that asked for
// the change is answered by the apply step. On start-up the log is replayed.

// Metadata record types. The record key is the type as an int16; the value is an
// int16 version followed by the message generated from protocol/internal.
const (
	recTopicCreated int16 = 1
	recTopicDeleted int16 = 2
	recProducerIDs  int16 = 3
	recCluster      int16 = 4
)

type topic struct {
	name     string
	id       [16]byte
	parts    []*partition
	configs  []kmsg.MetaTopicCreatedMetaTopicConfig // overrides, sorted by name
	logCfg   storage.Config
	numPart  int32
	internal bool // __consumer_offsets: written only by the broker
}

type metadata struct {
	topics  []*topic // in creation order: the order of everything observable
	byName  map[string]*topic
	byID    map[[16]byte]*topic
	applied int64 // the next metadata-log offset to apply
	waiting []metaWait
	// proposedIDs holds topic ids handed out but not yet applied, so two creations
	// in flight cannot share one.
	proposedIDs map[[16]byte]bool
	// nextProducerID is the first producer id no block has claimed yet.
	nextProducerID int64
	// Leader only: the end of the producer-id blocks proposed and not yet applied,
	// and whether a cluster-id record is in flight.
	proposedPIDs     int64
	proposingCluster bool
	// deletedDirs collects, during start-up replay, the directories of topics the
	// log says were deleted; they are removed once replay is done.
	deletedDirs []string
}

// metaWait is a proposal whose requester is waiting for the outcome.
type metaWait struct {
	offset int64
	done   func(code int16)
}

const metadataDir = "metadata"

func (n *Node) startMetadata() error {
	n.meta = metadata{byName: map[string]*topic{}, byID: map[[16]byte]*topic{}, proposedIDs: map[[16]byte]bool{}}
	cfg := n.cfg.Log
	cfg.RetentionBytes, cfg.RetentionMs = -1, -1 // the metadata log is never trimmed by retention
	p, err := n.openPartition(nil, 0, metadataDir, cfg)
	if err != nil {
		return fmt.Errorf("metadata log: %w", err)
	}
	n.metaPart = p
	// Phase 1: rebuild the image from the whole log without touching partition data.
	if err := n.applyUpTo(p.hw, false); err != nil {
		return err
	}
	// Phase 2: open the logs of the topics that survive.
	live := map[string]bool{}
	for _, t := range n.meta.topics {
		if err := n.openTopic(t, live); err != nil {
			return err
		}
	}
	// Phase 3: remove what a crash left behind. With one voter the image is
	// complete (the whole log is committed), so any directory it does not name is
	// an orphan: a deletion that was interrupted, or a topic whose record was never
	// made durable. With more voters the image may be stale, and a directory it
	// does not name may hold replicated data this node has acknowledged; only the
	// directories of topics the log says were deleted are removed (DESIGN.md 6.3).
	if len(n.voters) == 1 {
		names, err := n.fs.ReadDir("topics")
		if err != nil {
			return err
		}
		for _, name := range names {
			if !live["topics/"+name] {
				n.logf("removing orphaned partition directory topics/%s", name)
				if err := n.fs.RemoveAll("topics/" + name); err != nil {
					return err
				}
			}
		}
	} else {
		for _, dir := range n.meta.deletedDirs {
			if !live[dir] {
				if err := n.fs.RemoveAll(dir); err != nil {
					return err
				}
			}
		}
		if err := n.fs.SyncDir("topics"); err != nil {
			return err
		}
	}
	n.meta.deletedDirs = nil
	p.onCommit = func() {
		if err := n.applyUpTo(p.hw, true); err != nil {
			p.fail(err)
		}
	}
	if len(n.voters) == 1 {
		// Phase 4, one voter: this node is the coordinator of every group. Rebuild
		// them from the offsets topic, and name the cluster if it has no name yet.
		if t := n.meta.byName[offsetsTopicName]; t != nil {
			for _, op := range t.parts {
				if err := n.loadOffsetsPartition(op); err != nil {
					return fmt.Errorf("loading %s-%d: %w", offsetsTopicName, op.index, err)
				}
			}
		}
		n.proposeClusterID()
	}
	return nil
}

func (n *Node) openTopic(t *topic, live map[string]bool) error {
	t.parts = make([]*partition, t.numPart)
	for i := range t.parts {
		dir := partitionDir(t.id, int32(i))
		p, err := n.openPartition(t, int32(i), dir, t.logCfg)
		if err != nil {
			return fmt.Errorf("topic %s partition %d: %w", t.name, i, err)
		}
		t.parts[i] = p
		if live != nil {
			live[dir] = true
		}
	}
	return nil
}

// propose appends a metadata record. done is called with the outcome once the
// record has been committed and applied (or the append failed).
func (n *Node) propose(recType int16, msg kmsg.Message, done func(code int16)) {
	var w kmsg.Writer
	w.Int16(0) // record version
	msg.Encode(&w, 0)
	key := binary.BigEndian.AppendUint16(nil, uint16(recType))
	batch := record.Build(n.now.Wall, false, []record.SimpleRecord{{Key: key, Value: w.B}})
	if n.metaPart.failed {
		done(errKafkaStorageError)
		return
	}
	if !n.metaPart.isLeader() {
		done(errNotController)
		return
	}
	base, _, err := n.metaPart.append(batch)
	if err != nil {
		done(errKafkaStorageError)
		return
	}
	n.meta.waiting = append(n.meta.waiting, metaWait{base, done})
}

// applyUpTo applies every metadata record below upTo that has not been applied.
// live is false during start-up replay, when partition data is not touched.
func (n *Node) applyUpTo(upTo int64, live bool) error {
	m := &n.meta
	for m.applied < upTo {
		data, err := n.metaPart.log.Read(m.applied, 1<<20, upTo)
		if err != nil {
			return fmt.Errorf("reading metadata log at %d: %w", m.applied, err)
		}
		if data == nil {
			return fmt.Errorf("metadata log has nothing at offset %d below %d", m.applied, upTo)
		}
		for len(data) > 0 {
			h, err := record.ParseHeader(data)
			if err != nil {
				return fmt.Errorf("metadata log: %w", err)
			}
			batch := data[:h.Size()]
			data = data[h.Size():]
			err = record.EachRecord(batch, func(r record.Record) bool {
				offset := h.BaseOffset + int64(r.OffsetDelta)
				code := n.applyRecord(r, live)
				for len(m.waiting) > 0 && m.waiting[0].offset <= offset {
					w := m.waiting[0]
					m.waiting = m.waiting[1:]
					if w.offset == offset {
						w.done(code)
					}
				}
				return true
			})
			if err != nil {
				return fmt.Errorf("metadata log batch at %d: %w", h.BaseOffset, err)
			}
			m.applied = h.NextOffset()
		}
	}
	return nil
}

