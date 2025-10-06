package core

import (
	"encoding/binary"
	"encoding/hex"
	"sort"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// Consumer groups: the classic rebalance protocol and committed offsets
// (docs/DESIGN.md 7).
//
// A group is coordinated by the leader of the __consumer_offsets partition its id
// hashes to; with one node that is always this node. Everything durable about a
// group is a record in that partition, in Kafka's own formats (kmsg.OffsetCommitKey
// and friends, generated from Kafka's definitions): committed offsets, and the
// group's generation, members and assignments each time a rebalance completes. A
// request that writes such a record is answered when the record is committed, and
// a committed offset becomes visible to OffsetFetch at that same moment. When a
// node starts (in M3: when it becomes the partition's leader) it rebuilds its
// groups by replaying the partition.
//
// What is not durable is the rebalance in progress: who has rejoined so far and
// which requests are parked. Lose that and the members time out and rejoin.

const offsetsTopicName = "__consumer_offsets"

// Coordinator record types: the int16 Kafka writes in front of a record's key.
const (
	coordOffsetCommit  int16 = 1
	coordGroupMetadata int16 = 2
	// Versions of the value formats written: the newest non-flexible ones.
	offsetCommitValueVersion  int16 = 3
	groupMetadataValueVersion int16 = 3
)

type groupState int8

const (
	groupEmpty      groupState = iota // no members; offsets may remain
	groupPreparing                    // a rebalance is collecting JoinGroup requests
	groupCompleting                   // joined; waiting for the leader's SyncGroup
	groupStable                       // assignments are out; members heartbeat
)

func (s groupState) String() string {
	return [...]string{"Empty", "PreparingRebalance", "CompletingRebalance", "Stable"}[s]
}

type committedOffset struct {
	offset      int64
	leaderEpoch int32
	metadata    string
	timestamp   int64
}

type topicPartition struct {
	topic     string
	partition int32
}

type groupMember struct {
	id                     string
	instanceID             *string
	clientID               string
	sessionMs, rebalanceMs int32
	protocols              []kmsg.JoinGroupRequestProtocol
	assignment             []byte
	timer                  *timer     // session timeout
	joinOp                 *pendingOp // a JoinGroup waiting for the rebalance to complete
	syncOp                 *pendingOp // a SyncGroup waiting for the leader's assignment
	synced                 bool       // has sent SyncGroup for the current generation
}

type group struct {
	id           string
	part         *partition // the __consumer_offsets partition that holds this group
	state        groupState
	generation   int32
	protocolType string
	protocol     string
	leader       string
	members      map[string]*groupMember
	order        []string          // member ids in joining order: the order of everything observable
	pending      map[string]*timer // member ids handed out by MEMBER_ID_REQUIRED and not yet used
	offsets      map[topicPartition]committedOffset
	timer        *timer // the rebalance deadline, or the deadline for SyncGroup
	holdForDelay bool   // an initial rebalance waits out its delay even if everyone has joined
}

type coordinator struct {
	groups   map[string]*group
	creating bool          // metadata leader: the offsets topic has been proposed and not yet applied
	waiting  []func(int16) // requests waiting for the offsets topic to exist
	// When the metadata leader was first and last asked to create the topic.
	firstAsked, askedAt int64
}

// ---------------------------------------------------------------- the offsets topic

// ensureOffsetsTopic runs then once __consumer_offsets exists, creating it through
// the metadata log on first use, as Kafka does.
func (n *Node) ensureOffsetsTopic(then func(code int16)) {
	if n.meta.byName[offsetsTopicName] != nil {
		then(errNone)
		return
	}
	c := &n.coord
	if len(c.waiting) == 0 {
		c.firstAsked = n.now.Mono
	}
	c.waiting = append(c.waiting, then)
	// The metadata leader builds the record; waiters are released when it is
	// applied here (topicOpened), or told to try again if it never is.
	c.askedAt = n.now.Mono
	n.sendIntent(intentOffsetsTopic)
}

// offsetsLogConfig is the log configuration of the offsets topic: compacted,
// never trimmed by retention, in segments small enough to compact often.
func offsetsLogConfig(base storage.Config) storage.Config {
	base.Compacted = true
	base.RetentionBytes, base.RetentionMs = -1, -1
	base.SegmentBytes = min(base.SegmentBytes, 16<<20)
	return base
}

// groupPartition returns the offsets partition a group lives in.
func (n *Node) groupPartition(groupID string) *partition {
	t := n.meta.byName[offsetsTopicName]
	if t == nil || len(t.parts) == 0 {
		return nil
	}
	h := uint32(2166136261) // FNV-1a
	for i := 0; i < len(groupID); i++ {
		h = (h ^ uint32(groupID[i])) * 16777619
	}
	return t.parts[h%uint32(len(t.parts))]
}

func (n *Node) group(id string, create bool) *group {
	if n.coord.groups == nil {
		n.coord.groups = map[string]*group{}
	}
	g := n.coord.groups[id]
	if g == nil && create {
		g = &group{id: id, part: n.groupPartition(id), members: map[string]*groupMember{},
			pending: map[string]*timer{}, offsets: map[topicPartition]committedOffset{}}
		n.coord.groups[id] = g
	}
	if g != nil && g.part == nil {
		g.part = n.groupPartition(id)
	}
	return g
}

func coordKey(recType int16, key kmsg.Message) []byte {
	w := kmsg.Writer{B: binary.BigEndian.AppendUint16(nil, uint16(recType))}
	key.Encode(&w, 0)
	return w.B
}

func coordValue(version int16, value kmsg.Message) []byte {
	w := kmsg.Writer{B: binary.BigEndian.AppendUint16(nil, uint16(version))}
	value.Encode(&w, version)
	return w.B
}

// appendCoordinator appends coordinator records to a group's partition and calls
// done when they are committed (or could not be). Only then is each key's latest
// offset noted, which is what compaction keeps: compaction may drop a durable
// record only in favour of a newer one that is itself durable. (Noting the offset
// at append time lost acknowledged commits in the crash test: the old record was
// compacted away while the new one was still unsynced, and then the node crashed.)
func (n *Node) appendCoordinator(p *partition, recs []record.SimpleRecord, done func(code int16)) {
	if p == nil || p.failed || p.deleted {
		done(errCoordinatorNotAvailable)
		return
	}
	if !p.isLeader() {
		done(errNotCoordinator)
		return
	}
	base, last, err := p.append(record.Build(n.now.Wall, false, recs))
	if err != nil {
		done(errKafkaStorageError)
		return
	}
	p.commitWaits = append(p.commitWaits, commitWait{last, func(code int16) {
		if code == errNone {
			for i, r := range recs {
				p.noteKey(r.Key, base+int64(i))
			}
		}
		done(code)
	}})
}

// noteKey records the latest offset at which a key was written.
func (p *partition) noteKey(key []byte, offset int64) {
	if p.keyLatest == nil {
		p.keyLatest = map[string]int64{}
	}
	p.keyLatest[string(key)] = offset
}

// loadOffsetsPartition rebuilds the groups of one offsets partition by replaying
// it: the last committed offset per (group, topic, partition), and each group's
// last recorded generation, members and assignments.
func (n *Node) loadOffsetsPartition(p *partition) error {
	p.keyLatest = nil
	p.loaded = true
	for from := p.log.Start(); from < p.hw; {
		data, err := p.log.Read(from, 1<<20, p.hw)
		if err != nil {
			return err
		}
		if data == nil {
			break
		}
		for len(data) > 0 {
			h, err := record.ParseHeader(data)
			if err != nil {
				return err
			}
			batch := data[:h.Size()]
			data = data[h.Size():]
			from = h.NextOffset()
			if h.IsControl() || h.Codec() != 0 {
				continue
			}
			err = record.EachRecord(batch, func(r record.Record) bool {
				p.noteKey(r.Key, h.BaseOffset+int64(r.OffsetDelta))
				n.applyCoordinatorRecord(p, r, h.BaseTimestamp+r.TimestampDelta)
				return true
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

