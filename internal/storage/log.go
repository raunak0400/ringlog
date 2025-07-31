package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/raunak0400/ringlog/internal/record"
)

// Config holds a log's tunables. The zero value is not usable; start from
// DefaultConfig.
type Config struct {
	SegmentBytes       int64 // roll to a new segment before the active one would exceed this
	IndexIntervalBytes int   // add an index entry after this many bytes of batches
	RetentionBytes     int64 // delete old segments while the log is larger than this; -1 = no limit
	RetentionMs        int64 // delete segments whose newest record is older than this; -1 = no limit
	MaxBatchBytes      int   // recovery treats a larger length field as garbage
	Compacted          bool  // offsets may have gaps (a compacted log, M2); otherwise they are contiguous

	// TestSkipCRC disables checksum validation during recovery. It exists only as
	// the planted bug that shows the recovery test can fail (COMMON rule: every
	// checker needs a negative control). Nothing outside tests sets it.
	TestSkipCRC bool
}

// DefaultConfig returns the defaults: 256 MiB segments (Kafka uses 1 GiB; a smaller
// active segment bounds the recovery scan after a crash), an index entry every
// 4 KiB, seven days of retention by time and none by size.
func DefaultConfig() Config {
	return Config{
		SegmentBytes:       256 << 20,
		IndexIntervalBytes: 4096,
		RetentionBytes:     -1,
		RetentionMs:        7 * 24 * 3600 * 1000,
		MaxBatchBytes:      64 << 20,
	}
}

// Errors returned by Log methods.
var (
	ErrOutOfRange     = errors.New("storage: offset out of range")
	ErrCorruptSegment = errors.New("storage: corruption in a sealed segment")
	ErrNotBoundary    = errors.New("storage: offset is not a batch boundary")
	ErrEpoch          = errors.New("storage: epoch must increase")
	ErrFailed         = errors.New("storage: log has failed and is closed to writes")
)

// EpochEntry says that leader epoch Epoch begins at offset Start. The epoch table
// is the list of these, increasing in both fields. An entry may be zero-width (the
// next entry has the same Start): that is how a leader that appended nothing in
// its term is still recorded, which Raft needs (DESIGN.md 6.1).
type EpochEntry struct {
	Epoch int32
	Start int64
}

const (
	logSuffix      = ".log"
	indexSuffix    = ".index"
	timeSuffix     = ".timeindex"
	epochsFile     = "epochs"
	cleanMarker    = "clean-shutdown"
	truncateMarker = "truncating"
	indexEntry     = 8  // relative offset u32, position u32
	timeEntry      = 12 // timestamp i64, relative offset u32
	scanChunk      = 1 << 20
	noTimestamp    = int64(-1)
	segNameWidth   = 20
)

type offsetIndexEntry struct {
	rel uint32 // last offset of a batch, relative to the segment base
	pos uint32 // byte position at which that batch starts
}

type timeIndexEntry struct {
	ts  int64  // largest timestamp in the segment up to and including this batch
	rel uint32 // last offset (relative) of the batch holding that timestamp
}

// segment is one <base>.log file with its two sparse indexes.
type segment struct {
	base       int64
	file       File
	size       int64 // bytes of valid batches
	next       int64 // offset after the last batch (== base when empty)
	index      []offsetIndexEntry
	times      []timeIndexEntry
	maxTs      int64 // largest batch MaxTimestamp, noTimestamp when empty
	maxTsRel   uint32
	sinceIndex int // bytes appended since the last index entry
	indexDirty bool
}

// Log is a partition's log: a sequence of segments, the last of which is active.
// It is not safe for concurrent use; the core is single-threaded.
type Log struct {
	fs     FS
	dir    string
	cfg    Config
	segs   []*segment
	epochs []EpochEntry
	end    int64 // log end offset: the offset the next batch will get
	synced int64 // every offset below this is synced to disk
	failed error
	// epochsIntact is false while Open works without a trustworthy epoch table.
	epochsIntact bool
	// Recovered describes what Open had to do; the broker logs it.
	Recovered RecoveryInfo
}

// RecoveryInfo reports what Open found.
type RecoveryInfo struct {
	Clean          bool  // the previous shutdown was clean; no scan was needed
	TruncatedBytes int64 // bytes cut from the active segment's tail
	ScannedBytes   int64
	EpochsRebuilt  bool // the epoch table was missing or damaged and was rebuilt from the batches
}

func segName(base int64, suffix string) string {
	s := strconv.FormatInt(base, 10)
	return strings.Repeat("0", segNameWidth-len(s)) + s + suffix
}

func (l *Log) path(name string) string { return l.dir + "/" + name }

// Start is the log start offset: the first offset still present.
func (l *Log) Start() int64 { return l.segs[0].base }

// End is the log end offset: one past the last offset written.
func (l *Log) End() int64 { return l.end }

// Synced is the offset below which everything has been synced to disk.
func (l *Log) Synced() int64 { return l.synced }

// Size is the total bytes of batches held.
func (l *Log) Size() int64 {
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// Segments is the number of segment files.
func (l *Log) Segments() int { return len(l.segs) }

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

func (l *Log) fail(err error) error {
	if l.failed == nil {
		l.failed = fmt.Errorf("%w: %v", ErrFailed, err)
	}
	return l.failed
}

// ---------------------------------------------------------------- append

// Append writes one validated batch at the log end, stamping it with the next
// offset and the current leader epoch (both outside the batch checksum). It returns
// the first and last offsets assigned. The batch is not durable until Sync.
//
// An epoch must have been started: every batch in the log carries the epoch the
// epoch table gives for its offset (invariant I7), which is what lets recovery
// cross-check the one header field no checksum covers.
func (l *Log) Append(batch []byte) (base, last int64, err error) {
	h, err := record.ParseHeader(batch)
	if err != nil || h.Size() != len(batch) {
		return 0, 0, fmt.Errorf("storage: append of a malformed batch: %v", err)
	}
	if len(l.epochs) == 0 {
		return 0, 0, fmt.Errorf("%w: append before any epoch was started", ErrEpoch)
	}
	record.SetBaseOffset(batch, l.end)
	record.SetLeaderEpoch(batch, l.LastEpoch())
	h.BaseOffset = l.end
	if err := l.appendBatch(batch, h); err != nil {
		return 0, 0, err
	}
	return h.BaseOffset, h.LastOffset(), nil
}

// AppendAt writes a batch whose offset and epoch were assigned elsewhere (a
// follower replicating its leader's log, M3). The batch must start exactly at the
// log end and carry the log's current epoch; the caller starts a new epoch first
// when the leader's epoch has moved on.
func (l *Log) AppendAt(batch []byte) error {
	h, err := record.ParseHeader(batch)
	if err != nil || h.Size() != len(batch) {
		return fmt.Errorf("storage: append of a malformed batch: %v", err)
	}
	if h.BaseOffset != l.end {
		return fmt.Errorf("%w: batch starts at %d, log ends at %d", ErrOutOfRange, h.BaseOffset, l.end)
	}
	if len(l.epochs) == 0 || h.LeaderEpoch != l.LastEpoch() {
		return fmt.Errorf("%w: batch has epoch %d, log is in epoch %d", ErrEpoch, h.LeaderEpoch, l.LastEpoch())
	}
	return l.appendBatch(batch, h)
}

func (l *Log) appendBatch(batch []byte, h record.Header) error {
	if l.failed != nil {
		return l.failed
	}
	if a := l.active(); a.size > 0 && a.size+int64(len(batch)) > l.cfg.SegmentBytes {
		if err := l.roll(); err != nil {
			return l.fail(err)
		}
	}
	a := l.active()
	if _, err := a.file.WriteAt(batch, a.size); err != nil {
		return l.fail(err)
	}
	a.note(h, a.size, l.cfg.IndexIntervalBytes)
	l.end = h.NextOffset()
	return nil
}

// note updates a segment's in-memory state for a batch at byte position pos.
func (s *segment) note(h record.Header, pos int64, interval int) {
	// Kafka's convention, which kafka-dump-log checks: an index entry carries the
	// batch's last offset and the position where the batch starts.
	rel := uint32(h.LastOffset() - s.base)
	if h.MaxTimestamp > s.maxTs {
		s.maxTs, s.maxTsRel = h.MaxTimestamp, rel
	}
	if len(s.index) == 0 || s.sinceIndex >= interval {
		s.index = append(s.index, offsetIndexEntry{rel, uint32(pos)})
		if len(s.times) == 0 || s.maxTs > s.times[len(s.times)-1].ts {
			s.times = append(s.times, timeIndexEntry{s.maxTs, s.maxTsRel})
		}
		s.sinceIndex = 0
		s.indexDirty = true
	}
	s.sinceIndex += h.Size()
	s.size = pos + int64(h.Size())
	s.next = h.NextOffset()
}

// roll seals the active segment (syncing it and writing its indexes) and starts a
// new one at the log end. Invariant I3: only the last segment can hold unsynced bytes.
func (l *Log) roll() error {
	if err := l.sealActive(); err != nil {
		return err
	}
	s, err := l.newSegment(l.end)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, s)
	return l.fs.SyncDir(l.dir)
}

func (l *Log) newSegment(base int64) (*segment, error) {
	f, err := l.fs.Open(l.path(segName(base, logSuffix)), true)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(0); err != nil {
		f.Close()
		return nil, err
	}
	return &segment{base: base, file: f, next: base, maxTs: noTimestamp}, nil
}

func (l *Log) sealActive() error {
	a := l.active()
	if err := a.file.Sync(); err != nil {
		return err
	}
	l.synced = l.end
	return l.writeIndexes(a)
}

// writeIndexes stores a segment's index files in Kafka's own formats, so that
// Kafka's kafka-dump-log can check them.
func (l *Log) writeIndexes(s *segment) error {
	if !s.indexDirty {
		return nil
	}
	idx := make([]byte, 0, len(s.index)*indexEntry)
	for _, e := range s.index {
		idx = binary.BigEndian.AppendUint32(idx, e.rel)
		idx = binary.BigEndian.AppendUint32(idx, e.pos)
	}
	tix := make([]byte, 0, len(s.times)*timeEntry)
	for _, e := range s.times {
		tix = binary.BigEndian.AppendUint64(tix, uint64(e.ts))
		tix = binary.BigEndian.AppendUint32(tix, e.rel)
	}
	for _, w := range []struct {
		suffix string
		data   []byte
	}{{indexSuffix, idx}, {timeSuffix, tix}} {
		f, err := l.fs.Open(l.path(segName(s.base, w.suffix)), true)
		if err != nil {
			return err
		}
		if err = f.Truncate(0); err == nil {
			_, err = f.WriteAt(w.data, 0)
		}
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	s.indexDirty = false
	return nil
}

// Sync makes every batch appended so far durable. One call covers any number of
// appends: this is the group commit point (DESIGN.md 2.4).
func (l *Log) Sync() error {
	if l.failed != nil {
		return l.failed
	}
	if l.synced == l.end {
		return nil
	}
	if err := l.active().file.Sync(); err != nil {
		return l.fail(err)
	}
	l.synced = l.end
	return nil
}

// ---------------------------------------------------------------- read

// segmentFor returns the index of the segment that holds offset, or would.
func (l *Log) segmentFor(offset int64) int {
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > offset }) - 1
	return max(i, 0)
}

// seek returns the byte position of the first batch in s whose last offset is at
// or after offset (s.size if there is none). The sparse index gives the start of a
// batch that ends at or before offset; batch headers are walked from there.
func (l *Log) seek(s *segment, offset int64) (int64, error) {
	pos := int64(0)
	if offset > s.base {
		rel := uint32(min(offset-s.base, int64(^uint32(0))))
		i := sort.Search(len(s.index), func(i int) bool { return s.index[i].rel > rel }) - 1
		if i >= 0 {
			pos = int64(s.index[i].pos)
		}
	}
	var hdr [record.HeaderSize]byte
	for pos < s.size {
		if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
			return 0, err
		}
		h, err := record.ParseHeader(hdr[:])
		if err != nil {
			return 0, fmt.Errorf("storage: bad batch header at %d in segment %d: %v", pos, s.base, err)
		}
		if h.LastOffset() >= offset {
			return pos, nil
		}
		pos += int64(h.Size())
	}
	return s.size, nil
}

// Read returns whole batches starting with the one that contains offset, up to
// about maxBytes and never including a batch that reaches upTo or beyond (callers
// pass the high watermark). At least one batch is returned if one is available,
// even if it is larger than maxBytes, so a consumer can always make progress. A
// nil result means there is nothing to read below upTo.
func (l *Log) Read(offset int64, maxBytes int, upTo int64) ([]byte, error) {
	if offset < l.Start() || offset > l.end {
		return nil, ErrOutOfRange
	}
	upTo = min(upTo, l.end)
	if offset >= upTo {
		return nil, nil
	}
	for i := l.segmentFor(offset); i < len(l.segs); i++ {
		s := l.segs[i]
		if offset >= s.next {
			continue // offset is at this segment's end: the data is in the next one
		}
		pos, err := l.seek(s, offset)
		if err != nil {
			return nil, err
		}
		if pos >= s.size {
			continue // a compacted segment may hold nothing at or after offset
		}
		want := int64(max(maxBytes, record.HeaderSize))
		buf := make([]byte, min(want, s.size-pos))
		if _, err := s.file.ReadAt(buf, pos); err != nil {
			return nil, err
		}
		// Keep whole batches that end below upTo.
		n := 0
		for n+record.HeaderSize <= len(buf) {
			h, err := record.ParseHeader(buf[n:])
			if err != nil {
				return nil, fmt.Errorf("storage: bad batch header at %d in segment %d: %v", pos+int64(n), s.base, err)
			}
			if h.LastOffset() >= upTo {
				break
			}
			if n+h.Size() > len(buf) {
				if n == 0 {
					// The first batch alone exceeds maxBytes: return it whole.
					whole := make([]byte, h.Size())
					if _, err := s.file.ReadAt(whole, pos); err != nil {
						return nil, err
					}
					return whole, nil
				}
				break
			}
			n += h.Size()
		}
		if n == 0 {
			return nil, nil
		}
		return buf[:n], nil
	}
	return nil, nil
}

