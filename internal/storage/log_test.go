package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
)

// batchOf builds a batch of n records whose timestamps are ts, ts+1, ...
func batchOf(n int, ts int64, fill byte, valueLen int) []byte {
	recs := make([]record.SimpleRecord, n)
	for i := range recs {
		recs[i] = record.SimpleRecord{Key: []byte(fmt.Sprintf("k%d", i)), Value: bytes.Repeat([]byte{fill}, valueLen), TimestampDelta: int64(i)}
	}
	return record.Build(ts, false, recs)
}

func smallConfig() Config {
	c := DefaultConfig()
	c.SegmentBytes = 2000
	c.IndexIntervalBytes = 300
	return c
}

func mustOpen(t *testing.T, fs FS, cfg Config) *Log {
	t.Helper()
	l, err := Open(fs, "p", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if l.LastEpoch() < 0 && !noEpoch {
		if err := l.StartEpoch(0); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

// noEpoch stops mustOpen from starting epoch 0 on a new log (the epoch-table test
// wants to start from an empty table).
var noEpoch bool

// readAll returns every batch in [l.Start(), upTo) by repeated Read calls.
func readAll(t *testing.T, l *Log, upTo int64, maxBytes int) [][]byte {
	t.Helper()
	var out [][]byte
	off := l.Start()
	for off < upTo {
		b, err := l.Read(off, maxBytes, upTo)
		if err != nil {
			t.Fatalf("Read(%d): %v", off, err)
		}
		if b == nil {
			break
		}
		for len(b) > 0 {
			h, err := record.ParseHeader(b)
			if err != nil {
				t.Fatalf("Read(%d) returned a partial batch: %v", off, err)
			}
			out = append(out, b[:h.Size()])
			off = h.NextOffset()
			b = b[h.Size():]
		}
	}
	return out
}

func TestAppendReadRollReopen(t *testing.T) {
	for _, fsName := range []string{"mem", "os"} {
		t.Run(fsName, func(t *testing.T) {
			var fs FS = NewMemFS()
			if fsName == "os" {
				fs = OSFS{Root: t.TempDir()}
			}
			l := mustOpen(t, fs, smallConfig())
			var want [][]byte
			next := int64(0)
			for i := 0; i < 60; i++ {
				b := batchOf(1+i%4, int64(1000+i*10), byte(i), 40+i)
				base, last, err := l.Append(b)
				if err != nil {
					t.Fatal(err)
				}
				if base != next || last != next+int64(i%4) {
					t.Fatalf("batch %d got offsets %d..%d, want base %d", i, base, last, next)
				}
				next = last + 1
				want = append(want, b)
			}
			if l.Segments() < 4 {
				t.Fatalf("expected several segments, have %d", l.Segments())
			}
			if l.Synced() >= l.End() {
				t.Fatal("unsynced appends reported durable")
			}
			check := func(l *Log) {
				t.Helper()
				for _, maxBytes := range []int{1, 500, 1 << 20} {
					got := readAll(t, l, l.End(), maxBytes)
					if len(got) != len(want) {
						t.Fatalf("maxBytes=%d: read %d batches, want %d", maxBytes, len(got), len(want))
					}
					for i := range want {
						if !bytes.Equal(got[i], want[i]) {
							t.Fatalf("batch %d differs", i)
						}
						if _, err := record.Validate(got[i]); err != nil {
							t.Fatalf("batch %d: %v", i, err)
						}
					}
				}
				// Reading from the middle of a batch returns that batch.
				for off := l.Start(); off < l.End(); off++ {
					b, err := l.Read(off, 1, l.End())
					h, perr := record.ParseHeader(b)
					if err != nil || perr != nil || h.BaseOffset > off || h.LastOffset() < off {
						t.Fatalf("Read(%d) -> batch %d..%d, err %v %v", off, h.BaseOffset, h.LastOffset(), err, perr)
					}
				}
			}
			check(l)
			// Nothing is served at or above the bound (the high watermark).
			if b, _ := l.Read(0, 1<<20, 5); len(b) > 0 {
				for len(b) > 0 {
					h, _ := record.ParseHeader(b)
					if h.LastOffset() >= 5 {
						t.Fatalf("Read crossed the bound: batch ends at %d", h.LastOffset())
					}
					b = b[h.Size():]
				}
			}
			if _, err := l.Read(l.End()+1, 10, l.End()); !errors.Is(err, ErrOutOfRange) {
				t.Fatalf("read past the end: %v", err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l = mustOpen(t, fs, smallConfig())
			if !l.Recovered.Clean || l.End() != next || l.Synced() != next {
				t.Fatalf("clean reopen: %+v end=%d durable=%d want %d", l.Recovered, l.End(), l.Synced(), next)
			}
			check(l)
			l.Abandon()
			l = mustOpen(t, fs, smallConfig()) // no marker now: full scan of the active segment
			if l.Recovered.Clean || l.End() != next {
				t.Fatalf("unclean reopen: %+v end=%d", l.Recovered, l.End())
			}
			check(l)
			l.Close()
		})
	}
}

func TestOffsetForTimestamp(t *testing.T) {
	l := mustOpen(t, NewMemFS(), smallConfig())
	// 40 batches of 5 records; record i (global) has timestamp 10_000 + 100*i.
	for b := 0; b < 40; b++ {
		recs := make([]record.SimpleRecord, 5)
		for i := range recs {
			recs[i] = record.SimpleRecord{Value: bytes.Repeat([]byte{1}, 60), TimestampDelta: int64(100 * i)}
		}
		if _, _, err := l.Append(record.Build(int64(10_000+500*b), false, recs)); err != nil {
			t.Fatal(err)
		}
	}
	for i := int64(0); i < 200; i += 7 {
		for _, delta := range []int64{0, -1, -99} { // exact hit, and just after the previous record
			off, ts, found, err := l.OffsetForTimestamp(10_000+100*i+delta, l.End())
			if err != nil || !found || off != i || ts != 10_000+100*i {
				t.Fatalf("timestamp of record %d (delta %d): got offset %d ts %d found %v err %v", i, delta, off, ts, found, err)
			}
		}
	}
	if _, _, found, _ := l.OffsetForTimestamp(10_000+100*200, l.End()); found {
		t.Fatal("found an offset for a timestamp after the last record")
	}
	if off, _, found, _ := l.OffsetForTimestamp(0, l.End()); !found || off != 0 {
		t.Fatalf("timestamp before the first record: %d %v", off, found)
	}
	// The bound hides what is above it.
	if _, _, found, _ := l.OffsetForTimestamp(10_000+100*150, 100); found {
		t.Fatal("lookup crossed the high watermark")
	}
	if ts, off, found, err := l.MaxTimestamp(); err != nil || !found || ts != 10_000+100*199 || off != 199 {
		t.Fatalf("MaxTimestamp: %d %d %v %v", ts, off, found, err)
	}
}

