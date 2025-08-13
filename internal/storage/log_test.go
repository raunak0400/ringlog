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

