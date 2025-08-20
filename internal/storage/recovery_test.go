package storage

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/testreport"
)

// This file is the storage-recovery part of gate G3. A trial writes a random
// sequence of batches (some synced, some not), damages the log's tail in one of
// several ways, reopens the log, and checks the recovery claim of DESIGN.md 4.3:
//
//	R1  every batch that was fully written and synced is still there, byte for byte;
//	R2  what is there is exactly a prefix of what was written: nothing invalid,
//	    nothing reordered, nothing invented;
//	R3  the log end is the end of that prefix, the epoch table does not point past it,
//	    and every offset can be looked up;
//	R4  the log accepts appends again, and a clean close and reopen keeps everything.
//
// The planted bug (Config.TestSkipCRC: recovery stops checking checksums) must make
// the same checks fail, or they prove nothing.

type damage int

const (
	damageCrash     damage = iota // MemFS only: lose a random part of the unsynced writes
	damageTornCrash               // MemFS only: as above, plus garbage where a write was in flight
	damageTruncate                // cut the active segment at a random byte at or after the synced point
	damageCorrupt                 // overwrite random bytes at or after the synced point
	damageGarbage                 // append random bytes after the last batch
	damageZeros                   // append zeros (a preallocated or hole-filled tail)
	numDamage
)

func (d damage) String() string {
	return [...]string{"crash", "torn-crash", "truncate", "corrupt", "append-garbage", "append-zeros"}[d]
}

type pcg struct{ *rand.Rand }

func (p pcg) IntN(n int) int { return p.Rand.IntN(n) }

type trialResult struct {
	violation     string // empty when every check held
	written       int    // batches appended
	synced        int    // of which were synced before the damage
	recovered     int    // batches present after recovery
	corruptedData bool   // the damage changed bytes inside a written, unsynced batch
}

// modifyFile rewrites a file's contents through the FS interface, the way damage
// to the medium would: no sync bookkeeping is involved for OSFS, and for MemFS the
// new contents are installed as both current and durable.
func modifyFile(t *testing.T, fs FS, path string, edit func([]byte) []byte) {
	t.Helper()
	old, err := ReadFile(fs, path)
	if err != nil || old == nil {
		t.Fatalf("read %s: %v", path, err)
	}
	data := edit(append([]byte(nil), old...))
	if m, ok := fs.(*MemFS); ok {
		m.SetContents(path, data)
		return
	}
	f, err := fs.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
}

