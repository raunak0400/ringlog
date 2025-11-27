// Package detlint checks the rules that keep Ringlog's core deterministic
// (docs/DESIGN.md 2.2). It is a static check over the source of a package:
//
//   - no import of a package that reaches the outside world or the scheduler
//     (time, net, os, sync, math/rand, crypto/rand, runtime, ...);
//   - no go statement, no select, no channel;
//   - no range over a map, unless the line carries a "detlint:ordered" comment
//     saying why the iteration order cannot leak into behaviour.
//
// A file may opt out with a "//detlint:host" comment before its package clause:
// that is for the one file in the storage package that is the real disk.
//
// The dynamic half of the argument is the determinism test in internal/core, which
// runs the same seeded workload twice and compares hashes. This is the static half:
// it rules out the constructs that would make such a test pass by luck.
package detlint

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// forbidden lists the imports a deterministic package may not have, with the reason.
var forbidden = map[string]string{
	"time":         "reads the wall clock; time arrives on events",
	"net":          "talks to the network; messages arrive as events",
	"net/http":     "talks to the network",
	"os":           "touches the file system and environment; disk access goes through storage.FS",
	"os/exec":      "starts processes",
	"os/signal":    "receives signals",
	"io/ioutil":    "touches the file system",
	"sync":         "implies shared-memory concurrency; the core is single-threaded",
	"sync/atomic":  "implies shared-memory concurrency",
	"math/rand":    "global random source; use the node's seeded generator",
	"math/rand/v2": "global random source; use the node's seeded generator",
	"crypto/rand":  "operating-system randomness",
	"runtime":      "exposes the scheduler and the machine",
	"unsafe":       "can observe addresses, which differ between runs",
	"context":      "carries deadlines and cancellation from outside the event model",
	"log":          "writes to the process's output; diagnostics go through the Logf hook",
	"log/slog":     "writes to the process's output; diagnostics go through the Logf hook",
}

// Finding is one violation.
type Finding struct {
	Pos  token.Position
	Rule string
	Text string
}

func (f Finding) String() string {
	return fmt.Sprintf("%s:%d: [%s] %s", filepath.Base(f.Pos.Filename), f.Pos.Line, f.Rule, f.Text)
}

// One file set and one importer are shared by every Check call, so the standard
// library is type-checked once, not once per package.
var (
	fset     = token.NewFileSet()
	imported = importer.ForCompiler(fset, "source", nil)
)

