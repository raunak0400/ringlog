package sim

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/testreport"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// invariantsOf lists the distinct invariant numbers among violations ("0" is
// failure to converge, which is not an invariant).
func invariantsOf(violations []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range violations {
		n, _, _ := strings.Cut(v, ":")
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// runMany runs seeds first..first+count-1 of a profile on a few goroutines (the
// simulator itself is single-threaded; only whole runs are parallel) and returns
// the results in seed order.
func runMany(prof Profile, first, count int, plant func(*core.Config)) []Result {
	jobs := envInt("RINGLOG_SIM_JOBS", min(4, runtime.NumCPU()))
	out := make([]Result, count)
	next := make(chan int)
	var wg sync.WaitGroup
	for j := 0; j < jobs; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				out[i] = Run(prof, uint64(first+i), plant)
			}
		}()
	}
	for i := 0; i < count; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
	return out
}

