package sim

import (
	"fmt"
	"os"
	"testing"
)

// golden pins what the simulator does for a few seeds of every profile: the hash
// over every event delivered, every output produced and every disk byte, and the
// event count. It was first recorded at commit ee3399a and re-recorded
// after the project was renamed, which changes the bytes hashed but not the event counts. The committed campaign report
// (reports/sim.json) names a1444f0 in its meta block because it was made there; the two
// commits run the same simulation (`git diff a1444f0 ee3399a` is empty for internal/core,
// internal/sim, internal/storage, internal/record and kmsg: the five commits between
// them touched reports, docs, scripts and the benchmark harness), so these hashes
// describe the code that report measured.
// Instrumentation added afterwards (the
// browser build's trace, manual faults) must leave every run of the campaign
// exactly as it was, or that report would no longer describe the code; this test
// is what says so. A deliberate change of behaviour updates the table and reruns
// the campaign (RINGLOG_SIM_GOLDEN_PRINT=1 prints a fresh table).
var golden = []struct {
	profile string
	seed    uint64
	hash    string
	events  int
}{
	{"calm-3", 1, "222eb96d51ab39e4", 16396},
	{"calm-3", 2, "bf5738d5aeed5c02", 16584},
	{"crashes-3", 1, "0f728be7c60410a5", 15500},
	{"crashes-3", 2, "4b4d0efc17a71ea5", 18750},
	{"network-3", 1, "4acd0e0d237233cd", 12216},
	{"network-3", 2, "4f365155d339d992", 10770},
	{"everything-5", 1, "2156f768f7049e3d", 14758},
	{"everything-5", 2, "b6f7f3612c124ef6", 14754},
	{"clocks-3", 1, "8d173b29afe7193d", 18108},
	{"clocks-3", 2, "b76a5308c65b2cee", 17033},
}

func TestGoldenRuns(t *testing.T) {
	all := append([]Profile{Calm}, Profiles...)
	if os.Getenv("RINGLOG_SIM_GOLDEN_PRINT") != "" {
		for _, p := range all {
			for seed := uint64(1); seed <= 2; seed++ {
				r := Run(p, seed, nil)
				fmt.Printf("\t{%q, %d, \"%016x\", %d},\n", p.Name, seed, r.Hash, r.Stats.Events)
			}
		}
		return
	}
	if len(golden) == 0 {
		t.Fatal("the golden table is empty")
	}
	byName := map[string]Profile{}
	for _, p := range all {
		byName[p.Name] = p
	}
	for _, g := range golden {
		r := Run(byName[g.profile], g.seed, nil)
		if got := fmt.Sprintf("%016x", r.Hash); got != g.hash || r.Stats.Events != g.events {
			t.Errorf("%s seed %d: hash %s with %d events, want %s with %d", g.profile, g.seed, got, r.Stats.Events, g.hash, g.events)
		}
	}
}
