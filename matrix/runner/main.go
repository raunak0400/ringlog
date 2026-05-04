// Command rl-matrix runs the G1 client matrix (matrix/matrix.json): every cell is a
// scripted test of one unmodified client doing one operation, run against real
// Apache Kafka (the oracle that proves the test) and against Ringlog.
//
//	rl-matrix -target kafka      run the Kafka leg
//	rl-matrix -target ringlog  run the Ringlog leg
//	rl-matrix -summary           print the merged summary and write reports/MATRIX.md
//
// Results accumulate in reports/matrix.json, one leg at a time.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type matrixDef struct {
	Clients []struct {
		ID, Name, Version, Runtime string
	} `json:"clients"`
	Operations []struct {
		ID        string `json:"id"`
		Milestone int    `json:"milestone"`
		KafkaLeg  string `json:"kafka_leg"`
		Check     string `json:"check"`
	} `json:"operations"`
	NotApplicable []struct{ Client, Operation, Reason string } `json:"not_applicable"`
	Overrides     []struct {
		Client, Operation, Reason string
		Milestone                 int
	} `json:"overrides"`
}

func (m *matrixDef) notApplicable(client, op string) (string, bool) {
	for _, n := range m.NotApplicable {
		if n.Client == client && n.Operation == op {
			return n.Reason, true
		}
	}
	return "", false
}

func (m *matrixDef) milestone(client, op string) int {
	for _, o := range m.Overrides {
		if o.Client == client && o.Operation == op {
			return o.Milestone
		}
	}
	for _, o := range m.Operations {
		if o.ID == op {
			return o.Milestone
		}
	}
	return 99
}

type cellResult struct {
	Status  string  `json:"status"` // pass or fail
	Detail  string  `json:"detail,omitempty"`
	Seconds float64 `json:"seconds"`
}

type legReport struct {
	Meta             map[string]any              `json:"meta"`
	Cells            map[string]cellResult       `json:"cells"`
	ObservedVersions map[string]map[string][]int `json:"observed_request_versions,omitempty"`
	Extras           map[string]any              `json:"extras,omitempty"`
}

type report struct {
	// ci is the report of a Linux CI run (reports/matrix-ci.json, fetched from the
	// workflow's artifact), if one has been committed. It is the only evidence for
	// the Kafka leg of operations that cannot run against Kafka on Windows.
	ci         *report
	CIEvidence map[string]any `json:"linux_ci_evidence,omitempty"`

	About   string                `json:"about"`
	Legs    map[string]*legReport `json:"legs"`
	Summary map[string]any        `json:"summary"`
	Cells   map[string]string     `json:"cells"`
}

// currentMilestone is the milestone whose cells are run by default.
const currentMilestone = 3

// clusterOperation is the one operation that needs three brokers; it runs in the
// cluster leg (rl-matrix -cluster), never against the single broker.
const clusterOperation = "failover-produce"

func findRepo() string {
	dir, _ := os.Getwd()
	for {
		if _, err := os.Stat(filepath.Join(dir, "matrix", "matrix.json")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			fatal("run rl-matrix from inside the ringlog repository")
		}
		dir = parent
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "rl-matrix: "+format+"\n", args...)
	os.Exit(2)
}

