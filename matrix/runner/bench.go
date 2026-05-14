package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The head-to-head of gate G4: Apache Kafka and Ringlog, one node each, on the
// same machine, driven by Kafka's own performance tools with identical arguments.
//
// Fairness rules built into this file:
//   - every run starts each broker on a fresh data directory and stops it afterwards;
//     only one broker is ever running;
//   - the contenders are interleaved run by run (and the order rotates), so drift in
//     the machine's load hits them equally;
//   - total CPU load is sampled before every timed session and recorded;
//   - durability is like for like: Kafka's default (no fsync per batch) against
//     Ringlog with --fsync never; Ringlog with --fsync always is measured too and
//     reported separately, never compared with Kafka's default;
//   - nothing in either configuration deletes anything during a run.

const (
	benchKafkaPort     = 29601
	benchKafkaCtrlPort = 29602
	benchRinglogPort   = 29611
	benchRecordSize    = 1024
)

// benchProduceOnly limits a session to start-up, memory and the two producer tests
// (-bench-produce-only): enough to measure a change to the produce path.
var benchProduceOnly bool

type benchContender struct {
	Key   string `json:"key"`
	Name  string `json:"name"`
	Note  string `json:"note"`
	addr  string
	start func(ctx context.Context, dir string) (*proc, *os.File, error)
}

type benchSession struct {
	Run            int                `json:"run"`
	Contender      string             `json:"contender"`
	Started        string             `json:"started,omitempty"`
	LoadBefore     float64            `json:"cpu_load_percent_30s_before"`
	Metrics        map[string]float64 `json:"metrics"`
	Error          string             `json:"error,omitempty"`
	ToolOutputTail map[string]string  `json:"tool_output_tail,omitempty"`
}

type benchStat struct {
	Values []float64 `json:"values"`
	Median float64   `json:"median"`
	Min    float64   `json:"min"`
	Max    float64   `json:"max"`
}

