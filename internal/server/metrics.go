package server

import (
	"fmt"
	"io"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/kmsg"
)

// The metrics endpoint (docs/DESIGN.md 10.1) in Prometheus's text exposition
// format, version 0.0.4, written by hand: the broker takes no dependency for it.
// Counters the host owns (requests, latencies, bytes) live here; everything about
// logs, Raft groups and consumer groups is read from the core on its own loop at
// scrape time, so a scrape never races the state machine.

// latencyBuckets are the upper bounds, in seconds, of the request-latency histogram.
var latencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

type apiStats struct {
	count   uint64
	sum     float64
	buckets []uint64 // cumulative counts are computed when written out
}

type metrics struct {
	mu   sync.Mutex
	apis map[int16]*apiStats

	bytesIn, bytesOut         atomic.Uint64 // client connections, whole frames
	peerBytesIn, peerBytesOut atomic.Uint64 // links between nodes
	connsOpened, connsClosed  atomic.Uint64
	peerDrops                 atomic.Uint64 // peer messages dropped because a link was down or full
}

func newMetrics() *metrics { return &metrics{apis: map[int16]*apiStats{}} }

// observe records one answered request: the time from its last byte arriving to
// its answer being handed to the connection's writer.
func (m *metrics) observe(key int16, d time.Duration) {
	sec := d.Seconds()
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.apis[key]
	if a == nil {
		a = &apiStats{buckets: make([]uint64, len(latencyBuckets))}
		m.apis[key] = a
	}
	a.count++
	a.sum += sec
	for i, le := range latencyBuckets {
		if sec <= le {
			a.buckets[i]++
			break
		}
	}
}

// snapshot is what the loop reports about the core at scrape time.
type snapshot struct {
	nodeID   int32
	voters   []int32
	cluster  string
	groups   []groupSnap
	cgroups  []core.GroupView
	stats    core.Stats
	conns    int
	captured time.Time
}

type groupSnap struct {
	name, topic                  string
	partition                    int32
	role                         string
	leader, term                 int32
	ready, failed                bool
	hw, start, end, synced, size int64
	segments                     int
	lastEpoch                    int32
	compacted                    bool
}

func takeSnapshot(s *Server) snapshot {
	n := s.node
	sn := snapshot{nodeID: s.cfg.Core.NodeID, voters: n.Voters(), cluster: n.ClusterID(), cgroups: n.ConsumerGroups(),
		stats: n.Stats, conns: len(s.conns), captured: time.Now()}
	for _, g := range n.Groups() {
		sn.groups = append(sn.groups, groupSnap{name: g.Name(), topic: g.Topic, partition: g.Partition, role: g.Role,
			leader: g.Leader, term: g.Term, ready: g.Ready, failed: g.Failed, hw: g.HighWatermark,
			start: g.Log.Start(), end: g.Log.End(), synced: g.Log.Synced(), size: g.Log.Size(), segments: g.Log.Segments(),
			lastEpoch: g.Log.LastEpoch(), compacted: g.Compacted})
	}
	return sn
}

// readiness says whether this node is ready for clients: every Raft group it holds
// has a leader it knows of, a group it leads has committed its own marker, and no
// group has failed. A node that has just restarted is not ready until it has heard
// from the leader of every group, which is what a rolling restart waits for.
func (sn snapshot) readiness() (bool, string) {
	if len(sn.groups) == 0 {
		return false, "the metadata log is not open"
	}
	for _, g := range sn.groups {
		switch {
		case g.failed:
			return false, g.name + " has failed (see the log)"
		case g.leader < 1:
			return false, g.name + " has no known leader"
		case g.role == "leader" && !g.ready:
			return false, g.name + ": this node leads it and has not yet committed its first entry"
		}
	}
	return true, fmt.Sprintf("ready: %d Raft groups, each with a leader", len(sn.groups))
}

// promWriter writes one metric family at a time.
type promWriter struct {
	w    io.Writer
	err  error
	seen map[string]bool
}

func (p *promWriter) family(name, kind, help string) {
	if p.seen[name] {
		return
	}
	p.seen[name] = true
	p.printf("# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func (p *promWriter) sample(name string, labels []string, value float64) {
	var b strings.Builder
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(labels[i])
			b.WriteString(`="`)
			b.WriteString(escapeLabel(labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(formatFloat(value))
	b.WriteByte('\n')
	p.printf("%s", b.String())
}

func (p *promWriter) printf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

func escapeLabel(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func formatFloat(v float64) string {
	if v == float64(int64(v)) && v < 1e15 && v > -1e15 {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func apiLabel(key int16) string {
	if a, ok := kmsg.LookupAPI(key); ok {
		return a.Name
	}
	return strconv.Itoa(int(key))
}

