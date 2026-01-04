package server

import (
	"context"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/raunak0400/ringlog/internal/kclient"
	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/kmsg"
)

// The web console (docs/DESIGN.md 10.1): static files embedded in the binary,
// and a small JSON API under /api/. The API answers by asking the cluster over
// the Kafka protocol, exactly as a client would (internal/kclient): metadata from
// this node, offsets from each partition's leader, groups from each node that
// coordinates some. So the console on any node of a cluster shows the whole
// cluster, and what it shows is what clients see.

//go:embed console
var consoleFiles embed.FS

func (s *Server) consoleRoutes(mux *http.ServeMux) {
	static, _ := fs.Sub(consoleFiles, "console")
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/overview", s.apiOverview)
	mux.HandleFunc("GET /api/tail", s.apiTail)
	mux.HandleFunc("POST /api/produce", s.apiProduce)
}

// API versions the console sends: all served by Ringlog (protocol/SUPPORTED.md).
const (
	vMetadata       = 12
	vListOffsets    = 7
	vListGroups     = 5
	vDescribeGroups = 6
	vOffsetFetch    = 7
	vFetch          = 11
	vProduce        = 9
)

// selfAddr is where the console reaches this node's Kafka listener.
func (s *Server) selfAddr() string {
	addr := s.ln.Addr().(*net.TCPAddr)
	if addr.IP.IsUnspecified() {
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(addr.Port))
	}
	return addr.String()
}

func (s *Server) kafka() *kclient.Client {
	s.consoleOnce.Do(func() { s.console = kclient.New("ringlog-console") })
	return s.console
}

type brokerView struct {
	ID         int32  `json:"id"`
	Host       string `json:"host"`
	Port       int32  `json:"port"`
	Controller bool   `json:"controller"`
}

type partitionView struct {
	Partition     int32   `json:"partition"`
	Leader        int32   `json:"leader"`
	LeaderEpoch   int32   `json:"leader_epoch"`
	Replicas      []int32 `json:"replicas"`
	ISR           []int32 `json:"isr"`
	LogStart      int64   `json:"log_start"`
	HighWatermark int64   `json:"high_watermark"`
	Error         string  `json:"error,omitempty"`
}

type topicView struct {
	Name       string          `json:"name"`
	ID         string          `json:"id"`
	Internal   bool            `json:"internal"`
	Partitions []partitionView `json:"partitions"`
	Error      string          `json:"error,omitempty"`
}

type groupOffsetView struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	Committed     int64  `json:"committed"`
	HighWatermark int64  `json:"high_watermark"`
	Lag           int64  `json:"lag"`
}

type groupMemberView struct {
	ID       string `json:"id"`
	ClientID string `json:"client_id"`
	Host     string `json:"host"`
}

type consumerGroupView struct {
	ID          string            `json:"id"`
	State       string            `json:"state"`
	Protocol    string            `json:"protocol"`
	Coordinator int32             `json:"coordinator"`
	Members     []groupMemberView `json:"members"`
	Offsets     []groupOffsetView `json:"offsets"`
	TotalLag    int64             `json:"total_lag"`
	Error       string            `json:"error,omitempty"`
}

type localGroupView struct {
	Name          string `json:"name"`
	Role          string `json:"role"`
	Term          int32  `json:"term"`
	Leader        int32  `json:"leader"`
	HighWatermark int64  `json:"high_watermark"`
	LogEnd        int64  `json:"log_end"`
	SizeBytes     int64  `json:"size_bytes"`
	Segments      int    `json:"segments"`
}

type overview struct {
	NodeID    int32               `json:"node_id"`
	ClusterID string              `json:"cluster_id"`
	Version   string              `json:"version"`
	Ready     bool                `json:"ready"`
	Reason    string              `json:"ready_reason"`
	Brokers   []brokerView        `json:"brokers"`
	Topics    []topicView         `json:"topics"`
	Groups    []consumerGroupView `json:"groups"`
	Local     []localGroupView    `json:"local_raft_groups"`
	Errors    []string            `json:"errors,omitempty"`
	TookMs    int64               `json:"took_ms"`
}

func errName(code int16) string {
	if code == 0 {
		return ""
	}
	if name, ok := errorNames[code]; ok {
		return name
	}
	return fmt.Sprintf("error %d", code)
}

// The error codes the console is likely to meet, by their protocol names.
var errorNames = map[int16]string{
	-1: "UNKNOWN_SERVER_ERROR", 1: "OFFSET_OUT_OF_RANGE", 3: "UNKNOWN_TOPIC_OR_PARTITION", 5: "LEADER_NOT_AVAILABLE",
	6: "NOT_LEADER_OR_FOLLOWER", 7: "REQUEST_TIMED_OUT", 10: "MESSAGE_TOO_LARGE", 14: "COORDINATOR_LOAD_IN_PROGRESS",
	15: "COORDINATOR_NOT_AVAILABLE", 16: "NOT_COORDINATOR", 17: "INVALID_TOPIC_EXCEPTION", 41: "NOT_CONTROLLER",
	56: "KAFKA_STORAGE_ERROR", 74: "FENCED_LEADER_EPOCH", 75: "UNKNOWN_LEADER_EPOCH",
}

// metadata asks this node for the whole cluster's metadata.
func (s *Server) metadata(ctx context.Context) (*kmsg.MetadataResponse, error) {
	req := &kmsg.MetadataRequest{}
	req.SetDefaults()
	req.Topics = nil
	resp, err := s.kafka().Do(ctx, s.selfAddr(), kmsg.KeyMetadata, vMetadata, req)
	if err != nil {
		return nil, err
	}
	return resp.(*kmsg.MetadataResponse), nil
}

func brokerAddrs(md *kmsg.MetadataResponse) map[int32]string {
	out := map[int32]string{}
	for _, b := range md.Brokers {
		out[b.NodeId] = net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
	}
	return out
}

// listOffsets asks one broker for one kind of offset (-1 latest, -2 earliest) of
// the given partitions.
func (s *Server) listOffsets(ctx context.Context, addr string, ts int64, parts map[string][]int32) (map[string]map[int32]int64, error) {
	req := &kmsg.ListOffsetsRequest{}
	req.SetDefaults()
	req.ReplicaId = -1
	names := make([]string, 0, len(parts))
	for name := range parts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t := kmsg.ListOffsetsRequestListOffsetsTopic{Name: name}
		for _, p := range parts[name] {
			lp := kmsg.ListOffsetsRequestListOffsetsPartition{}
			lp.SetDefaults()
			lp.PartitionIndex, lp.Timestamp = p, ts
			t.Partitions = append(t.Partitions, lp)
		}
		req.Topics = append(req.Topics, t)
	}
	resp, err := s.kafka().Do(ctx, addr, kmsg.KeyListOffsets, vListOffsets, req)
	if err != nil {
		return nil, err
	}
	out := map[string]map[int32]int64{}
	for _, t := range resp.(*kmsg.ListOffsetsResponse).Topics {
		out[t.Name] = map[int32]int64{}
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 {
				out[t.Name][p.PartitionIndex] = p.Offset
			} else {
				out[t.Name][p.PartitionIndex] = -1
			}
		}
	}
	return out, nil
}

