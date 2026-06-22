package sim

import (
	"fmt"
	"sort"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/kmsg"
)

// What an interactive session (internal/simapi, and through it the browser build)
// can see of a run: the stream of delivered events, the client operations and their
// outcomes, the moments invariants were broken, and the state of every node. All of
// it is recorded only after Trace is called, and only read from the run: none of it
// draws from the generator, schedules an event or writes to the hash, so a traced
// run is the same run as an untraced one (internal/simapi tests this).

// TraceEvent is one delivered event.
type TraceEvent struct {
	Index  int     `json:"i"`    // 1 for the first event delivered
	AtMs   float64 `json:"t_ms"` // virtual time
	Kind   string  `json:"kind"`
	Node   int32   `json:"node,omitempty"` // the node it was delivered to
	From   int32   `json:"from,omitempty"` // the sending node of a peer message
	Client int     `json:"client,omitempty"`
	Text   string  `json:"text"`
}

// Flag is an invariant found broken.
type Flag struct {
	// Event is the event the violation is about: the acknowledgement that the final
	// log contradicts, say, or else the last event delivered when it was found.
	Event     int     `json:"event"`
	FoundAt   int     `json:"found_at_event"`
	AtMs      float64 `json:"t_ms"`      // when it was found
	Invariant string  `json:"invariant"` // "0" is failure to converge, not an invariant
	Text      string  `json:"text"`
}

// Op is one request a simulated client sent, and what became of it.
type Op struct {
	ID         int     `json:"id"`
	Client     int     `json:"client"`
	ClientKind string  `json:"client_kind"`
	API        string  `json:"api"`
	Node       int32   `json:"node"`
	Request    string  `json:"request"`
	SentMs     float64 `json:"sent_ms"`
	DoneMs     float64 `json:"done_ms,omitempty"`
	Pending    bool    `json:"pending"`
	Outcome    string  `json:"outcome,omitempty"`
}

// Trace switches on the recording of events, operations and flags. Call it right
// after NewWorld.
func (w *World) Trace() { w.tracing = true }

func (w *World) virtualMs(t int64) float64 { return float64(t) / float64(ms) }

func (w *World) flag(event int, text string) {
	inv := text
	for i := 0; i < len(text); i++ {
		if text[i] == ':' {
			inv = text[:i]
			break
		}
	}
	if len(w.flags) < 1000 {
		w.flags = append(w.flags, Flag{Event: event, FoundAt: w.res.Stats.Events, AtMs: w.virtualMs(w.now), Invariant: inv, Text: text})
	}
}

var apiNames = map[int16]string{keyProduce: "Produce", keyFetch: "Fetch", keyMetadata: "Metadata", keyOffsetCommit: "OffsetCommit",
	keyOffsetFetch: "OffsetFetch", keyFindCoordinator: "FindCoordinator", keyCreateTopics: "CreateTopics", keyInitProducerID: "InitProducerId"}

var errorNames = map[int16]string{1: "OFFSET_OUT_OF_RANGE", 3: "UNKNOWN_TOPIC_OR_PARTITION", 6: "NOT_LEADER_OR_FOLLOWER",
	7: "REQUEST_TIMED_OUT", 14: "COORDINATOR_LOAD_IN_PROGRESS", 15: "COORDINATOR_NOT_AVAILABLE", 16: "NOT_COORDINATOR",
	19: "NOT_ENOUGH_REPLICAS", 20: "NOT_ENOUGH_REPLICAS_AFTER_APPEND", 36: "TOPIC_ALREADY_EXISTS", 41: "NOT_CONTROLLER",
	45: "OUT_OF_ORDER_SEQUENCE_NUMBER", 47: "INVALID_PRODUCER_EPOCH", 59: "UNKNOWN_PRODUCER_ID", 74: "FENCED_LEADER_EPOCH"}

func errorName(code int16) string {
	if n, ok := errorNames[code]; ok {
		return n
	}
	return fmt.Sprintf("error %d", code)
}

func clientKind(c client) string {
	switch c.(type) {
	case *admin:
		return "admin"
	case *producer:
		return "producer"
	case *fetcher:
		return "fetcher"
	case *committer:
		return "committer"
	case *hunter:
		return "hunter"
	}
	return "client"
}

func (w *World) opBegin(clientID int, key int16, node int, body kmsg.Message) int {
	op := Op{ID: len(w.ops) + 1, Client: clientID, ClientKind: clientKind(w.clients[clientID]), API: apiNames[key],
		Node: int32(node + 1), SentMs: w.virtualMs(w.now), Pending: true}
	switch r := body.(type) {
	case *kmsg.ProduceRequest:
		for _, t := range r.TopicData {
			for _, p := range t.PartitionData {
				if h, err := record.ParseHeader(p.Records); err == nil {
					op.Request = fmt.Sprintf("partition %d, %d records, acks=%d", p.Index, h.RecordCount, r.Acks)
					if h.ProducerID >= 0 {
						op.Request += fmt.Sprintf(", producer %d sequence %d", h.ProducerID, h.BaseSequence)
					}
				}
			}
		}
	case *kmsg.FetchRequest:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				op.Request = fmt.Sprintf("partition %d from offset %d", p.Partition, p.FetchOffset)
			}
		}
	case *kmsg.OffsetCommitRequest:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				op.Request = fmt.Sprintf("group %s, partition %d, offset %d", r.GroupId, p.PartitionIndex, p.CommittedOffset)
			}
		}
	case *kmsg.OffsetFetchRequest:
		op.Request = "group " + r.GroupId
	case *kmsg.FindCoordinatorRequest:
		op.Request = "group " + r.Key
	case *kmsg.CreateTopicsRequest:
		op.Request = "topic " + dataTopic
	}
	w.ops = append(w.ops, op)
	return op.ID
}

func (w *World) opEnd(id int, body kmsg.Message) {
	if id < 1 || id > len(w.ops) {
		return
	}
	op := &w.ops[id-1]
	op.Pending, op.DoneMs = false, w.virtualMs(w.now)
	op.Outcome = describeResponse(body)
}

