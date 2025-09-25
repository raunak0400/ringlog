package core

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// Cluster metadata is a state machine fed by a log of records (DESIGN.md 5). A
// change is proposed by appending a record to the metadata log and takes effect
// only when that record is committed and applied here; the request that asked for
// the change is answered by the apply step. On start-up the log is replayed.

// Metadata record types. The record key is the type as an int16; the value is an
// int16 version followed by the message generated from protocol/internal.
const (
	recTopicCreated int16 = 1
	recTopicDeleted int16 = 2
	recProducerIDs  int16 = 3
	recCluster      int16 = 4
)

type topic struct {
	name     string
	id       [16]byte
	parts    []*partition
	configs  []kmsg.MetaTopicCreatedMetaTopicConfig // overrides, sorted by name
	logCfg   storage.Config
	numPart  int32
	internal bool // __consumer_offsets: written only by the broker
}

type metadata struct {
	topics  []*topic // in creation order: the order of everything observable
	byName  map[string]*topic
	byID    map[[16]byte]*topic
	applied int64 // the next metadata-log offset to apply
	waiting []metaWait
	// proposedIDs holds topic ids handed out but not yet applied, so two creations
	// in flight cannot share one.
	proposedIDs map[[16]byte]bool
	// nextProducerID is the first producer id no block has claimed yet.
	nextProducerID int64
	// Leader only: the end of the producer-id blocks proposed and not yet applied,
	// and whether a cluster-id record is in flight.
	proposedPIDs     int64
	proposingCluster bool
	// deletedDirs collects, during start-up replay, the directories of topics the
	// log says were deleted; they are removed once replay is done.
	deletedDirs []string
}

// metaWait is a proposal whose requester is waiting for the outcome.
type metaWait struct {
	offset int64
	done   func(code int16)
}

const metadataDir = "metadata"

