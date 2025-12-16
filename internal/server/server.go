// Package server is the real-world host of the deterministic core: it wires a
// core.Node to TCP sockets, files and the clock (docs/DESIGN.md, section 10).
//
// Everything that decides behaviour happens on one goroutine, the loop, which owns
// the Node. Connection goroutines only do work that is a pure function of bytes:
// reading frames, decoding requests, encoding and writing responses.
package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/kclient"
	"github.com/raunak0400/ringlog/internal/storage"
	"github.com/raunak0400/ringlog/kmsg"
)

// Config configures a Server.
type Config struct {
	Listen          string // address to listen on
	DataDir         string
	MaxRequestBytes int // a larger frame closes the connection before it is allocated
	Core            core.Config
	Logger          *slog.Logger
	// In a cluster (Core.Peers has more than one node): where this node listens
	// for the other nodes, and where it reaches each of them, by node id.
	PeerListen string
	PeerAddrs  map[int32]string
	// PeerBind, if set, is the local IP address outgoing peer links are made from.
	// It lets a firewall rule tell one node's traffic from another's when several
	// nodes share a machine (the network-partition test relies on that).
	PeerBind string
	// AdminListen, if set, is where the admin HTTP listener serves metrics, health,
	// readiness and the web console (admin.go, console.go).
	AdminListen string
	// Version is the build's version, for the metrics endpoint.
	Version string
}

// Server is a running broker.
type Server struct {
	cfg    Config
	log    *slog.Logger
	node   *core.Node
	ln     net.Listener
	lock   io.Closer
	start  time.Time
	events chan any
	quit   chan struct{}
	done   chan struct{}
	nextID atomic.Uint64
	wg     sync.WaitGroup

	conns map[core.ConnID]*conn // owned by the loop

	again bool // the loop has work to commit without waiting for an event

	peerLn net.Listener
	links  map[int32]*peerLink // outgoing links, by node id; read-only after Start

	metrics     *metrics
	admin       *http.Server
	adminLn     net.Listener
	console     *kclient.Client // the console's client connections to the brokers
	consoleOnce sync.Once
}

// conn is one client connection. Clients pipeline requests. Kafka promises that the
// requests of one connection are processed in order and answered in order, and
// clients may rely on a request seeing the effects of the one before it, so in
// general a request is handed to the core only when every earlier request of its
// connection has been answered. The exception is a run of Produce requests: a
// produce does not need to see the previous one committed, only to be appended
// after it, so consecutive produces go to the core together (up to maxInFlight),
// which is what lets one sync cover several requests of one producer. Answers go
// back in request order whatever order the core finishes them in.
type conn struct {
	id     core.ConnID
	nc     net.Conn
	out    chan core.Output // answers in request order, from the loop to the writer
	tokens chan struct{}    // one per request in flight; the reader takes, the writer gives back
	dead   chan struct{}    // closed when the connection is finished
	once   sync.Once
	// Owned by the loop: requests read but not yet handed to the core, the
	// requests in flight (oldest first), and their answers that are ready but
	// must wait for an older one.
	queued  []incoming
	waiting []inFlight
}

// incoming is a request as the reader hands it to the loop, with the time its
// last byte arrived (for the latency metrics).
type incoming struct {
	req *core.Request
	at  time.Time
}

type inFlight struct {
	corr    int32
	key     int16
	produce bool
	ready   bool
	out     core.Output
	at      time.Time
}

// maxInFlight bounds a connection's pipelined requests. Kafka's Java producer
// sends at most five; anything beyond the bound waits in the socket.
const maxInFlight = 8

func (c *conn) close() {
	c.once.Do(func() {
		close(c.dead)
		c.nc.Close()
	})
}

type connOpened struct{ c *conn }
type connGone struct{ c *conn }

// maxBatch bounds how many events the loop handles before it commits. It keeps a
// flood of requests from starving the acknowledgements that are waiting on EndBatch.
const maxBatch = 512

