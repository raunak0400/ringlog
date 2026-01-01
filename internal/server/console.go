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

