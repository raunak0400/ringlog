package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/raunak0400/ringlog/internal/core"
)

// The links between the nodes of a cluster. Each node dials every other node and
// uses that connection to send; what it receives arrives on the connections the
// others dialled. A link is best effort: while it is down or its queue is full,
// messages are dropped, and Raft retries what matters. Frames are a 4-byte length
// followed by core.EncodePeer's bytes; a connection opens with one frame naming the
// sender.
//
// The only thing that travels back on a link is a one-byte ping from the receiver,
// every quarter of an election timeout. The sender reads it, so it learns that a
// link is dead without having to write to it: at once when the peer closes or
// resets the connection, and within one election timeout when the peer has gone
// silent. Without that, a link to a peer whose address has vanished (a replaced
// Kubernetes pod comes back with a new IP) looked healthy to a node with nothing to
// send on it, and the first messages it did send, its votes, went nowhere until
// the socket's send buffer filled (docs/BUILD_NOTES.md 26).

const (
	peerQueue      = 1024
	peerMagic      = "ringlog-peer 1"
	peerDialPause  = 200 * time.Millisecond
	peerWriteLimit = 5 * time.Second
	peerPing       = 0 // the byte a receiver sends back to say it is alive
)

// peerTimes gives how often a receiver pings and how long a sender waits without a
// ping before it gives up a link. Both follow the election timeout, so a link that
// died silently is replaced within one election timeout. The peer magic is
// unchanged: a node of the previous version never pings and never reads what is
// pinged to it, and watchLink only applies the idle limit to a peer that has pinged
// at least once, so mixed versions keep working during a rolling upgrade.
func (s *Server) peerTimes() (every, idle time.Duration) {
	base := time.Duration(s.cfg.Core.ElectionTimeoutMs) * time.Millisecond
	if base <= 0 {
		base = time.Second // core.DefaultConfig's election timeout
	}
	return base / 4, base
}

type peerLink struct {
	id   int32
	addr string
	out  chan []byte
}

func (s *Server) startPeers() error {
	if s.cfg.PeerListen == "" {
		return fmt.Errorf("a cluster node needs an address to listen on for its peers")
	}
	ln, err := net.Listen("tcp", s.cfg.PeerListen)
	if err != nil {
		return fmt.Errorf("peer listener: %w", err)
	}
	s.peerLn = ln
	s.links = map[int32]*peerLink{}
	for _, p := range s.cfg.Core.Peers {
		if p.ID == s.cfg.Core.NodeID {
			continue
		}
		addr := s.cfg.PeerAddrs[p.ID]
		if addr == "" {
			ln.Close()
			return fmt.Errorf("no peer address for node %d", p.ID)
		}
		l := &peerLink{id: p.ID, addr: addr, out: make(chan []byte, peerQueue)}
		s.links[p.ID] = l
		s.wg.Add(1)
		go s.peerSend(l)
	}
	s.wg.Add(1)
	go s.peerAccept()
	return nil
}

// sendPeer queues a message for another node, or drops it if the link is backed up.
func (s *Server) sendPeer(o core.Output) {
	l := s.links[o.Peer]
	if l == nil {
		return
	}
	select {
	case l.out <- core.EncodePeer(o.Body):
	default:
		s.metrics.peerDrops.Add(1)
	}
}

func writeFrame(nc net.Conn, payload []byte) error {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
	nc.SetWriteDeadline(time.Now().Add(peerWriteLimit))
	if _, err := nc.Write(size[:]); err != nil {
		return err
	}
	_, err := nc.Write(payload)
	return err
}

