package server

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/kmsg"
)

// freePorts reserves n loopback ports by listening and closing. Another process
// could take one in between; on a developer machine or a CI runner that is rare
// enough for a test.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	var ports []int
	var held []net.Listener
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range held {
		ln.Close()
	}
	return ports
}

type testCluster struct {
	t     *testing.T
	dirs  []string
	ports []int // client ports, then peer ports
	nodes []*Server
	admin bool // give each node an admin listener on a free port
	// peerAddr, if set, is the address node from (0-based) dials to reach node to;
	// by default it is to's own peer port.
	peerAddr func(from, to int) string
}

func (c *testCluster) start(i int) {
	c.t.Helper()
	n := len(c.dirs)
	cc := core.DefaultConfig()
	cc.NodeID = int32(i + 1)
	cc.ElectionTimeoutMs, cc.HeartbeatMs = 200, 40
	cc.OffsetsPartitions, cc.GroupInitialRebalanceDelayMs = 2, 0
	peers := map[int32]string{}
	listen := fmt.Sprintf("127.0.0.1:%d", c.ports[n+i])
	for j := 0; j < n; j++ {
		cc.Peers = append(cc.Peers, core.Peer{ID: int32(j + 1), Host: "127.0.0.1", Port: int32(c.ports[j])})
		peers[int32(j+1)] = fmt.Sprintf("127.0.0.1:%d", c.ports[n+j])
		if c.peerAddr != nil && j != i {
			peers[int32(j+1)] = c.peerAddr(i, j)
		}
	}
	cc.AdvertisedHost, cc.AdvertisedPort = "127.0.0.1", int32(c.ports[i])
	admin := ""
	if c.admin {
		admin = "127.0.0.1:0"
	}
	srv, err := Start(Config{Listen: fmt.Sprintf("127.0.0.1:%d", c.ports[i]), DataDir: c.dirs[i], Core: cc, MaxRequestBytes: 4 << 20,
		PeerListen: listen, PeerAddrs: peers, Logger: testLogger(), AdminListen: admin, Version: "test"})
	if err != nil {
		c.t.Fatalf("starting node %d: %v", i+1, err)
	}
	c.nodes[i] = srv
}

func (c *testCluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Close()
		c.nodes[i] = nil
	}
}

// call sends one request to node i on a fresh connection and decodes the answer.
func (c *testCluster) call(i int, version int16, req, resp kmsg.Message) {
	c.t.Helper()
	cl := dial(c.t, c.nodes[i])
	defer cl.nc.Close()
	cl.send(version, req)
	cl.recv(req.(interface{ APIKey() int16 }).APIKey(), version, resp)
}

// metadata asks a running node for the controller and the leader of partition 0
// of a topic (-1 if it has none).
func (c *testCluster) metadata(topic string) (controller, leader int32) {
	c.t.Helper()
	for i, srv := range c.nodes {
		if srv == nil {
			continue
		}
		req := &kmsg.MetadataRequest{}
		req.SetDefaults()
		req.Topics = nil
		var resp kmsg.MetadataResponse
		c.call(i, 12, req, &resp)
		leader = -1
		for _, t := range resp.Topics {
			if t.Name != nil && *t.Name == topic && t.ErrorCode == 0 && len(t.Partitions) > 0 && t.Partitions[0].ErrorCode == 0 {
				leader = t.Partitions[0].LeaderId
			}
		}
		return resp.ControllerId, leader
	}
	c.t.Fatal("no node is running")
	return -1, -1
}

func (c *testCluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

