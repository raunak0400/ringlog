package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Three-node clusters, for the failover cells of the matrix and for the chaos
// test. Clients connect to the nodes directly (no proxy): the fault here is a
// killed process.

const (
	clusterNodes     = 3
	hwClusterPort    = 29301 // client ports 29301..29303, peer ports 29311..29313
	kafkaClusterPort = 29401 // broker ports 29401..29403, controller ports 29411..29413
)

type clusterNode struct {
	id       int32
	addr     string // client address
	peerAddr string // the second port it listens on: Ringlog's peer port, Kafka's controller port
	ip       string
	proc     *proc
	logFile  *os.File
	launch   func() error
}

type cluster struct {
	name  string // "kafka" or "ringlog"
	nodes []*clusterNode
}

func (c *cluster) bootstrap() string {
	var addrs []string
	for _, n := range c.nodes {
		addrs = append(addrs, n.addr)
	}
	return strings.Join(addrs, ",")
}

func (c *cluster) node(id int32) *clusterNode {
	for _, n := range c.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

// kill stops a node the hard way: the process is terminated, nothing is flushed.
func (n *clusterNode) kill() {
	if n.proc != nil {
		n.proc.kill()
		n.proc = nil
	}
	if n.logFile != nil {
		n.logFile.Close()
		n.logFile = nil
	}
}

func (c *cluster) stop() {
	for _, n := range c.nodes {
		n.kill()
	}
}

// checkPortsFree checks every port of every node once, before the first launch
// (not on restarts after a kill).
func (c *cluster) checkPortsFree() error {
	for _, n := range c.nodes {
		if err := checkPortsFree(n.addr, n.peerAddr); err != nil {
			return fmt.Errorf("%s node %d: %w", c.name, n.id, err)
		}
	}
	return nil
}

func (c *cluster) client(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(c.bootstrap(), ",")...), kgo.ClientID("rl-runner")}
	return kgo.NewClient(append(base, opts...)...)
}

// leader asks the cluster which node leads partition 0 of a topic.
func (c *cluster) leader(ctx context.Context, topic string) (int32, error) {
	cl, err := c.client()
	if err != nil {
		return -1, err
	}
	defer cl.Close()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		md, err := kadm.NewClient(cl).Metadata(tctx, topic)
		cancel()
		if err == nil {
			if t, ok := md.Topics[topic]; ok && t.Err == nil {
				if p, ok := t.Partitions[0]; ok && p.Err == nil && p.Leader >= 0 {
					return p.Leader, nil
				}
			}
		}
		if time.Now().After(deadline) {
			return -1, fmt.Errorf("no leader for %s-0 after 30 s (last error: %v)", topic, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// createTopic creates a topic replicated on all three nodes and waits for a leader.
func (c *cluster) createTopic(ctx context.Context, topic string, partitions int32) error {
	cl, err := c.client()
	if err != nil {
		return err
	}
	defer cl.Close()
	deadline := time.Now().Add(60 * time.Second)
	for {
		tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := kadm.NewClient(cl).CreateTopic(tctx, partitions, clusterNodes, nil, topic)
		cancel()
		if err == nil && (resp.Err == nil || strings.Contains(resp.Err.Error(), "TOPIC_ALREADY_EXISTS")) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("creating %s: %v %v", topic, err, resp.Err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	_, err = c.leader(ctx, topic)
	return err
}

// nodeIP is the loopback address of node i (0-based). Normally every node is on
// 127.0.0.1. For the network-partition test each node gets its own address in
// 127.0.0.0/8 and makes its peer connections from it, so that a firewall rule can
// cut one node off from the others while clients (on 127.0.0.1) still reach it.
func nodeIP(i int, spread bool) string {
	if spread {
		return fmt.Sprintf("127.0.0.%d", i+2)
	}
	return "127.0.0.1"
}

func startRinglogCluster(ctx context.Context, bin, runDir string, spread bool) (*cluster, error) {
	c := &cluster{name: "ringlog"}
	var list []string
	for i := 0; i < clusterNodes; i++ {
		list = append(list, fmt.Sprintf("%d=%s:%d/%s:%d", i+1, nodeIP(i, spread), hwClusterPort+i, nodeIP(i, spread), hwClusterPort+10+i))
	}
	for i := 0; i < clusterNodes; i++ {
		n := &clusterNode{id: int32(i + 1), addr: fmt.Sprintf("%s:%d", nodeIP(i, spread), hwClusterPort+i), ip: nodeIP(i, spread),
			peerAddr: fmt.Sprintf("%s:%d", nodeIP(i, spread), hwClusterPort+10+i)}
		dir := filepath.Join(runDir, fmt.Sprintf("ringlog-%d", i+1))
		n.launch = func() error {
			cmd := exec.Command(bin, "start", "--node-id", strconv.Itoa(int(n.id)), "--listen", n.addr, "--cluster", strings.Join(list, ","),
				"--election-timeout-ms", "500", "--heartbeat-ms", "50", "--offsets-partitions", "4",
				"--group-initial-rebalance-delay-ms", "0", "--data", dir)
			if spread {
				cmd.Args = append(cmd.Args, "--peer-bind", n.ip)
			}
			lf, err := os.OpenFile(dir+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return err
			}
			cmd.Stdout, cmd.Stderr = lf, lf
			pr, err := startProc(cmd)
			if err != nil {
				lf.Close()
				return err
			}
			n.proc, n.logFile = pr, lf
			pr.logs, pr.ports = []string{lf.Name()}, []string{n.addr, n.peerAddr}
			return waitPort(ctx, pr, n.addr, 20*time.Second)
		}
		c.nodes = append(c.nodes, n)
	}
	if err := c.checkPortsFree(); err != nil {
		return nil, err
	}
	for _, n := range c.nodes {
		if err := n.launch(); err != nil {
			c.stop()
			return nil, fmt.Errorf("start ringlog node %d (run directory %s): %w", n.id, runDir, err)
		}
	}
	return c, nil
}

// startKafkaCluster formats and starts three combined KRaft nodes with small
// heaps. Nothing in the configuration ever deletes a log segment (Kafka on Windows
// shuts down when it does).
func startKafkaCluster(ctx context.Context, data, runDir string) (*cluster, error) {
	home := kafkaHome(data)
	if _, err := os.Stat(filepath.Join(home, "libs")); err != nil {
		return nil, fmt.Errorf("Kafka not found at %s: run scripts/fetch-kafka.sh", home)
	}
	c := &cluster{name: "kafka"}
	var voters []string
	for i := 0; i < clusterNodes; i++ {
		voters = append(voters, fmt.Sprintf("%d@127.0.0.1:%d", i+1, kafkaClusterPort+10+i))
	}
	var id [16]byte
	rand.Read(id[:])
	clusterID := base64.RawURLEncoding.EncodeToString(id[:])
	for i := 0; i < clusterNodes; i++ {
		n := &clusterNode{id: int32(i + 1), addr: fmt.Sprintf("127.0.0.1:%d", kafkaClusterPort+i), peerAddr: fmt.Sprintf("127.0.0.1:%d", kafkaClusterPort+10+i)}
		logDir := filepath.Join(runDir, fmt.Sprintf("kafka-%d-logs", i+1))
		os.MkdirAll(logDir, 0o755)
		props := fmt.Sprintf(`process.roles=broker,controller
node.id=%[1]d
controller.quorum.voters=%[2]s
listeners=PLAINTEXT://%[3]s,CONTROLLER://127.0.0.1:%[4]d
advertised.listeners=PLAINTEXT://%[3]s
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=%[5]s
num.partitions=1
default.replication.factor=3
min.insync.replicas=2
auto.create.topics.enable=false
offsets.topic.replication.factor=3
offsets.topic.num.partitions=4
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
share.coordinator.state.topic.replication.factor=3
share.coordinator.state.topic.min.isr=2
group.initial.rebalance.delay.ms=0
log.retention.ms=-1
log.retention.bytes=-1
log.segment.bytes=1073741824
`, i+1, strings.Join(voters, ","), n.addr, kafkaClusterPort+10+i, filepath.ToSlash(filepath.Join(runDir, fmt.Sprintf("kafka-%d-data", i+1))))
		propsPath := filepath.Join(runDir, fmt.Sprintf("kafka-%d.properties", i+1))
		if err := os.WriteFile(propsPath, []byte(props), 0o644); err != nil {
			return nil, err
		}
		format := javaCmd(ctx, data, "128m", "kafka.tools.StorageTool", "format", "-t", clusterID, "-c", propsPath)
		if out, err := format.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("kafka-storage format (node %d): %v\n%s", i+1, err, out)
		}
		n.launch = func() error {
			cmd := exec.Command(javaExe(), "-Xms128m", "-Xmx256m", "-server", "-XX:+UseG1GC", "-Djava.awt.headless=true",
				"-Dkafka.logs.dir="+logDir,
				"-Dlog4j2.configurationFile="+fileURL(filepath.Join(home, "config", "log4j2.yaml")),
				"-cp", filepath.Join(home, "libs", "*"), "kafka.Kafka", propsPath)
			lf, err := os.OpenFile(filepath.Join(runDir, fmt.Sprintf("kafka-%d-stdout.log", n.id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return err
			}
			cmd.Stdout, cmd.Stderr = lf, lf
			pr, err := startProc(cmd)
			if err != nil {
				lf.Close()
				return err
			}
			n.proc, n.logFile = pr, lf
			pr.logs, pr.ports = []string{lf.Name(), filepath.Join(logDir, "server.log")}, []string{n.addr, n.peerAddr}
			return nil // a node of a quorum only opens its broker port once the quorum exists
		}
		c.nodes = append(c.nodes, n)
	}
	if err := c.checkPortsFree(); err != nil {
		return nil, err
	}
	for _, n := range c.nodes {
		if err := n.launch(); err != nil {
			c.stop()
			return nil, fmt.Errorf("start kafka node %d: %w", n.id, err)
		}
	}
	for _, n := range c.nodes {
		if err := waitPort(ctx, n.proc, n.addr, 120*time.Second); err != nil {
			c.stop()
			return nil, fmt.Errorf("kafka node %d (run directory %s): %w", n.id, runDir, err)
		}
	}
	return c, nil
}

// restart brings a killed node back and waits for its client port.
func (c *cluster) restart(ctx context.Context, n *clusterNode) error {
	if err := n.launch(); err != nil {
		return err
	}
	return waitPort(ctx, n.proc, n.addr, 120*time.Second)
}

// ---------------------------------------------------------------- the failover cell

const (
	failoverCount  = 300
	failoverPaceMs = 20
	// The leader is killed once the log shows the client is in mid-stream: at
	// least this many records written, and well short of all of them.
	failoverKillAfter = 30
)

// progress returns the partition's current end offset, or -1 if it cannot be read
// right now.
func (c *cluster) progress(ctx context.Context, adm *kadm.Client, topic string) int64 {
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	offs, err := adm.ListEndOffsets(tctx, topic)
	if err != nil {
		return -1
	}
	if o, ok := offs.Lookup(topic, 0); ok && o.Err == nil {
		return o.Offset
	}
	return -1
}

