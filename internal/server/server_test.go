package server

import (
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/kmsg"
)

func startTest(t *testing.T, dir string) *Server {
	t.Helper()
	cc := core.DefaultConfig()
	srv, err := Start(Config{Listen: "127.0.0.1:0", DataDir: dir, Core: cc, MaxRequestBytes: 1 << 20,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// client is a minimal Kafka client over a real socket, built on the generated codec.
type client struct {
	t    *testing.T
	nc   net.Conn
	corr int32
}

func dial(t *testing.T, srv *Server) *client {
	t.Helper()
	nc, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &client{t: t, nc: nc}
}

func (c *client) send(version int16, body kmsg.Message) int32 {
	c.t.Helper()
	key := body.(interface{ APIKey() int16 }).APIKey()
	c.corr++
	w := kmsg.Writer{B: make([]byte, 4)}
	hdr := kmsg.RequestHeader{RequestApiKey: key, RequestApiVersion: version, CorrelationId: c.corr, ClientId: kmsg.Str("server-test")}
	hdr.Encode(&w, kmsg.RequestHeaderVersion(key, version))
	body.Encode(&w, version)
	binary.BigEndian.PutUint32(w.B, uint32(len(w.B)-4))
	if _, err := c.nc.Write(w.B); err != nil {
		c.t.Fatal(err)
	}
	return c.corr
}

// recv reads one response frame and decodes it as the response to (key, version).
func (c *client) recv(key, version int16, into kmsg.Message) int32 {
	c.t.Helper()
	c.nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	var size [4]byte
	if _, err := io.ReadFull(c.nc, size[:]); err != nil {
		c.t.Fatalf("reading a response: %v", err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(c.nc, buf); err != nil {
		c.t.Fatal(err)
	}
	r := kmsg.NewReader(buf)
	var hdr kmsg.ResponseHeader
	hdr.Decode(r, kmsg.ResponseHeaderVersion(key, version))
	into.Decode(r, version)
	if r.Err() != nil || r.Remaining() != 0 {
		c.t.Fatalf("response does not decode: %v, %d bytes left", r.Err(), r.Remaining())
	}
	return hdr.CorrelationId
}

func (c *client) closed() bool {
	c.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var b [1]byte
	_, err := c.nc.Read(b[:])
	return err == io.EOF || (err != nil && !err.(net.Error).Timeout())
}

func batch(tag string) []byte {
	return record.Build(time.Now().UnixMilli(), false, []record.SimpleRecord{{Key: []byte(tag), Value: []byte("value of " + tag)}})
}

func produce(topic string, acks int16, b []byte) *kmsg.ProduceRequest {
	return &kmsg.ProduceRequest{Acks: acks, TimeoutMs: 5000, TopicData: []kmsg.ProduceRequestTopicProduceData{{
		Name: topic, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 0, Records: b}}}}}
}

func fetch(topic string, offset int64, waitMs int32) *kmsg.FetchRequest {
	req := &kmsg.FetchRequest{}
	req.SetDefaults()
	req.MaxWaitMs, req.MinBytes, req.MaxBytes, req.SessionEpoch = waitMs, 1, 1<<20, -1
	p := kmsg.FetchRequestFetchPartition{}
	p.SetDefaults()
	p.FetchOffset, p.PartitionMaxBytes = offset, 1<<20
	req.Topics = []kmsg.FetchRequestFetchTopic{{Topic: topic, Partitions: []kmsg.FetchRequestFetchPartition{p}}}
	return req
}

