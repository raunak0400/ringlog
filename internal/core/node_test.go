package core

import (
	"bytes"
	"encoding/binary"
	"os"
	"strings"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/testreport"
	"github.com/raunak0400/ringlog/kmsg"
)

func TestApiVersionsIsTheHandlerTable(t *testing.T) {
	h := newHarness(t)
	for _, version := range []int16{0, 2, 3, 5} {
		req := &kmsg.ApiVersionsRequest{}
		req.SetDefaults()
		req.ClientSoftwareName, req.ClientSoftwareVersion = "test", "1"
		resp := call[*kmsg.ApiVersionsResponse](h, version, req)
		served := ServedAPIs()
		if resp.ErrorCode != 0 || len(resp.ApiKeys) != len(served) {
			t.Fatalf("v%d: error %d, %d keys, want %d", version, resp.ErrorCode, len(resp.ApiKeys), len(served))
		}
		for i, a := range served {
			got := resp.ApiKeys[i]
			if got.ApiKey != a.Key || got.MinVersion != a.Min || got.MaxVersion != a.Max {
				t.Errorf("v%d: advertised %+v, table says %+v", version, got, a)
			}
		}
	}
}

// TestServedRangesAreRealAndDocumented ties the three statements of "what the
// broker serves" together: the handler table, Kafka's definitions, and the
// committed protocol/SUPPORTED.md.
func TestServedRangesAreRealAndDocumented(t *testing.T) {
	prev := int16(-1)
	for _, a := range ServedAPIs() {
		def, ok := kmsg.LookupAPI(a.Key)
		if !ok || a.Min < def.MinVersion || a.Max > def.MaxVersion || a.Min > a.Max {
			t.Errorf("%s: serves %d-%d but Kafka 4.4.0 defines %d-%d", a.Name, a.Min, a.Max, def.MinVersion, def.MaxVersion)
		}
		if def.Unstable && a.Max == def.MaxVersion {
			t.Errorf("%s: serves a version Kafka marks unstable", a.Name)
		}
		if a.Key <= prev {
			t.Errorf("table not in key order at %s", a.Name)
		}
		prev = a.Key
		for v := def.MinVersion; v <= def.MaxVersion; v++ {
			if Serves(a.Key, v) != (v >= a.Min && v <= a.Max) {
				t.Errorf("Serves(%s, %d) disagrees with the table", a.Name, v)
			}
		}
	}
	doc, err := os.ReadFile("../../protocol/SUPPORTED.md")
	if err != nil {
		t.Fatal(err)
	}
	testreport.Section(t, "protocol", "served_apis", ServedAPIs())
	if strings.ReplaceAll(string(doc), "\r\n", "\n") != SupportedMarkdown() {
		t.Error("protocol/SUPPORTED.md is stale: regenerate it with `ringlog api-versions --markdown`")
	}
}

func TestUnsupportedVersions(t *testing.T) {
	// A future ApiVersions version gets an answer the client can read: version 0,
	// error UNSUPPORTED_VERSION, and the supported ranges.
	fake := make([]byte, 12)
	binary.BigEndian.PutUint16(fake[0:], uint16(kmsg.KeyApiVersions))
	binary.BigEndian.PutUint16(fake[2:], 99)
	binary.BigEndian.PutUint32(fake[4:], 77)
	req, err := ParseRequest(1, fake)
	if err != nil || !req.Unsupported || req.Version != 0 || req.CorrelationID != 77 {
		t.Fatalf("ApiVersions v99: %+v %v", req, err)
	}
	h := newHarness(t)
	h.sent[77] = sentReq{kmsg.KeyApiVersions, 0}
	h.n.Handle(h.now, req)
	out := h.end()
	if len(out) != 1 || out[0].body.(*kmsg.ApiVersionsResponse).ErrorCode != errUnsupportedVersion ||
		len(out[0].body.(*kmsg.ApiVersionsResponse).ApiKeys) == 0 {
		t.Fatalf("answer to ApiVersions v99: %+v", out)
	}
	// Any other unserved key or version is refused outright.
	for _, c := range []struct{ key, version int16 }{{kmsg.KeyProduce, 2}, {kmsg.KeyFetch, 19}, {kmsg.KeyJoinGroup, 4}, {kmsg.KeyEndTxn, 3}, {999, 0}} {
		binary.BigEndian.PutUint16(fake[0:], uint16(c.key))
		binary.BigEndian.PutUint16(fake[2:], uint16(c.version))
		if _, err := ParseRequest(1, fake); err == nil {
			t.Errorf("key %d v%d was accepted", c.key, c.version)
		}
	}
	// Garbage after a valid request is an error, not ignored.
	good := frame(kmsg.KeyMetadata, 9, 1, &kmsg.MetadataRequest{})
	if _, err := ParseRequest(1, append(good, 0)); err == nil {
		t.Error("trailing byte accepted")
	}
	if _, err := ParseRequest(1, good[:len(good)-1]); err == nil {
		t.Error("truncated request accepted")
	}
}

func TestTopicLifecycle(t *testing.T) {
	h := newHarness(t)
	id := h.mustCreate("orders", 3)
	if id == ([16]byte{}) {
		t.Fatal("no topic id")
	}
	cases := []struct {
		name       string
		partitions int32
		rf         int16
		config     string
		want       int16
	}{
		{"orders", 1, 1, "", errTopicAlreadyExists},
		{"bad name!", 1, 1, "", errInvalidTopic},
		{"", 1, 1, "", errInvalidTopic},
		{"p0", 0, 1, "", errInvalidPartitions},
		{"rf2", 1, 2, "", errInvalidReplicationFactor},
		{"cfg", 1, 1, "no.such.config", errInvalidConfig},
		{"compact", 1, 1, "cleanup.policy=compact", errInvalidConfig},
		{"defaults", -1, -1, "", errNone},
	}
	for _, c := range cases {
		req := &kmsg.CreateTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: c.name, NumPartitions: c.partitions, ReplicationFactor: c.rf}}}
		if c.config != "" {
			k, v, _ := strings.Cut(c.config, "=")
			req.Topics[0].Configs = []kmsg.CreateTopicsRequestCreatableTopicConfig{{Name: k, Value: kmsg.Str(v)}}
		}
		if got := call[*kmsg.CreateTopicsResponse](h, 5, req).Topics[0]; got.ErrorCode != c.want {
			t.Errorf("create %q: error %d (%v), want %d", c.name, got.ErrorCode, got.ErrorMessage, c.want)
		}
	}
	// validate_only checks but does not create.
	vo := &kmsg.CreateTopicsRequest{ValidateOnly: true, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "dry", NumPartitions: 2, ReplicationFactor: 1}}}
	if got := call[*kmsg.CreateTopicsResponse](h, 7, vo).Topics[0]; got.ErrorCode != 0 || got.NumPartitions != 2 {
		t.Errorf("validate only: %+v", got)
	}

	md := call[*kmsg.MetadataResponse](h, 12, &kmsg.MetadataRequest{}) // null topic list: all topics
	if len(md.Topics) != 2 || *md.Topics[0].Name != "orders" || *md.Topics[1].Name != "defaults" || len(md.Brokers) != 1 {
		t.Fatalf("metadata for all topics: %+v", md.Topics)
	}
	if len(md.Topics[0].Partitions) != 3 || md.Topics[0].TopicId != id || len(md.Topics[1].Partitions) != 1 {
		t.Fatalf("metadata partitions: %+v", md.Topics)
	}
	for i, p := range md.Topics[0].Partitions {
		if p.PartitionIndex != int32(i) || p.LeaderId != 1 || p.LeaderEpoch != 0 || len(p.IsrNodes) != 1 {
			t.Errorf("partition metadata: %+v", p)
		}
	}
	byName := &kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{{Name: kmsg.Str("orders")}, {Name: kmsg.Str("dry")}, {TopicId: id}}}
	md = call[*kmsg.MetadataResponse](h, 12, byName)
	if md.Topics[0].ErrorCode != 0 || md.Topics[1].ErrorCode != errUnknownTopicOrPartition || md.Topics[2].ErrorCode != 0 || *md.Topics[2].Name != "orders" {
		t.Fatalf("metadata by name and id: %+v", md.Topics)
	}
	if md = call[*kmsg.MetadataResponse](h, 6, &kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{}}); len(md.Topics) != 0 {
		t.Fatalf("an empty topic list must return no topics, got %d", len(md.Topics))
	}

	// Delete by name (v5) and by id (v6); unknown ones are errors.
	del := call[*kmsg.DeleteTopicsResponse](h, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{"defaults", "nope"}, TimeoutMs: 1000})
	if del.Responses[0].ErrorCode != 0 || del.Responses[1].ErrorCode != errUnknownTopicOrPartition {
		t.Fatalf("delete by name: %+v", del.Responses)
	}
	h.produce("orders", 0, testBatch("a", 3, 1))
	del = call[*kmsg.DeleteTopicsResponse](h, 6, &kmsg.DeleteTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.DeleteTopicsRequestDeleteTopicState{{TopicId: id}, {TopicId: [16]byte{9}}}})
	if del.Responses[0].ErrorCode != 0 || *del.Responses[0].Name != "orders" || del.Responses[1].ErrorCode != errUnknownTopicID {
		t.Fatalf("delete by id: %+v", del.Responses)
	}
	if pr := h.produce("orders", 0, testBatch("b", 1, 1)); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Fatalf("produce to a deleted topic: %d", pr.ErrorCode)
	}
	for _, p := range h.fs.Paths() {
		if strings.HasPrefix(p, "topics/") {
			t.Errorf("file left behind after topic deletion: %s", p)
		}
	}
	// Same name again is a new topic: new id, empty log.
	id2 := h.mustCreate("orders", 1)
	if id2 == id {
		t.Fatal("recreated topic reused the old id")
	}
	if pr := h.produce("orders", 0, testBatch("c", 1, 1)); pr.ErrorCode != 0 || pr.BaseOffset != 0 {
		t.Fatalf("produce to the recreated topic: %+v", pr)
	}
}

func TestTwoCreatesOfOneNameInOneBatch(t *testing.T) {
	h := newHarness(t)
	mk := func() *kmsg.CreateTopicsRequest {
		return &kmsg.CreateTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "race", NumPartitions: 1, ReplicationFactor: 1}}}
	}
	// Both arrive before either is committed, so both pass the first check; the
	// metadata log decides, and exactly one wins.
	a, b := h.send(1, 7, mk()), h.send(2, 7, mk())
	if out := h.take(); len(out) != 0 {
		t.Fatalf("a topic creation was answered before it was committed: %+v", out)
	}
	codes := map[int32]int16{}
	for _, r := range h.end() {
		codes[r.corr] = r.body.(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode
	}
	if codes[a] != 0 || codes[b] != errTopicAlreadyExists {
		t.Fatalf("outcomes: first %d, second %d", codes[a], codes[b])
	}
}

func TestProduceIsAcknowledgedOnlyAfterCommit(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	b1, b2 := testBatch("x", 3, 100), testBatch("y", 2, 200)
	c1 := h.send(1, 9, produceReq("t", 0, -1, b1))
	c2 := h.send(2, 9, produceReq("t", 0, 1, b2))
	c3 := h.send(3, 9, produceReq("t", 0, 0, testBatch("z", 1, 300)))
	// Nothing appended in this batch of events is durable yet. A fetch sees none
	// of it, and neither acks=all nor acks=1 has been answered. acks=0 never is.
	h.send(4, 12, fetchReq("t", 0, 0, 0, 0))
	early := h.take()
	if len(early) != 2 {
		t.Fatalf("expected the fetch reply and the acks=0 release before commit, got %+v", early)
	}
	for _, r := range early {
		switch {
		case r.corr == c3 && r.kind == Release:
		case r.kind == Respond:
			p := r.body.(*kmsg.FetchResponse).Responses[0].Partitions[0]
			if len(p.Records) != 0 || p.HighWatermark != 0 {
				t.Fatalf("fetch saw uncommitted data: hw %d, %d bytes", p.HighWatermark, len(p.Records))
			}
		default:
			t.Fatalf("unexpected early output %+v", r)
		}
	}
	syncs := h.fs.Syncs
	acked := map[int32]int64{}
	for _, r := range h.end() {
		acked[r.corr] = r.body.(*kmsg.ProduceResponse).Responses[0].PartitionResponses[0].BaseOffset
	}
	if len(acked) != 2 || acked[c1] != 0 || acked[c2] != 3 {
		t.Fatalf("acknowledgements after commit: %v", acked)
	}
	if h.fs.Syncs-syncs != 1 {
		t.Fatalf("three produce requests took %d syncs; group commit should need 1", h.fs.Syncs-syncs)
	}
	got := h.readAll("t", 0, 0)
	if len(got) != 3 || !bytes.Equal(got[0][record.HeaderSize:], b1[record.HeaderSize:]) {
		t.Fatalf("read back %d batches", len(got))
	}
	for i, b := range got {
		hd, err := record.Validate(b)
		if err != nil || hd.LeaderEpoch != 0 || hd.BaseOffset != []int64{0, 3, 5}[i] {
			t.Fatalf("stored batch %d: %+v %v", i, hd, err)
		}
	}
}

func TestProduceRejections(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxMessageBytes = 2000 })
	id := h.mustCreate("t", 2)
	good := testBatch("g", 2, 1)
	corrupt := append([]byte(nil), good...)
	corrupt[len(corrupt)-1] ^= 1
	oldMagic := append([]byte(nil), good...)
	oldMagic[16] = 1
	txn := append([]byte(nil), good...)
	record.SetProducer(txn, 7, 0, 0)
	binary.BigEndian.PutUint16(txn[record.OffsetAttributes:], 0x10)
	record.Seal(txn)
	noSeq := append([]byte(nil), good...)
	record.SetProducer(noSeq, 7, 0, -1)
	control := record.Build(1, true, []record.SimpleRecord{{Key: []byte{0, 0, 0, 0}}})
	big := record.Build(1, false, []record.SimpleRecord{{Value: make([]byte, 3000)}})
	cases := []struct {
		name  string
		batch []byte
		want  int16
	}{
		{"corrupt", corrupt, errCorruptMessage},
		{"truncated", good[:len(good)-3], errCorruptMessage},
		{"two batches", append(append([]byte(nil), good...), good...), errInvalidRecord},
		{"magic 1", oldMagic, errUnsupportedForMessageFmt},
		{"transactional", txn, errInvalidTxnState},
		{"producer id without a sequence", noSeq, errInvalidRecord},
		{"control", control, errInvalidRecord},
		{"too large", big, errMessageTooLarge},
	}
	for _, c := range cases {
		if pr := h.produce("t", 0, c.batch); pr.ErrorCode != c.want || pr.BaseOffset != -1 {
			t.Errorf("%s: error %d base %d, want error %d", c.name, pr.ErrorCode, pr.BaseOffset, c.want)
		}
	}
	if pr := h.produce("t", 5, good); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("partition out of range: %d", pr.ErrorCode)
	}
	if pr := h.produce("nope", 0, good); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("unknown topic: %d", pr.ErrorCode)
	}
	bad := produceReq("t", 0, 2, good)
	if pr := call[*kmsg.ProduceResponse](h, 9, bad).Responses[0].PartitionResponses[0]; pr.ErrorCode != errInvalidRequiredAcks {
		t.Errorf("acks=2: %d", pr.ErrorCode)
	}
	// Version 13 names topics by id.
	byID := &kmsg.ProduceRequest{Acks: -1, TimeoutMs: 1000, TopicData: []kmsg.ProduceRequestTopicProduceData{
		{TopicId: id, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 1, Records: testBatch("id", 1, 1)}}},
		{TopicId: [16]byte{1}, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 0, Records: testBatch("id", 1, 1)}}}}}
	resp := call[*kmsg.ProduceResponse](h, 13, byID)
	if resp.Responses[0].PartitionResponses[0].ErrorCode != 0 || resp.Responses[0].TopicId != id ||
		resp.Responses[1].PartitionResponses[0].ErrorCode != errUnknownTopicID {
		t.Errorf("produce by topic id: %+v", resp.Responses)
	}
	// None of the rejected batches reached the log.
	if n := len(h.readAll("t", 0, 0)); n != 0 {
		t.Errorf("partition 0 holds %d batches after only rejected produces", n)
	}
	// acks=0 with an error: the connection is closed, since no response can say so.
	h.send(9, 9, produceReq("t", 0, 0, corrupt))
	if out := h.take(); len(out) != 1 || out[0].kind != Close || out[0].conn != 9 {
		t.Errorf("acks=0 with a corrupt batch: %+v", out)
	}
	h.end()
}

func TestLongPollFetch(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 2)
	// Parked: nothing to read, willing to wait.
	c1 := h.send(1, 12, fetchReq("t", 0, 0, 500, 1))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("fetch on an empty partition answered immediately: %+v", out)
	}
	if at, ok := h.n.NextDeadline(); !ok || at != h.now.Mono+500*Millisecond {
		t.Fatalf("next deadline %d %v, want the fetch's max wait", at-h.now.Mono, ok)
	}
	// A produce to another partition does not wake it.
	h.advance(100)
	h.send(2, 9, produceReq("t", 1, -1, testBatch("other", 1, 1)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("produce to another partition: %+v", out)
	}
	// A produce to its partition completes it, in the same batch that commits the data.
	h.advance(100)
	b := testBatch("data", 2, 5)
	h.send(2, 9, produceReq("t", 0, -1, b))
	out := h.end()
	var fetched *kmsg.FetchResponsePartitionData
	for _, r := range out {
		if r.corr == c1 {
			fetched = &r.body.(*kmsg.FetchResponse).Responses[0].Partitions[0]
		}
	}
	if len(out) != 2 || fetched == nil || !bytes.Equal(fetched.Records[record.HeaderSize:], b[record.HeaderSize:]) || fetched.HighWatermark != 2 {
		t.Fatalf("long poll was not completed by the produce: %+v", out)
	}
	// Deadline: answered empty, at the deadline and not before.
	c2 := h.send(1, 12, fetchReq("t", 0, 2, 300, 1))
	h.end()
	h.advance(299)
	if out := h.tick(); len(out) != 0 {
		t.Fatalf("fetch answered before its deadline: %+v", out)
	}
	h.advance(1)
	out = h.tick()
	if len(out) != 1 || out[0].corr != c2 || len(out[0].body.(*kmsg.FetchResponse).Responses[0].Partitions[0].Records) != 0 {
		t.Fatalf("fetch at its deadline: %+v", out)
	}
	// min_bytes larger than what arrives: keeps waiting, then returns what there is.
	c3 := h.send(1, 12, fetchReq("t", 0, 2, 400, 100_000))
	h.end()
	h.send(2, 9, produceReq("t", 0, -1, testBatch("small", 1, 9)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("fetch with a large min_bytes answered early: %+v", out)
	}
	h.advance(400)
	out = h.tick()
	if len(out) != 1 || out[0].corr != c3 || len(out[0].body.(*kmsg.FetchResponse).Responses[0].Partitions[0].Records) == 0 {
		t.Fatalf("fetch with a large min_bytes at its deadline: %+v", out)
	}
	// A closed connection leaves nothing parked behind.
	h.send(7, 12, fetchReq("t", 0, 3, 60_000, 1))
	h.end()
	h.n.Handle(h.now, ConnClosed{Conn: 7})
	h.send(2, 9, produceReq("t", 0, -1, testBatch("late", 1, 9)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("a closed connection's fetch was answered: %+v", out)
	}
	for _, p := range h.n.allPartitions() {
		if len(p.fetchWaits) != 0 || len(p.produceWaits) != 0 {
			t.Fatalf("partition still holds %d fetch and %d produce waiters", len(p.fetchWaits), len(p.produceWaits))
		}
	}
	if len(h.n.conns) != 0 {
		t.Fatalf("%d connections still have a parked request", len(h.n.conns))
	}
	if _, ok := h.n.NextDeadline(); !ok {
		t.Fatal("the retention timer should always be scheduled")
	}
}

