package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/raunak0400/ringlog/internal/testreport"
	"github.com/raunak0400/ringlog/kmsg"
)

func groupConfig(c *Config) {
	c.GroupInitialRebalanceDelayMs = 0
	c.OffsetsPartitions = 2
}

func joinReq(group, member string, protocols ...string) *kmsg.JoinGroupRequest {
	req := &kmsg.JoinGroupRequest{GroupId: group, SessionTimeoutMs: 10_000, RebalanceTimeoutMs: 30_000, MemberId: member, ProtocolType: "consumer"}
	for _, p := range protocols {
		req.Protocols = append(req.Protocols, kmsg.JoinGroupRequestProtocol{Name: p, Metadata: []byte("sub-" + p)})
	}
	return req
}

// newMemberID does the first half of a KIP-394 join: ask with no id, get one back.
func (h *harness) newMemberID(group string) string {
	h.t.Helper()
	r := call[*kmsg.JoinGroupResponse](h, 9, joinReq(group, "", "range"))
	if r.ErrorCode != errMemberIDRequired || r.MemberId == "" {
		h.t.Fatalf("first JoinGroup: %+v", r)
	}
	return r.MemberId
}

func syncReq(group, member string, generation int32, assignments map[string]string) *kmsg.SyncGroupRequest {
	req := &kmsg.SyncGroupRequest{GroupId: group, GenerationId: generation, MemberId: member,
		ProtocolType: kmsg.Str("consumer"), ProtocolName: kmsg.Str("range")}
	for _, m := range sortedKeys(assignments) {
		req.Assignments = append(req.Assignments, kmsg.SyncGroupRequestAssignment{MemberId: m, Assignment: []byte(assignments[m])})
	}
	return req
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func heartbeat(h *harness, group, member string, generation int32) int16 {
	return call[*kmsg.HeartbeatResponse](h, 4, &kmsg.HeartbeatRequest{GroupId: group, GenerationId: generation, MemberId: member}).ErrorCode
}

func commitReq(group, member string, generation int32, topic string, partition int32, offset int64) *kmsg.OffsetCommitRequest {
	return &kmsg.OffsetCommitRequest{GroupId: group, GenerationIdOrMemberEpoch: generation, MemberId: member,
		Topics: []kmsg.OffsetCommitRequestTopic{{Name: topic, Partitions: []kmsg.OffsetCommitRequestPartition{
			{PartitionIndex: partition, CommittedOffset: offset, CommittedLeaderEpoch: -1, CommittedMetadata: kmsg.Str("m")}}}}}
}

func (h *harness) commit(group, topic string, partition int32, offset int64) int16 {
	h.t.Helper()
	return call[*kmsg.OffsetCommitResponse](h, 8, commitReq(group, "", -1, topic, partition, offset)).Topics[0].Partitions[0].ErrorCode
}

func (h *harness) committed(group, topic string, partition int32) int64 {
	h.t.Helper()
	req := &kmsg.OffsetFetchRequest{GroupId: group, Topics: []kmsg.OffsetFetchRequestTopic{{Name: topic, PartitionIndexes: []int32{partition}}}}
	r := call[*kmsg.OffsetFetchResponse](h, 7, req)
	if r.ErrorCode != 0 || r.Topics[0].Partitions[0].ErrorCode != 0 {
		h.t.Fatalf("OffsetFetch: %+v", r)
	}
	return r.Topics[0].Partitions[0].CommittedOffset
}

func TestCommittedOffsets(t *testing.T) {
	h := newHarness(t, groupConfig)
	id := h.mustCreate("t", 3)
	if got := h.committed("g", "t", 0); got != -1 {
		t.Fatalf("offset of a group that never committed: %d", got)
	}
	// The commit is answered only once its record is committed, and only then visible.
	c := h.send(1, 8, commitReq("g", "", -1, "t", 0, 42))
	h.send(2, 7, &kmsg.OffsetFetchRequest{GroupId: "g", Topics: []kmsg.OffsetFetchRequestTopic{{Name: "t", PartitionIndexes: []int32{0}}}})
	early := h.take()
	if len(early) != 1 || early[0].body.(*kmsg.OffsetFetchResponse).Topics[0].Partitions[0].CommittedOffset != -1 {
		t.Fatalf("before the commit was durable: %+v", early)
	}
	if out := h.end(); len(out) != 1 || out[0].corr != c || out[0].body.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode != 0 {
		t.Fatalf("commit response: %+v", out)
	}
	if got := h.committed("g", "t", 0); got != 42 {
		t.Fatalf("committed offset %d, want 42", got)
	}
	h.commit("g", "t", 0, 57)
	h.commit("g", "t", 2, 9)
	h.commit("other", "t", 0, 1)
	// Rejections.
	if code := h.commit("g", "nope", 0, 1); code != errUnknownTopicOrPartition {
		t.Errorf("commit for an unknown topic: %d", code)
	}
	if code := h.commit("g", "t", 7, 1); code != errUnknownTopicOrPartition {
		t.Errorf("commit for an unknown partition: %d", code)
	}
	long := commitReq("g", "", -1, "t", 1, 5)
	long.Topics[0].Partitions[0].CommittedMetadata = kmsg.Str(strings.Repeat("x", 5000))
	if code := call[*kmsg.OffsetCommitResponse](h, 8, long).Topics[0].Partitions[0].ErrorCode; code != errOffsetMetadataTooLarge {
		t.Errorf("oversized metadata: %d", code)
	}
	if code := call[*kmsg.OffsetCommitResponse](h, 8, commitReq("g", "ghost", 3, "t", 0, 1)).Topics[0].Partitions[0].ErrorCode; code != errUnknownMemberID && code != errIllegalGeneration {
		t.Errorf("commit from a member the group does not have: %d", code)
	}
	check := func(what string) {
		t.Helper()
		if a, b, c, d := h.committed("g", "t", 0), h.committed("g", "t", 2), h.committed("g", "t", 1), h.committed("other", "t", 0); a != 57 || b != 9 || c != -1 || d != 1 {
			t.Fatalf("%s: offsets %d %d %d %d, want 57 9 -1 1", what, a, b, c, d)
		}
		// Every offset of a group (null topic list), by name and, at v10, by topic id.
		all := call[*kmsg.OffsetFetchResponse](h, 8, &kmsg.OffsetFetchRequest{Groups: []kmsg.OffsetFetchRequestGroup{{GroupId: "g"}, {GroupId: "nobody"}}})
		if len(all.Groups) != 2 || len(all.Groups[0].Topics) != 1 || len(all.Groups[0].Topics[0].Partitions) != 2 ||
			all.Groups[0].Topics[0].Partitions[1].CommittedOffset != 9 || len(all.Groups[1].Topics) != 0 {
			t.Fatalf("%s: fetch of all offsets: %+v", what, all.Groups)
		}
		byID := call[*kmsg.OffsetFetchResponse](h, 10, &kmsg.OffsetFetchRequest{Groups: []kmsg.OffsetFetchRequestGroup{{GroupId: "g", MemberEpoch: -1,
			Topics: []kmsg.OffsetFetchRequestTopics{{TopicId: id, PartitionIndexes: []int32{0}}, {TopicId: [16]byte{1}, PartitionIndexes: []int32{0}}}}}})
		ts := byID.Groups[0].Topics
		if ts[0].TopicId != id || ts[0].Partitions[0].CommittedOffset != 57 || ts[1].Partitions[0].ErrorCode != errUnknownTopicID {
			t.Fatalf("%s: fetch by topic id: %+v", what, ts)
		}
	}
	check("live")
	h.restart()
	check("after a clean restart")
	h.crash(3, true)
	check("after a crash")
	// A commit by topic id (v10).
	byID := &kmsg.OffsetCommitRequest{GroupId: "g", GenerationIdOrMemberEpoch: -1, Topics: []kmsg.OffsetCommitRequestTopic{
		{TopicId: id, Partitions: []kmsg.OffsetCommitRequestPartition{{PartitionIndex: 1, CommittedOffset: 77, CommittedLeaderEpoch: -1}}},
		{TopicId: [16]byte{9}, Partitions: []kmsg.OffsetCommitRequestPartition{{PartitionIndex: 0, CommittedOffset: 1}}}}}
	r := call[*kmsg.OffsetCommitResponse](h, 10, byID)
	if r.Topics[0].Partitions[0].ErrorCode != 0 || r.Topics[1].Partitions[0].ErrorCode != errUnknownTopicID || h.committed("g", "t", 1) != 77 {
		t.Fatalf("commit by topic id: %+v", r.Topics)
	}
	// The offsets topic is the broker's: visible as internal, closed to clients.
	md := call[*kmsg.MetadataResponse](h, 12, &kmsg.MetadataRequest{})
	internal := 0
	for _, mt := range md.Topics {
		if *mt.Name == offsetsTopicName && mt.IsInternal && len(mt.Partitions) == 2 {
			internal++
		}
	}
	if internal != 1 {
		t.Fatalf("metadata does not list the offsets topic as internal: %+v", md.Topics)
	}
	if pr := h.produce(offsetsTopicName, 0, testBatch("x", 1, 1)); pr.ErrorCode != errInvalidTopic {
		t.Errorf("client produce to the offsets topic: %d", pr.ErrorCode)
	}
	del := call[*kmsg.DeleteTopicsResponse](h, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{offsetsTopicName}, TimeoutMs: 100})
	if del.Responses[0].ErrorCode != errInvalidTopic {
		t.Errorf("deleting the offsets topic: %d", del.Responses[0].ErrorCode)
	}
}

