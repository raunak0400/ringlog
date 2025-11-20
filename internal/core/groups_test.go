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

