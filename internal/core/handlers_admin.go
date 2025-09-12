package core

import (
	"sort"
	"strconv"

	"github.com/raunak0400/ringlog/kmsg"
)

const noAuthorizedOperations = -2147483648 // "not requested": Ringlog has no ACLs

func (n *Node) brokers() []kmsg.MetadataResponseBroker {
	out := make([]kmsg.MetadataResponseBroker, 0, len(n.voters))
	for _, id := range n.voters {
		host, port, _ := n.peerAddr(id)
		out = append(out, kmsg.MetadataResponseBroker{NodeId: id, Host: host, Port: port})
	}
	return out
}

// replicas is the replica set of every partition: every node (DESIGN.md 6.1).
func (n *Node) replicas() []int32 { return append([]int32(nil), n.voters...) }

// clusterIDOrNil is the cluster id, or nil while no metadata leader has named the
// cluster yet (the first moments of a new cluster).
func (n *Node) clusterIDOrNil() *string {
	if n.clusterID == "" {
		return nil
	}
	return kmsg.Str(n.clusterID)
}

func (n *Node) handleMetadata(req *Request) {
	body := req.Body.(*kmsg.MetadataRequest)
	resp := &kmsg.MetadataResponse{}
	resp.SetDefaults()
	resp.Brokers = n.brokers()
	resp.ClusterId = n.clusterIDOrNil()
	resp.ControllerId = n.controllerID()
	resp.Topics = []kmsg.MetadataResponseTopic{}
	describe := func(t *topic) kmsg.MetadataResponseTopic {
		var mt kmsg.MetadataResponseTopic
		mt.SetDefaults()
		mt.Name, mt.TopicId, mt.IsInternal = kmsg.Str(t.name), t.id, t.internal
		mt.Partitions = make([]kmsg.MetadataResponsePartition, len(t.parts))
		for i, p := range t.parts {
			mp := &mt.Partitions[i]
			mp.SetDefaults()
			mp.PartitionIndex = p.index
			mp.LeaderId, mp.LeaderEpoch = p.leaderID(), p.epoch
			mp.ReplicaNodes, mp.IsrNodes, mp.OfflineReplicas = n.replicas(), n.replicas(), []int32{}
			switch {
			case p.failed:
				mp.ErrorCode = errKafkaStorageError
			case mp.LeaderId < 0:
				mp.ErrorCode = errLeaderNotAvailable // an election is in progress
			}
		}
		return mt
	}
	if body.Topics == nil && !n.cfg.TestPlantMapOrder {
		// A null list asks for every topic.
		for _, t := range n.meta.topics {
			resp.Topics = append(resp.Topics, describe(t))
		}
	}
	if body.Topics == nil && n.cfg.TestPlantMapOrder {
		for _, t := range n.meta.byName { // detlint:ordered it is not: this is the planted bug behind Config.TestPlantMapOrder
			resp.Topics = append(resp.Topics, describe(t))
		}
	}
	for _, want := range body.Topics {
		var t *topic
		var mt kmsg.MetadataResponseTopic
		mt.SetDefaults()
		mt.Partitions = []kmsg.MetadataResponsePartition{}
		switch {
		case want.Name != nil:
			mt.Name = want.Name
			if t = n.meta.byName[*want.Name]; t == nil {
				// Topics are not created on demand (Kafka with
				// auto.create.topics.enable=false behaves the same way).
				mt.ErrorCode = errUnknownTopicOrPartition
				if !validTopicName(*want.Name) {
					mt.ErrorCode = errInvalidTopic
				}
			}
		case req.Version >= 12:
			mt.TopicId = want.TopicId
			if t = n.meta.byID[want.TopicId]; t == nil {
				mt.ErrorCode = errUnknownTopicID
			}
		default:
			mt.Name, mt.ErrorCode = kmsg.Str(""), errInvalidTopic
		}
		if t != nil {
			mt = describe(t)
		}
		resp.Topics = append(resp.Topics, mt)
	}
	n.reply(req, resp)
}

