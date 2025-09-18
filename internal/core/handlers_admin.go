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

func (n *Node) handleCreateTopics(req *Request) {
	body := req.Body.(*kmsg.CreateTopicsRequest)
	resp := &kmsg.CreateTopicsResponse{}
	resp.SetDefaults()
	resp.Topics = make([]kmsg.CreateTopicsResponseCreatableTopicResult, len(body.Topics))
	op := &pendingOp{n: n, req: req}
	seen := map[string]bool{}
	for i := range body.Topics {
		in := &body.Topics[i]
		out := &resp.Topics[i]
		out.SetDefaults()
		out.Name = in.Name
		out.NumPartitions, out.ReplicationFactor = -1, -1
		fail := func(code int16, msg string) {
			out.ErrorCode, out.ErrorMessage = code, kmsg.Str(msg)
		}
		rec := &kmsg.MetaTopicCreated{Name: in.Name, NumPartitions: in.NumPartitions, ReplicationFactor: in.ReplicationFactor}
		if !n.isController() {
			fail(errNotController, "This node is not the metadata leader.")
			continue
		}
		nodes := int16(len(n.voters))
		if len(in.Assignments) > 0 && nodes > 1 {
			// Every partition lives on every node; an assignment can only say how
			// many partitions there are.
			if in.NumPartitions != -1 || in.ReplicationFactor != -1 {
				fail(errInvalidRequest, "Both numPartitions or replicationFactor and replicasAssignments were set.")
				continue
			}
			valid := true
			got := map[int32]bool{}
			for _, a := range in.Assignments {
				valid = valid && len(a.BrokerIds) > 0 && !got[a.PartitionIndex] && a.PartitionIndex >= 0 && int(a.PartitionIndex) < len(in.Assignments)
				for _, b := range a.BrokerIds {
					_, _, known := n.peerAddr(b)
					valid = valid && known
				}
				got[a.PartitionIndex] = true
			}
			if !valid {
				fail(errInvalidReplicaAssignment, "The assignment must name partitions 0..n-1 once each, on nodes of this cluster.")
				continue
			}
			rec.NumPartitions, rec.ReplicationFactor = int32(len(in.Assignments)), nodes
		} else if len(in.Assignments) > 0 {
			// A manual assignment decides the partition count; with one node the
			// only valid assignment puts every partition on it.
			if in.NumPartitions != -1 || in.ReplicationFactor != -1 {
				fail(errInvalidRequest, "Both numPartitions or replicationFactor and replicasAssignments were set.")
				continue
			}
			valid := true
			got := map[int32]bool{}
			for _, a := range in.Assignments {
				if len(a.BrokerIds) != 1 || a.BrokerIds[0] != n.cfg.NodeID || got[a.PartitionIndex] ||
					a.PartitionIndex < 0 || int(a.PartitionIndex) >= len(in.Assignments) {
					valid = false
				}
				got[a.PartitionIndex] = true
			}
			if !valid {
				fail(errInvalidReplicaAssignment, "The assignment must place each partition 0..n-1 on exactly the one node of this cluster.")
				continue
			}
			rec.NumPartitions, rec.ReplicationFactor = int32(len(in.Assignments)), 1
		}
		if rec.NumPartitions == -1 {
			rec.NumPartitions = n.cfg.DefaultPartitions
		}
		tooManyReplicas := rec.ReplicationFactor > nodes
		if rec.ReplicationFactor == -1 || (rec.ReplicationFactor >= 1 && rec.ReplicationFactor < nodes) {
			// Every partition is replicated on every node: a request for fewer
			// replicas gets more, and the response says how many (DESIGN.md 6.1).
			rec.ReplicationFactor = nodes
		}
		for _, c := range in.Configs {
			if c.Value != nil {
				rec.Configs = append(rec.Configs, kmsg.MetaTopicCreatedMetaTopicConfig{Name: c.Name, Value: *c.Value})
			}
		}
		sortConfigs(rec.Configs)
		_, cfgErr := topicLogConfig(n.cfg.Log, rec.Configs)
		switch {
		case !validTopicName(in.Name):
			fail(errInvalidTopic, "Topic name is invalid: it must be 1 to 249 characters of ASCII letters, digits, '.', '_' and '-'.")
		case seen[in.Name]:
			fail(errInvalidRequest, "Duplicate topic name in request.")
		case n.meta.byName[in.Name] != nil:
			fail(errTopicAlreadyExists, "Topic '"+in.Name+"' already exists.")
		case in.Name == offsetsTopicName:
			fail(errInvalidTopic, "The offsets topic is created by the broker.")
		case rec.NumPartitions < 1:
			fail(errInvalidPartitions, "Number of partitions must be larger than 0.")
		case tooManyReplicas || rec.ReplicationFactor != nodes:
			fail(errInvalidReplicationFactor, "Replication factor: "+strconv.Itoa(int(in.ReplicationFactor))+" larger than available brokers: "+strconv.Itoa(int(nodes))+".")
		case cfgErr != nil:
			fail(errInvalidConfig, cfgErr.Error())
		}
		seen[in.Name] = true
		if out.ErrorCode != errNone {
			continue
		}
		out.NumPartitions, out.ReplicationFactor = rec.NumPartitions, rec.ReplicationFactor
		if body.ValidateOnly {
			continue
		}
		rec.TopicId = n.newTopicID()
		op.waiting++
		n.propose(recTopicCreated, rec, func(code int16) {
			if code == errNone {
				t := n.meta.byID[rec.TopicId]
				out.TopicId = rec.TopicId
				out.Configs = []kmsg.CreateTopicsResponseCreatableTopicConfigs{}
				for _, c := range n.effectiveConfigs(t) {
					source := int8(5) // DEFAULT_CONFIG
					if c.override {
						source = 1 // DYNAMIC_TOPIC_CONFIG
					}
					out.Configs = append(out.Configs, kmsg.CreateTopicsResponseCreatableTopicConfigs{
						Name: c.name, Value: kmsg.Str(c.value), ConfigSource: source})
				}
			} else {
				out.ErrorCode, out.NumPartitions, out.ReplicationFactor = code, -1, -1
				if code == errTopicAlreadyExists {
					out.ErrorMessage = kmsg.Str("Topic '" + rec.Name + "' already exists.")
				}
			}
			op.waiting--
			if op.waiting == 0 {
				n.finish(op, resp)
			}
		})
	}
	n.settle(op, resp, int64(body.TimeoutMs), func() {
		// The records are in the log and may yet commit; the request is told it
		// timed out, as Kafka does.
		for i := range resp.Topics {
			if resp.Topics[i].ErrorCode == errNone && resp.Topics[i].TopicId == ([16]byte{}) && !body.ValidateOnly {
				resp.Topics[i].ErrorCode = errRequestTimedOut
			}
		}
		n.finish(op, resp)
	})
}

// newTopicID draws a topic id that no topic has, including ones proposed in this
// batch of events and not yet applied.
func (n *Node) newTopicID() [16]byte {
	for {
		id := n.rnd.UUID()
		if n.meta.byID[id] == nil && !n.meta.proposedIDs[id] {
			n.meta.proposedIDs[id] = true
			return id
		}
	}
}

// settle either answers an operation at once (nothing is pending) or parks it.
func (n *Node) settle(op *pendingOp, resp kmsg.Message, timeoutMs int64, onTimeout func()) {
	if op.done {
		return
	}
	if op.waiting == 0 {
		n.finish(op, resp)
		return
	}
	if timeoutMs <= 0 {
		timeoutMs = 30_000
	}
	n.park(op, timeoutMs, onTimeout)
}

func (n *Node) handleDeleteTopics(req *Request) {
	body := req.Body.(*kmsg.DeleteTopicsRequest)
	resp := &kmsg.DeleteTopicsResponse{}
	resp.SetDefaults()
	type target struct {
		name *string
		id   [16]byte
	}
	var targets []target
	if req.Version >= 6 {
		for _, t := range body.Topics {
			targets = append(targets, target{t.Name, t.TopicId})
		}
	} else {
		for i := range body.TopicNames {
			targets = append(targets, target{name: &body.TopicNames[i]})
		}
	}
	resp.Responses = make([]kmsg.DeleteTopicsResponseDeletableTopicResult, len(targets))
	op := &pendingOp{n: n, req: req}
	deleting := map[[16]byte]bool{}
	for i, tg := range targets {
		out := &resp.Responses[i]
		out.SetDefaults()
		out.Name, out.TopicId = tg.name, tg.id
		var t *topic
		if tg.name != nil {
			if t = n.meta.byName[*tg.name]; t == nil {
				out.ErrorCode = errUnknownTopicOrPartition
				out.ErrorMessage = kmsg.Str("This server does not host this topic-partition.")
			}
		} else if t = n.meta.byID[tg.id]; t == nil {
			out.ErrorCode = errUnknownTopicID
			out.ErrorMessage = kmsg.Str("This server does not host this topic ID.")
		}
		if !n.isController() {
			out.ErrorCode, out.ErrorMessage = errNotController, kmsg.Str("This node is not the metadata leader.")
			continue
		}
		if t == nil {
			continue
		}
		out.Name, out.TopicId = kmsg.Str(t.name), t.id
		if t.internal {
			out.ErrorCode, out.ErrorMessage = errInvalidTopic, kmsg.Str("The offsets topic cannot be deleted.")
			continue
		}
		if deleting[t.id] {
			out.ErrorCode, out.ErrorMessage = errInvalidRequest, kmsg.Str("Duplicate topic in request.")
			continue
		}
		deleting[t.id] = true
		op.waiting++
		n.propose(recTopicDeleted, &kmsg.MetaTopicDeleted{TopicId: t.id, Name: t.name}, func(code int16) {
			if code == errUnknownTopicID {
				code = errUnknownTopicOrPartition // deleted by an earlier record
			}
			out.ErrorCode = code
			op.waiting--
			if op.waiting == 0 {
				n.finish(op, resp)
			}
		})
	}
	n.settle(op, resp, int64(body.TimeoutMs), func() {
		for i := range resp.Responses {
			if resp.Responses[i].ErrorCode == errNone && n.meta.byID[resp.Responses[i].TopicId] != nil {
				resp.Responses[i].ErrorCode = errRequestTimedOut
			}
		}
		n.finish(op, resp)
	})
}

func (n *Node) handleDescribeCluster(req *Request) {
	body := req.Body.(*kmsg.DescribeClusterRequest)
	resp := &kmsg.DescribeClusterResponse{}
	resp.SetDefaults()
	resp.EndpointType = body.EndpointType
	if body.EndpointType != 1 { // 1 = brokers; controllers are a KRaft concept Ringlog does not expose
		resp.ErrorCode = errInvalidRequest
		resp.ErrorMessage = kmsg.Str("Only the broker endpoint type is supported.")
		n.reply(req, resp)
		return
	}
	resp.ClusterId = n.clusterID
	resp.ControllerId = n.controllerID()
	resp.Brokers = []kmsg.DescribeClusterResponseDescribeClusterBroker{}
	for _, b := range n.brokers() {
		resp.Brokers = append(resp.Brokers, kmsg.DescribeClusterResponseDescribeClusterBroker{BrokerId: b.NodeId, Host: b.Host, Port: b.Port})
	}
	resp.ClusterAuthorizedOperations = noAuthorizedOperations
	n.reply(req, resp)
}

func (n *Node) handleListPartitionReassignments(req *Request) {
	resp := &kmsg.ListPartitionReassignmentsResponse{}
	resp.SetDefaults()
	resp.Topics = []kmsg.ListPartitionReassignmentsResponseOngoingTopicReassignment{}
	n.reply(req, resp)
}

func (n *Node) handleDescribeConfigs(req *Request) {
	body := req.Body.(*kmsg.DescribeConfigsRequest)
	resp := &kmsg.DescribeConfigsResponse{}
	resp.SetDefaults()
	resp.Results = make([]kmsg.DescribeConfigsResponseDescribeConfigsResult, len(body.Resources))
	const resourceTopic = 2
	for i, res := range body.Resources {
		out := &resp.Results[i]
		out.SetDefaults()
		out.ResourceType, out.ResourceName = res.ResourceType, res.ResourceName
		out.Configs = []kmsg.DescribeConfigsResponseDescribeConfigsResourceResult{}
		t := n.meta.byName[res.ResourceName]
		switch {
		case res.ResourceType != resourceTopic:
			out.ErrorCode = errInvalidRequest
			out.ErrorMessage = kmsg.Str("Ringlog describes the configuration of topics only.")
			continue
		case t == nil:
			out.ErrorCode = errUnknownTopicOrPartition
			out.ErrorMessage = kmsg.Str("This server does not host this topic-partition.")
			continue
		}
		for _, c := range n.effectiveConfigs(t) {
			if res.ConfigurationKeys != nil && !contains(res.ConfigurationKeys, c.name) {
				continue
			}
			var e kmsg.DescribeConfigsResponseDescribeConfigsResourceResult
			e.SetDefaults()
			e.Name, e.Value = c.name, kmsg.Str(c.value)
			e.ConfigSource = 5 // DEFAULT_CONFIG
			if c.override {
				e.ConfigSource = 1 // DYNAMIC_TOPIC_CONFIG
			}
			e.Synonyms = []kmsg.DescribeConfigsResponseDescribeConfigsSynonym{}
			if body.IncludeSynonyms && c.override {
				e.Synonyms = append(e.Synonyms, kmsg.DescribeConfigsResponseDescribeConfigsSynonym{Name: c.name, Value: kmsg.Str(c.value), Source: 1})
			}
			e.ConfigType = configType(c.name)
			out.Configs = append(out.Configs, e)
		}
	}
	n.reply(req, resp)
}

// configType is the Kafka ConfigDef type code of a topic config.
func configType(name string) int8 {
	switch name {
	case "cleanup.policy":
		return 7 // LIST
	case "max.message.bytes", "segment.bytes":
		return 3 // INT
	}
	return 5 // LONG
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

