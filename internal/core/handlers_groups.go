package core

import (
	"sort"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/kmsg"
)

// hold registers a request that will be answered later among its connection's
// outstanding requests, with no deadline of its own (the group's timers decide), so
// that it is dropped if the connection goes away.
func (n *Node) hold(op *pendingOp) {
	ops := n.conns[op.req.Conn]
	for _, x := range ops {
		if x == op {
			return
		}
	}
	n.conns[op.req.Conn] = append(ops, op)
}

// drop forgets a request that has been answered.
func (n *Node) drop(op *pendingOp) {
	ops := n.conns[op.req.Conn]
	for i, x := range ops {
		if x == op {
			if len(ops) == 1 {
				delete(n.conns, op.req.Conn)
			} else {
				n.conns[op.req.Conn] = append(ops[:i:i], ops[i+1:]...)
			}
			return
		}
	}
}

// withCoordinator runs then once the offsets topic exists and if this node
// coordinates the group; otherwise the request is answered by fail.
func (n *Node) withCoordinator(op *pendingOp, groupID string, fail func(code int16), then func()) {
	n.hold(op)
	n.ensureOffsetsTopic(func(code int16) {
		if op.done {
			return
		}
		if code == errNone {
			code = n.coordinatorCheck(groupID)
		} else {
			code = errCoordinatorNotAvailable
		}
		if code != errNone {
			fail(code)
			return
		}
		then()
	})
}

// ---------------------------------------------------------------- JoinGroup

func (n *Node) handleJoinGroup(req *Request) {
	body := req.Body.(*kmsg.JoinGroupRequest)
	op := &pendingOp{n: n, req: req}
	fail := func(code int16) { n.finish(op, joinError(req.Version, code, body.MemberId)) }
	n.withCoordinator(op, body.GroupId, fail, func() { n.joinGroup(op, body, fail) })
}

func (n *Node) joinGroup(op *pendingOp, body *kmsg.JoinGroupRequest, fail func(code int16)) {
	req := op.req
	switch {
	case body.GroupId == "":
		fail(errInvalidGroupID)
		return
	case int64(body.SessionTimeoutMs) < n.cfg.GroupMinSessionMs || int64(body.SessionTimeoutMs) > n.cfg.GroupMaxSessionMs:
		fail(errInvalidSessionTimeout)
		return
	case len(body.Protocols) == 0 || body.ProtocolType == "":
		fail(errInconsistentGroupProtocol)
		return
	}
	g := n.group(body.GroupId, body.MemberId == "")
	if g == nil {
		fail(errUnknownMemberID)
		return
	}
	if len(g.order) > 0 && (g.protocolType != body.ProtocolType || !g.supports(body.Protocols)) {
		fail(errInconsistentGroupProtocol)
		return
	}
	admit := func(id string) {
		m := &groupMember{id: id, instanceID: body.GroupInstanceId, clientID: req.ClientID}
		g.members[id] = m
		g.order = append(g.order, id)
		n.updateMember(g, m, body, op)
		n.prepareRebalance(g)
	}
	switch m := g.members[body.MemberId]; {
	case body.MemberId == "":
		// KIP-394 (every served version has it): a new member is first told its
		// id and asked to join again with it, so that a client that never hears
		// the answer leaves nothing behind.
		id := n.newMemberID(req.ClientID)
		g.pending[id] = n.schedule(int64(body.SessionTimeoutMs)*Millisecond, func() { delete(g.pending, id) })
		n.finish(op, joinError(req.Version, errMemberIDRequired, id))
		return
	case g.pending[body.MemberId] != nil:
		g.pending[body.MemberId].cancelled = true
		delete(g.pending, body.MemberId)
		admit(body.MemberId)
	case m == nil:
		fail(errUnknownMemberID)
		return
	case g.state == groupPreparing:
		n.updateMember(g, m, body, op)
	case g.state == groupCompleting && sameProtocols(m.protocols, body.Protocols):
		// It did not hear the answer to its JoinGroup; say it again.
		n.finish(op, n.joinResponse(g, m, req.Version))
		return
	case g.state == groupStable && m.id != g.leader && sameProtocols(m.protocols, body.Protocols):
		// A follower rejoining with nothing changed does not disturb the group.
		n.finish(op, n.joinResponse(g, m, req.Version))
		return
	default:
		// The leader rejoined, or a member's subscription changed: rebalance.
		n.updateMember(g, m, body, op)
		n.prepareRebalance(g)
	}
	n.maybeCompleteJoin(g)
}

// updateMember records a member's latest JoinGroup and parks its response.
func (n *Node) updateMember(g *group, m *groupMember, body *kmsg.JoinGroupRequest, op *pendingOp) {
	if m.joinOp != nil && m.joinOp != op {
		// A newer JoinGroup from the same member replaces the one parked before.
		n.finish(m.joinOp, joinError(m.joinOp.req.Version, errUnknownMemberID, m.id))
	}
	m.sessionMs, m.rebalanceMs = body.SessionTimeoutMs, body.RebalanceTimeoutMs
	if m.rebalanceMs <= 0 {
		m.rebalanceMs = m.sessionMs
	}
	m.protocols, m.joinOp = body.Protocols, op
	g.protocolType = body.ProtocolType
	n.hold(op)
	n.touch(g, m)
}

// findMember applies the checks every request from a group member shares.
func (n *Node) findMember(groupID, memberID string, generation int32) (*group, *groupMember, int16) {
	g := n.group(groupID, false)
	if g == nil {
		return nil, nil, errUnknownMemberID
	}
	m := g.members[memberID]
	switch {
	case m == nil:
		return g, nil, errUnknownMemberID
	case generation != g.generation:
		return g, m, errIllegalGeneration
	}
	return g, m, errNone
}

// ---------------------------------------------------------------- SyncGroup

