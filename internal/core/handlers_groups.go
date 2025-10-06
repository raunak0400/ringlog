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

