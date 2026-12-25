package raft

import "slices"

// Step handles one message from another node.
func (r *Raft) Step(m Message) {
	r.mustBeIdle("Step")
	if m.To != r.id || m.From == r.id || !slices.Contains(r.peers, m.From) {
		return
	}
	switch {
	case m.Term > r.term:
		// Someone has moved on to a newer term, so whatever we were doing is
		// out of date.
		r.becomeFollower(m.Term, None)
	case m.Term < r.term:
		r.answerStale(m)
		return
	}
	switch m.Type {
	case MsgVote:
		r.handleVote(m)
	case MsgVoteResp:
		r.handleVoteResponse(m)
	case MsgApp:
		r.handleAppend(m)
	case MsgAppResp:
		r.handleAppendResponse(m)
	case MsgHeartbeat:
		r.handleHeartbeat(m)
	case MsgHeartbeatResp:
		r.handleHeartbeatResponse(m)
	}
}

// answerStale replies to a request from an old term, so that its sender learns
// the current one. Old answers need no reply.
func (r *Raft) answerStale(m Message) {
	switch m.Type {
	case MsgVote:
		r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
	case MsgApp:
		r.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
	case MsgHeartbeat:
		r.send(Message{Type: MsgHeartbeatResp, To: m.From})
	}
}

// send queues a message from this node in its current term.
func (r *Raft) send(m Message) {
	m.From = r.id
	m.Term = r.term
	r.outbox = append(r.outbox, m)
}
