package raft

// Tick advances logical time by one step.
func (r *Raft) Tick() {
	r.mustBeIdle("Tick")
	r.ticks++
	r.elapsed++
	if r.role != Leader {
		if r.elapsed >= r.electionTimeout {
			r.preCampaign()
		}
		return
	}
	if r.elapsed >= r.cfg.ElectionTicks {
		r.elapsed = 0
		if !r.reachesMajority() {
			r.becomeFollower(r.term, None)
			return
		}
	}
	r.sinceHeartbeat++
	if r.sinceHeartbeat >= r.cfg.HeartbeatTicks {
		r.sinceHeartbeat = 0
		r.broadcastHeartbeat()
	}
}

// reachesMajority reports whether a majority has answered since the last call.
// A leader that is cut off steps down, so that its clients look elsewhere
// instead of waiting for commits that cannot happen.
func (r *Raft) reachesMajority() bool {
	n := 0
	for _, id := range r.peers {
		p := r.progress[id]
		if p.answered || id == r.id {
			n++
		}
		p.answered = false
	}
	return n >= r.quorum()
}

// resetElectionTimer starts a new wait of random length. If every node waited
// equally long they would all stand at once, split the vote, and repeat.
func (r *Raft) resetElectionTimer() {
	r.elapsed = 0
	r.electionTimeout = r.cfg.ElectionTicks + r.cfg.Rand(r.cfg.ElectionTicks)
}

func (r *Raft) becomeFollower(term uint64, lead NodeID) {
	if term > r.term {
		r.term = term
		r.vote = None
	}
	r.role = Follower
	r.lead = lead
	r.abandonReads()
	r.votes = nil
	r.resetElectionTimer()
}

// preCampaign asks the others whether they would vote for this node, without
// changing anyone's term. Without this step, a node that was cut off would come
// back with a high term and force a healthy leader to step down.
func (r *Raft) preCampaign() {
	r.role = PreCandidate
	r.lead = None
	r.resetElectionTimer()
	r.requestVotes(MsgPreVote, r.term+1)
}

// campaign starts an election: move to a new term, vote for ourselves, and ask
// everyone else.
func (r *Raft) campaign() {
	r.role = Candidate
	r.term++
	r.vote = r.id
	r.lead = None
	r.resetElectionTimer()
	r.requestVotes(MsgVote, r.term)
}

func (r *Raft) requestVotes(kind MessageType, term uint64) {
	r.votes = map[NodeID]bool{r.id: true}
	for _, p := range r.peers {
		if p != r.id {
			r.sendTerm(term, Message{Type: kind, To: p, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
		}
	}
	r.countVotes()
}

// hearsLeader reports whether a leader was active recently. While that is so,
// this node takes no part in elections. A node that lost contact cannot talk
// the rest of the cluster into replacing a leader that works.
func (r *Raft) hearsLeader() bool {
	return r.role == Leader || r.lead != None && r.elapsed < r.cfg.ElectionTicks
}

// handlePreVote says whether this node would vote for the sender in the
// proposed term. It is not a promise, so nothing is recorded.
func (r *Raft) handlePreVote(m Message) {
	if r.hearsLeader() {
		return
	}
	if m.Term > r.term && r.log.isUpToDate(m.Index, m.LogTerm) {
		r.sendTerm(m.Term, Message{Type: MsgPreVoteResp, To: m.From})
	} else {
		// Our own term goes back with the refusal, so a sender that has
		// fallen behind catches up.
		r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
	}
}

func (r *Raft) handlePreVoteResponse(m Message) {
	if m.Reject && m.Term > r.term {
		r.becomeFollower(m.Term, None)
		return
	}
	if r.role != PreCandidate || !m.Reject && m.Term != r.term+1 {
		return
	}
	r.recordVote(m)
}

// handleVote answers a candidate of our own term.
func (r *Raft) handleVote(m Message) {
	free := r.vote == None && r.lead == None
	grant := (free || r.vote == m.From) && r.log.isUpToDate(m.Index, m.LogTerm)
	if grant {
		r.vote = m.From
		// Give the candidate time to win before standing ourselves.
		r.resetElectionTimer()
	}
	r.send(Message{Type: MsgVoteResp, To: m.From, Reject: !grant})
}

func (r *Raft) handleVoteResponse(m Message) {
	if r.role == Candidate {
		r.recordVote(m)
	}
}

func (r *Raft) recordVote(m Message) {
	if _, seen := r.votes[m.From]; !seen {
		r.votes[m.From] = !m.Reject
	}
	r.countVotes()
}

func (r *Raft) countVotes() {
	yes, no := 0, 0
	for _, granted := range r.votes {
		if granted {
			yes++
		} else {
			no++
		}
	}
	switch {
	case yes >= r.quorum() && r.role == PreCandidate:
		r.campaign()
	case yes >= r.quorum():
		r.becomeLeader()
	case no >= r.quorum():
		// Winning is impossible now, so stop asking.
		r.becomeFollower(r.term, None)
	}
}

// followLeader notes that a legitimate leader of our term is alive.
func (r *Raft) followLeader(leader NodeID) {
	if r.role == Leader {
		// Each node votes once per term, so this can only mean a node forgot
		// its vote. Carrying on would let two histories diverge.
		panic("raft: two leaders in one term")
	}
	r.becomeFollower(r.term, leader)
}
