package raft

// Tick advances logical time by one step.
func (r *Raft) Tick() {
	r.mustBeIdle("Tick")
	r.elapsed++
	if r.role == Leader {
		if r.elapsed >= r.cfg.HeartbeatTicks {
			r.elapsed = 0
			r.broadcastHeartbeat()
		}
		return
	}
	if r.elapsed >= r.electionTimeout {
		r.campaign()
	}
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
	r.votes = nil
	r.resetElectionTimer()
}

// campaign starts an election: move to a new term, vote for ourselves, and ask
// everyone else.
func (r *Raft) campaign() {
	r.role = Candidate
	r.term++
	r.vote = r.id
	r.lead = None
	r.resetElectionTimer()
	r.votes = map[NodeID]bool{r.id: true}
	for _, p := range r.peers {
		if p != r.id {
			r.send(Message{Type: MsgVote, To: p, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
		}
	}
	r.countVotes()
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
	if r.role != Candidate {
		return
	}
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
	case yes >= r.quorum():
		r.becomeLeader()
	case no >= r.quorum():
		// Winning this term is impossible now, so stop asking.
		r.becomeFollower(r.term, None)
	}
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.id
	r.votes = nil
	r.elapsed = 0
	r.broadcastHeartbeat()
}

func (r *Raft) broadcastHeartbeat() {
	for _, p := range r.peers {
		if p != r.id {
			r.send(Message{Type: MsgHeartbeat, To: p})
		}
	}
}

func (r *Raft) handleHeartbeat(m Message) {
	r.followLeader(m.From)
	r.send(Message{Type: MsgHeartbeatResp, To: m.From})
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
