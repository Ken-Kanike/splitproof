package raft

import (
	"errors"
	"slices"
)

var (
	// ErrNotLeader means the request must go to the leader.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrBusy means too many entries are waiting to be committed.
	ErrBusy = errors.New("raft: too many uncommitted entries")
)

// Propose adds a command to the leader's log. Success means only that the
// entry was accepted. It is safe once it shows up in Ready.Committed with the
// same index and term. If a different term shows up at that index, the command
// was lost.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	r.mustBeIdle("Propose")
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if r.log.lastIndex()-r.log.committed >= uint64(r.cfg.MaxUncommitted) {
		return 0, 0, ErrBusy
	}
	index = r.log.lastIndex() + 1
	r.log.append(Entry{Term: r.term, Index: index, Data: data})
	return index, r.term, nil
}

// UncommittedBytes returns the size of the commands that are waiting to be
// committed. MaxUncommitted limits only their number.
func (r *Raft) UncommittedBytes() int {
	n := 0
	for _, e := range r.log.entries[r.log.committed-r.log.offset:] {
		n += len(e.Data)
	}
	return n
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.id
	r.votes = nil
	r.elapsed = 0
	r.sinceHeartbeat = 0
	r.progress = make(map[NodeID]*progress, len(r.peers))
	for _, p := range r.peers {
		r.progress[p] = &progress{next: r.log.lastIndex() + 1}
	}
	r.progress[r.id].match = r.log.stable
	// A leader may only commit entries of its own term directly, so it writes
	// one at once. Everything before it is committed along with it.
	r.firstOfTerm = r.log.lastIndex() + 1
	r.log.append(Entry{Term: r.term, Index: r.firstOfTerm, Type: EntryNoop})
	r.reads = nil
	r.readRound = 0
}

// flush sends whatever is new to the followers. It runs once per Ready, so
// many proposals made together travel as one message.
func (r *Raft) flush() {
	if r.role != Leader {
		return
	}
	r.startReadRound()
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		sent := false
		for r.sendAppend(id, false) {
			sent = true
		}
		if r.commitMoved && !sent {
			r.sendAppend(id, true)
		}
	}
	r.commitMoved = false
}

// sendAppend sends the next batch to a follower and reports whether it did.
// An empty append is only useful as a probe or to announce a new commit index.
func (r *Raft) sendAppend(to NodeID, allowEmpty bool) bool {
	p := r.progress[to]
	if p.blocked(r.cfg.MaxInflight) {
		return false
	}
	prev := p.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		r.sendSnapshot(to)
		return true
	}
	entries := r.log.slice(p.next, r.cfg.MaxEntriesPerMessage, r.cfg.MaxBytesPerMessage)
	if len(entries) == 0 && !allowEmpty {
		return false
	}
	r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: entries, Commit: r.log.committed})
	switch {
	case !p.streaming:
		p.waiting = true
	case len(entries) > 0:
		last := entries[len(entries)-1].Index
		p.next = last + 1
		p.inflight = append(p.inflight, last)
	}
	return true
}

func (r *Raft) handleAppend(m Message) {
	r.followLeader(m.From)
	if m.Index < r.log.committed {
		// An old message. Everything up to our commit index already matches.
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
		return
	}
	if !r.log.matches(m.Index, m.LogTerm) {
		index, term := r.log.conflict(m.Index)
		r.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Reject: true, ConflictIndex: index, ConflictTerm: term})
		return
	}
	last := r.log.merge(m.Index, m.Entries)
	// Entries past last came from someone else and may not match the leader's,
	// so the leader's commit index says nothing about them.
	r.log.commitTo(min(m.Commit, last))
	r.send(Message{Type: MsgAppResp, To: m.From, Index: last})
}

func (r *Raft) handleAppendResponse(m Message) {
	if r.role != Leader || m.Index > r.log.lastIndex() {
		return
	}
	p := r.progress[m.From]
	p.answered = true
	switch {
	case p.snapshot != 0 && (m.Reject || m.Index < r.log.offset):
		// An answer to something sent before the snapshot.
		return
	case !m.Reject:
		if !p.streaming && m.Index >= p.match {
			p.match = m.Index
			p.stream()
		} else if m.Index > p.match {
			p.acknowledge(m.Index)
		}
		r.maybeCommit()
	case p.streaming:
		// A rejection at or before match is an old message.
		if m.Index > p.match {
			p.probe(p.match + 1)
		}
	case m.Index == p.next-1:
		// The hint is always at or before the rejected position. Clamping it
		// anyway guarantees that every rejection moves the probe backwards.
		p.probe(max(p.match+1, min(r.log.resumeAfter(m.ConflictIndex, m.ConflictTerm), m.Index)))
	}
}

// maybeCommit commits the newest entry that a majority has on disk, provided
// it is from this leader's own term.
//
// An older entry can be on a majority and still be replaced: a node with a
// newer last entry may win the next election and overwrite it (Figure 8 of the
// Raft paper). Once an entry of our own term is on a majority, no such node
// can win, and everything before that entry is safe too.
func (r *Raft) maybeCommit() {
	r.scratch = r.scratch[:0]
	for _, id := range r.peers {
		r.scratch = append(r.scratch, r.progress[id].match)
	}
	slices.Sort(r.scratch)
	index := r.scratch[len(r.scratch)-r.quorum()]
	if index <= r.log.committed || !r.log.matches(index, r.term) && !r.cfg.Sabotage.CommitOldTerms {
		return
	}
	r.log.commitTo(index)
	r.commitMoved = true
}

func (r *Raft) broadcastHeartbeat() {
	for _, id := range r.peers {
		if id != r.id {
			// Only name entries this follower is known to have.
			commit := min(r.log.committed, r.progress[id].match)
			r.send(Message{Type: MsgHeartbeat, To: id, Commit: commit, ReadRound: r.readRound})
		}
	}
}

func (r *Raft) handleHeartbeat(m Message) {
	r.followLeader(m.From)
	r.log.commitTo(m.Commit)
	r.send(Message{Type: MsgHeartbeatResp, To: m.From, ReadRound: m.ReadRound})
}

// handleHeartbeatResponse uses the answer as a sign that messages get through
// again, and resends anything the follower has not acknowledged.
func (r *Raft) handleHeartbeatResponse(m Message) {
	if r.role != Leader {
		return
	}
	p := r.progress[m.From]
	p.answered = true
	p.waiting = false
	p.readRound = max(p.readRound, m.ReadRound)
	if p.snapshot != 0 {
		if r.ticks-p.snapshotSent < uint64(r.cfg.SnapshotRetryTicks) {
			return
		}
		p.snapshot = 0
	}
	if len(p.inflight) >= r.cfg.MaxInflight {
		// The whole window may have been lost. Free one slot to find out.
		p.inflight = p.inflight[1:]
	}
	if p.match < r.log.lastIndex() {
		// If earlier appends were lost, the follower rejects this one and the
		// leader goes back to probing.
		r.sendAppend(m.From, true)
	}
}
