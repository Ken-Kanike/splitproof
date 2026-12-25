package raft

// SnapshotAt describes the state machine as it is now, after the last applied
// entry. The driver writes the result to disk, then passes it to Compact.
func (r *Raft) SnapshotAt(data []byte) Snapshot {
	r.mustBeIdle("SnapshotAt")
	term, _ := r.log.term(r.log.applied)
	return Snapshot{Index: r.log.applied, Term: term, Data: data}
}

// Compact drops log entries that a durable snapshot covers. The last keep
// entries before the snapshot stay in memory, so that a follower that is only
// a little behind can catch up without receiving the whole state.
func (r *Raft) Compact(s Snapshot, keep int) {
	r.mustBeIdle("Compact")
	if s.Index <= r.snapshot.Index {
		return
	}
	r.snapshot = s
	if s.Index > uint64(keep) {
		r.log.compact(s.Index - uint64(keep))
	}
}

// EntriesAfter returns the entries that follow index, as far as they are still
// in memory.
func (r *Raft) EntriesAfter(index uint64) []Entry {
	return r.log.slice(max(index, r.log.offset)+1, len(r.log.entries), maxInt)
}

// sendSnapshot sends the whole state to a follower that needs entries this
// node no longer has.
func (r *Raft) sendSnapshot(to NodeID) {
	p := r.progress[to]
	p.probe(p.next)
	p.snapshot = r.snapshot.Index
	p.snapshotSent = r.ticks
	s := r.snapshot
	r.send(Message{Type: MsgSnapshot, To: to, Snapshot: &s})
}

func (r *Raft) handleSnapshot(m Message) {
	r.followLeader(m.From)
	s := m.Snapshot
	if s == nil {
		return
	}
	switch {
	case s.Index <= r.log.committed:
		// We already have all of it.
	case r.log.matches(s.Index, s.Term):
		// Our log holds the same entries, so there is nothing to replace. We
		// only learn that they are committed.
		r.log.commitTo(s.Index)
	default:
		r.log.reset(s.Index, s.Term)
		r.snapshot = *s
		r.install = s
	}
	r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
}
