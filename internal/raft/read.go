package raft

import "slices"

// Reads without writing to the log.
//
// A leader cannot answer a read from its own state right away: it may have
// been replaced without knowing it. So it notes how far the log was committed
// when the read arrived, then asks a majority "am I still your leader?". If
// they agree, nobody else can have committed anything newer before the read
// began. This uses no clocks, unlike leader leases, so a paused process or a
// drifting clock cannot make it return old data.

// pendingRead waits for a majority to confirm this node's leadership.
type pendingRead struct {
	id    uint64
	index uint64 // the state must include the log up to here
	round uint64 // confirmed by answers to this heartbeat round or a later one
}

// ReadIndex asks for permission to read. The ID comes back in Ready.Reads when
// the read may be answered, or in Ready.LostReads if this node stopped being
// the leader first.
func (r *Raft) ReadIndex(id uint64) error {
	r.mustBeIdle("ReadIndex")
	if r.role != Leader {
		return ErrNotLeader
	}
	// A new leader has every committed entry but may not know yet which ones
	// they are. Waiting for its own first entry covers them all.
	index := max(r.log.committed, r.firstOfTerm)
	// The proof must be gathered after the read arrived, so it belongs to a
	// round that has not started. flush starts one round for all new reads.
	r.reads = append(r.reads, pendingRead{id: id, index: index, round: r.readRound + 1})
	return nil
}

// startReadRound sends a heartbeat round if there are reads that need one.
func (r *Raft) startReadRound() {
	if n := len(r.reads); n > 0 && r.reads[n-1].round > r.readRound {
		r.readRound++
		r.progress[r.id].readRound = r.readRound
		r.sinceHeartbeat = 0
		r.broadcastHeartbeat()
	}
}

// confirmedReads removes and returns the reads that may be answered.
func (r *Raft) confirmedReads() []uint64 {
	if len(r.reads) == 0 {
		return nil
	}
	r.scratch = r.scratch[:0]
	for _, id := range r.peers {
		r.scratch = append(r.scratch, r.progress[id].readRound)
	}
	slices.Sort(r.scratch)
	confirmed := r.scratch[len(r.scratch)-r.quorum()]
	if r.cfg.Sabotage.ReadWithoutProof {
		confirmed = r.readRound
	}

	var ids []uint64
	for len(r.reads) > 0 && r.reads[0].round <= confirmed && r.reads[0].index <= r.log.committed {
		ids = append(ids, r.reads[0].id)
		r.reads = r.reads[1:]
	}
	return ids
}

// abandonReads gives up on waiting reads when leadership ends.
func (r *Raft) abandonReads() {
	for _, rd := range r.reads {
		r.lostReads = append(r.lostReads, rd.id)
	}
	r.reads = nil
}
