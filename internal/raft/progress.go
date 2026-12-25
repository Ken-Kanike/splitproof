package raft

// progress is what a leader knows about one node's log.
type progress struct {
	match uint64 // last entry known to be on that node's disk
	next  uint64 // next entry to send

	// answered is set when the node replies to anything, and cleared at every
	// majority check.
	answered bool

	// readRound is the latest heartbeat round this node has answered.
	readRound uint64

	// A follower is probed until the leader knows where its log and ours
	// agree. After that, appends are streamed without waiting for answers.
	streaming bool
	// waiting is set while a probe is unanswered.
	waiting bool
	// inflight holds the last index of each streamed append that has not been
	// acknowledged, oldest first.
	inflight []uint64

	// snapshot is the index of a snapshot on its way to the follower, or zero.
	// Nothing else is sent until it arrives or snapshotSent is too long ago.
	snapshot     uint64
	snapshotSent uint64
}

func (p *progress) probe(next uint64) {
	*p = progress{match: p.match, next: next, answered: p.answered, readRound: p.readRound}
}

func (p *progress) stream() {
	*p = progress{match: p.match, next: p.match + 1, answered: p.answered, readRound: p.readRound, streaming: true}
}

func (p *progress) blocked(maxInflight int) bool {
	switch {
	case p.snapshot != 0:
		return true
	case p.streaming:
		return len(p.inflight) >= maxInflight
	}
	return p.waiting
}

func (p *progress) acknowledge(index uint64) {
	p.match = index
	p.next = max(p.next, index+1)
	n := 0
	for n < len(p.inflight) && p.inflight[n] <= index {
		n++
	}
	p.inflight = p.inflight[n:]
}
