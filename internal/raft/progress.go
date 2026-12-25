package raft

// progress is what a leader knows about one node's log.
type progress struct {
	match uint64 // last entry known to be on that node's disk
	next  uint64 // next entry to send

	// answered is set when the node replies to anything, and cleared at every
	// majority check.
	answered bool

	// A follower is probed until the leader knows where its log and ours
	// agree. After that, appends are streamed without waiting for answers.
	streaming bool
	// waiting is set while a probe is unanswered.
	waiting bool
	// inflight holds the last index of each streamed append that has not been
	// acknowledged, oldest first.
	inflight []uint64
}

func (p *progress) probe(next uint64) {
	*p = progress{match: p.match, next: next, answered: p.answered}
}

func (p *progress) stream() {
	*p = progress{match: p.match, next: p.match + 1, answered: p.answered, streaming: true}
}

func (p *progress) blocked(maxInflight int) bool {
	if p.streaming {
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
