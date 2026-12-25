package raft

import (
	"fmt"
	"sort"
)

// raftLog is the in-memory copy of a node's log.
//
//	offset          stable      last
//	  |  entries ...  |  ...  |
//	       applied <= committed
type raftLog struct {
	// offset is the index just before entries[0], and offsetTerm its term.
	// Both are zero until the log is compacted for the first time.
	offset     uint64
	offsetTerm uint64
	entries    []Entry

	stable    uint64 // last index known to be on this node's disk
	committed uint64 // last index known to be on a majority
	applied   uint64 // last index handed to the state machine
}

// reset makes the log start just after the given entry, which is committed and
// already part of the state machine or of a snapshot about to be restored.
func (l *raftLog) reset(index, term uint64) {
	*l = raftLog{offset: index, offsetTerm: term, stable: index, committed: index, applied: index}
}

// compact forgets entries up to and including index.
func (l *raftLog) compact(index uint64) {
	if index <= l.offset {
		return
	}
	if index > l.applied {
		panic(fmt.Sprintf("raft: compacting to %d, but only %d is applied", index, l.applied))
	}
	term, _ := l.term(index)
	// Copying lets the memory behind the dropped entries go.
	l.entries = append([]Entry(nil), l.entries[index-l.offset:]...)
	l.offset, l.offsetTerm = index, term
}

func (l *raftLog) lastIndex() uint64 { return l.offset + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.offsetTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i. It reports false when the
// entry was compacted away or does not exist yet.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.offset:
		return l.offsetTerm, true
	case i < l.offset || i > l.lastIndex():
		return 0, false
	}
	return l.entries[i-l.offset-1].Term, true
}

func (l *raftLog) matches(index, term uint64) bool {
	t, ok := l.term(index)
	return ok && t == term
}

// isUpToDate reports whether a log ending at (term, index) is at least as
// complete as this one. Voters use it to refuse a candidate that might be
// missing a committed entry.
func (l *raftLog) isUpToDate(index, term uint64) bool {
	if term != l.lastTerm() {
		return term > l.lastTerm()
	}
	return index >= l.lastIndex()
}

// slice copies entries starting at index from, stopping at the first limit
// reached. It always returns at least one entry if one exists, so an entry
// larger than maxBytes can still be sent.
func (l *raftLog) slice(from uint64, maxEntries, maxBytes int) []Entry {
	if from <= l.offset || from > l.lastIndex() {
		return nil
	}
	rest := l.entries[from-l.offset-1:]
	n, bytes := 0, 0
	for n < len(rest) && n < maxEntries {
		bytes += rest[n].size()
		if n > 0 && bytes > maxBytes {
			break
		}
		n++
	}
	return append([]Entry(nil), rest[:n]...)
}

// append adds entries to the end of the log. The first entry may overlap the
// existing log, in which case it and everything after it is replaced.
func (l *raftLog) append(entries ...Entry) {
	if len(entries) == 0 {
		return
	}
	first := entries[0].Index
	if first <= l.committed {
		panic(fmt.Sprintf("raft: would overwrite committed entry %d (committed to %d)", first, l.committed))
	}
	if first > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: gap in log: appending %d after %d", first, l.lastIndex()))
	}
	// Capping the slice forces a copy when replacing a suffix. Without it, an
	// overwrite would also change entries that an earlier Ready handed out.
	keep := first - l.offset - 1
	l.entries = append(l.entries[:keep:keep], entries...)
	l.stable = min(l.stable, first-1)
}

// merge adds entries sent by a leader, given that this log already matches the
// leader's up to the entry before them. Entries already present are left
// alone: a delayed, shorter append must not cut off entries that a later one
// added. It returns the last index now known to match the leader.
func (l *raftLog) merge(prev uint64, entries []Entry) uint64 {
	for i, e := range entries {
		if !l.matches(e.Index, e.Term) {
			l.append(entries[i:]...)
			break
		}
	}
	return prev + uint64(len(entries))
}

// conflict describes why an append after index does not fit, so that the
// leader can skip a whole term at a time instead of one entry per round trip.
//
// If the log is too short it returns the first missing index and term zero.
// Otherwise it returns the term of the entry in the way and the first index
// that has that term.
func (l *raftLog) conflict(index uint64) (first, term uint64) {
	if index > l.lastIndex() {
		return l.lastIndex() + 1, 0
	}
	term, _ = l.term(index)
	first = index
	for first > l.offset+1 && l.entries[first-l.offset-2].Term == term {
		first--
	}
	return first, term
}

// resumeAfter picks the next index to try after a follower reported a
// conflict. If the leader has entries of the conflicting term too, the logs may
// agree up to the last of them. If not, that whole term is wrong.
func (l *raftLog) resumeAfter(first, term uint64) uint64 {
	if term != 0 {
		// Terms never decrease along a log, so binary search works.
		n := sort.Search(len(l.entries), func(i int) bool { return l.entries[i].Term > term })
		if n > 0 && l.entries[n-1].Term == term {
			return l.entries[n-1].Index + 1
		}
	}
	return first
}

func (l *raftLog) commitTo(index uint64) {
	if index <= l.committed {
		return
	}
	if index > l.lastIndex() {
		panic(fmt.Sprintf("raft: told to commit %d but the log ends at %d: this node lost entries it had acknowledged", index, l.lastIndex()))
	}
	l.committed = index
}

func (l *raftLog) unstable() []Entry {
	return l.slice(l.stable+1, len(l.entries), maxInt)
}

func (l *raftLog) unapplied() []Entry {
	if l.applied >= l.committed {
		return nil
	}
	return l.slice(l.applied+1, int(l.committed-l.applied), maxInt)
}

const maxInt = int(^uint(0) >> 1)
