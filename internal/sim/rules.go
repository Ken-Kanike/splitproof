package sim

import (
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/replica"
)

// rules watches every server from outside and checks, at every step, the
// promises that the consensus algorithm makes. A linearizability check at the
// end can only say that something went wrong. These say what, and when.
type rules struct {
	leaders map[uint64]int // who led each term

	// entries remembers every log entry ever written, by position. The same
	// index and term must always mean the same content after the same
	// predecessor. By induction, two logs that agree at one position then
	// agree on everything before it.
	entries map[position]written

	// committed is the one true history: committed[i] is entry i+1.
	committed []committedEntry

	mirrors   []mirror          // what each server's log holds
	snapshots map[uint64]uint64 // hash of the state after each snapshotted index
}

type position struct{ index, term uint64 }

type written struct {
	content  uint64 // hash
	prevTerm uint64
}

type committedEntry struct {
	term    uint64
	content uint64
	// during is the term in which the entry was first seen committed.
	during uint64
	entry  raft.Entry
}

// mirror is a copy of the terms in one server's log, kept without asking the
// server.
type mirror struct {
	base    position
	terms   []uint64 // of the entries after base
	applied uint64
}

func newRules(nodes int) *rules {
	return &rules{
		leaders:   map[uint64]int{},
		entries:   map[position]written{},
		mirrors:   make([]mirror, nodes),
		snapshots: map[uint64]uint64{},
	}
}

func (m *mirror) last() uint64 { return m.base.index + uint64(len(m.terms)) }

func (m *mirror) term(index uint64) (uint64, bool) {
	switch {
	case index == m.base.index:
		return m.base.term, true
	case index < m.base.index || index > m.last():
		return 0, false
	}
	return m.terms[index-m.base.index-1], true
}

func contentOf(e raft.Entry) uint64 { return hashBytes(e.Data)*31 + uint64(e.Type) }

// appended checks log matching.
func (r *rules) appended(w *World, id int, es []raft.Entry) {
	m := &r.mirrors[id-1]
	for _, e := range es {
		prev, ok := m.term(e.Index - 1)
		if !ok {
			w.violate("log matching", "server %d wrote entry %d but its log covers %d to %d", id, e.Index, m.base.index, m.last())
			return
		}
		pos := position{e.Index, e.Term}
		now := written{contentOf(e), prev}
		if before, seen := r.entries[pos]; seen && before != now {
			w.violate("log matching", "server %d wrote an entry at index %d, term %d that differs from the one written there before", id, e.Index, e.Term)
			return
		}
		r.entries[pos] = now
		m.terms = append(m.terms[:e.Index-m.base.index-1], e.Term)
	}
}

// leader checks that a term has one leader, and that a new leader has every
// entry committed before its term.
func (r *rules) leader(w *World, id int, term uint64) {
	if other, ok := r.leaders[term]; ok && other != id {
		w.violate("one leader per term", "servers %d and %d both lead term %d", other, id, term)
		return
	}
	r.leaders[term] = id
	m := &r.mirrors[id-1]
	for i := len(r.committed) - 1; i >= 0 && uint64(i)+1 > m.base.index; i-- {
		c, index := r.committed[i], uint64(i)+1
		if c.during >= term {
			// Committed by a later leader. This one won its votes before that
			// and is only now finding out.
			continue
		}
		if t, ok := m.term(index); !ok || t != c.term {
			w.violate("leader completeness", "server %d leads term %d without entry %d (term %d), which was committed in term %d",
				id, term, index, c.term, c.during)
			return
		}
	}
}

// applied checks that every server applies the same entry at each index, in
// order and without gaps.
func (r *rules) applied(w *World, id int, e raft.Entry) {
	m := &r.mirrors[id-1]
	if e.Index != m.applied+1 {
		w.violate("applied in order", "server %d applied entry %d after entry %d", id, e.Index, m.applied)
		return
	}
	m.applied = e.Index
	content := contentOf(e)
	if e.Index > uint64(len(r.committed)) {
		term := w.nodes[id-1].rep.Status().Term
		r.committed = append(r.committed, committedEntry{term: e.Term, content: content, during: term, entry: e})
		rec := Record{Kind: Committed, Node: id, A: e.Index, B: e.Term}
		if w.wantText() {
			rec.Text = describeEntry(e)
		}
		w.record(rec)
		if e.Term < term {
			w.notice(inherited, id)
		} else {
			w.notice(committed, id)
		}
		return
	}
	if c := r.committed[e.Index-1]; c.term != e.Term || c.content != content {
		w.violate("same entry everywhere", "server %d applied an entry of term %d at index %d, where another server applied one of term %d",
			id, e.Term, e.Index, c.term)
	}
}

func (r *rules) installed(w *World, id int, s raft.Snapshot) {
	r.snapshot(w, id, s)
	r.mirrors[id-1] = mirror{base: position{s.Index, s.Term}, applied: s.Index}
	w.record(Record{Kind: Installed, Node: id, A: s.Index, B: s.Term})
}

// snapshot checks that servers that applied the same entries hold the same
// state.
func (r *rules) snapshot(w *World, id int, s raft.Snapshot) {
	if s.Index > uint64(len(r.committed)) {
		w.violate("same state everywhere", "server %d has a snapshot up to entry %d, but only %d are committed", id, s.Index, len(r.committed))
		return
	}
	h := hashBytes(s.Data)
	if before, seen := r.snapshots[s.Index]; seen && before != h {
		w.violate("same state everywhere", "server %d has a different state after entry %d than another server had", id, s.Index)
	}
	r.snapshots[s.Index] = h
}

// confirmed checks that a write the client was told about is in the committed
// history. From then on, "same entry everywhere" keeps it there.
func (r *rules) confirmed(w *World, client int, index uint64, c kv.Command) {
	e := raft.Entry{Type: raft.EntryNormal, Data: c.Encode()}
	if index == 0 || index > uint64(len(r.committed)) || r.committed[index-1].content != contentOf(e) {
		w.violate("confirmed writes are kept", "client %d was told that %q is entry %d, but it is not", client, describeCommand(c), index)
	}
}

// watchRead checks that a read reflects everything that was committed anywhere
// before the server received the request.
func (r *rules) watchRead(n *node, done func(reply)) func(reply) {
	need := uint64(len(r.committed))
	return func(a reply) {
		if has := r.mirrors[n.id-1].applied; a.Err == nil && has < need {
			n.w.violate("reads are current", "server %d answered a read from its state after entry %d, but entry %d was committed before the read arrived", n.id, has, need)
		}
		done(a)
	}
}

// recovered compares what a restarted server found on its disk with what it
// had written there.
func (r *rules) recovered(w *World, id int, rep *replica.Replica) {
	s := rep.Status()
	m := mirror{applied: s.Snapshot}
	if s.Snapshot > 0 {
		if s.Snapshot > uint64(len(r.committed)) {
			w.violate("recovery", "server %d restarted from a snapshot of entries that were never committed", id)
			return
		}
		m.base = position{s.Snapshot, r.committed[s.Snapshot-1].term}
	}
	for _, e := range rep.Entries(s.Snapshot) {
		pos := position{e.Index, e.Term}
		// An entry can be on disk although the server died before reporting
		// that it was written. Then this is the first time it is seen.
		prev, _ := m.term(e.Index - 1)
		now := written{contentOf(e), prev}
		if before, seen := r.entries[pos]; seen && before != now {
			w.violate("recovery", "server %d read back entry %d (term %d) with different content", id, e.Index, e.Term)
			return
		}
		r.entries[pos] = now
		m.terms = append(m.terms, e.Term)
	}
	r.mirrors[id-1] = m
}

// replay applies the committed history to a fresh state, which is what every
// server must end up with.
func (r *rules) replay() *kv.Machine {
	m := kv.New()
	for _, c := range r.committed {
		if c.entry.Type == raft.EntryNormal {
			m.Apply(c.entry.Index, c.entry.Data)
		}
	}
	return m
}
