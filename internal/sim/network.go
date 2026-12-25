package sim

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// Network describes how badly messages are treated. Probabilities are in
// thousandths.
type Network struct {
	MinDelay, MaxDelay Time
	Loss               int
	Duplicate          int
	// Late is how often a message is held up for up to LateDelay, so that
	// newer messages overtake it.
	Late      int
	LateDelay Time
}

func (n Network) delay(r *Rand) Time {
	d := r.Between(n.MinDelay, n.MaxDelay)
	if n.Late > 0 && r.Chance(n.Late) {
		d += r.Between(0, n.LateDelay)
	}
	return d
}

// Flight is a message on its way, for display.
type Flight struct {
	ID       uint64
	From, To int
	Type     raft.MessageType
	Entries  int
	Reject   bool
	Sent     Time
	Due      Time
	// Lost is zero for a message that will arrive. Otherwise it is how far
	// along the way the message disappears, in thousandths.
	Lost int
}

// Flights returns the messages on their way, oldest first.
func (w *World) Flights() []*Flight {
	return slices.SortedFunc(maps.Values(w.flights), func(a, b *Flight) int { return cmp.Compare(a.ID, b.ID) })
}

// send puts a message on the network.
func (w *World) send(m raft.Message) {
	from, to := int(m.From), int(m.To)
	w.Stats.Messages++
	copies := 1
	if w.net.Duplicate > 0 && w.netRand.Chance(w.net.Duplicate) {
		copies = 2
	}
	// Messages travel as bytes, so the simulation also covers the encoding,
	// and two servers can never share memory by accident.
	data := raft.AppendMessage(nil, m)
	var text string
	if w.wantText() {
		text = describe(m)
	}
	for range copies {
		f := &Flight{From: from, To: to, Type: m.Type, Entries: len(m.Entries), Reject: m.Reject,
			Sent: w.now, Due: w.now + w.net.delay(w.netRand)}
		switch {
		case w.cut[from-1][to-1]:
			f.Lost = 500
		case w.net.Loss > 0 && w.netRand.Chance(w.net.Loss):
			f.Lost = 300 + w.netRand.Intn(400)
		}
		w.flight++
		f.ID = w.flight
		w.flights[f.ID] = f
		w.record(Record{Kind: Sent, Node: from, Peer: to, A: f.ID, B: hashBytes(data), Text: text})
		w.after(f.Due-w.now, func() { w.arrive(f, data, text) })
	}
}

func (w *World) arrive(f *Flight, data []byte, text string) {
	delete(w.flights, f.ID)
	n := w.nodes[f.To-1]
	if f.Lost != 0 || !n.up {
		w.Stats.Dropped++
		w.record(Record{Kind: Dropped, Node: f.From, Peer: f.To, A: f.ID, Text: text})
		return
	}
	m, rest, err := raft.DecodeMessage(data)
	if err != nil || len(rest) != 0 {
		w.violate("message encoding", "cannot decode a message of type %v: %v", f.Type, err)
		return
	}
	w.record(Record{Kind: Delivered, Node: f.From, Peer: f.To, A: f.ID, Text: text})
	n.receive(func() { n.rep.Step(m) })
}

// setCut opens or closes one direction of one link. Messages already under way
// on a link that is cut are lost.
func (w *World) setCut(from, to int, cut bool) {
	w.cut[from-1][to-1] = cut
	if !cut {
		return
	}
	// Each message is judged on its own, so the order does not matter here.
	for _, f := range w.flights {
		if f.From == from && f.To == to && f.Lost == 0 {
			f.Lost = 500
			if f.Due > f.Sent {
				f.Lost = max(f.Lost, int(1000*(w.now-f.Sent)/(f.Due-f.Sent)))
			}
		}
	}
}

// CutLink stops messages in one direction only.
func (w *World) CutLink(from, to int) {
	w.Stats.Partitions++
	w.setCut(from, to, true)
	w.record(Record{Kind: LinkCut, Node: from, Peer: to, Text: fmt.Sprintf("server %d can no longer reach server %d", from, to)})
}

// Partition cuts the network into the given servers and the rest. Earlier cuts
// are healed first.
func (w *World) Partition(side []int) {
	w.Stats.Partitions++
	in := make([]bool, len(w.nodes)+1)
	var mask uint64
	for _, id := range side {
		in[id] = true
		mask |= 1 << id
	}
	for a := range w.nodes {
		for b := range w.nodes {
			w.setCut(a+1, b+1, in[a+1] != in[b+1])
		}
	}
	w.record(Record{Kind: LinkCut, A: mask, Text: fmt.Sprintf("servers %v are cut off from the rest", side)})
}

// Heal removes every cut.
func (w *World) Heal() {
	for a := range w.nodes {
		for b := range w.nodes {
			w.cut[a][b] = false
		}
	}
	w.record(Record{Kind: LinkHealed})
}

// SetNetwork changes how messages sent from now on are treated.
func (w *World) SetNetwork(n Network) {
	w.net = n
	w.record(Record{Kind: NetworkChanged, A: uint64(n.MinDelay)<<32 | uint64(n.MaxDelay), B: uint64(n.Loss)<<32 | uint64(n.Duplicate),
		Text: fmt.Sprintf("delay %v to %v, loss %d, duplicates %d, late %d (per thousand)", n.MinDelay, n.MaxDelay, n.Loss, n.Duplicate, n.Late)})
}

// NetworkNow returns the current network settings.
func (w *World) NetworkNow() Network { return w.net }

// describe summarises a message for people.
func describe(m raft.Message) string {
	s := fmt.Sprintf("%v term=%d", m.Type, m.Term)
	switch m.Type {
	case raft.MsgPreVote, raft.MsgVote:
		s += fmt.Sprintf(" last=%d/%d", m.Index, m.LogTerm)
	case raft.MsgPreVoteResp, raft.MsgVoteResp:
		if m.Reject {
			s += " NO"
		} else {
			s += " YES"
		}
	case raft.MsgApp:
		s += fmt.Sprintf(" after=%d/%d commit=%d", m.Index, m.LogTerm, m.Commit)
		if n := len(m.Entries); n > 0 {
			s += fmt.Sprintf(" entries=%d..%d", m.Entries[0].Index, m.Entries[n-1].Index)
		}
	case raft.MsgAppResp:
		if m.Reject {
			s += fmt.Sprintf(" REJECTED %d, resume at %d/%d", m.Index, m.ConflictIndex, m.ConflictTerm)
		} else {
			s += fmt.Sprintf(" has=%d", m.Index)
		}
	case raft.MsgHeartbeat:
		s += fmt.Sprintf(" commit=%d round=%d", m.Commit, m.ReadRound)
	case raft.MsgHeartbeatResp:
		s += fmt.Sprintf(" round=%d", m.ReadRound)
	case raft.MsgSnapshot:
		s += fmt.Sprintf(" up to %d/%d (%d bytes)", m.Snapshot.Index, m.Snapshot.Term, len(m.Snapshot.Data))
	}
	return s
}
