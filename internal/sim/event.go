package sim

import (
	"fmt"
	"strings"
)

// Time is simulated time in microseconds.
type Time int64

const (
	Millisecond Time = 1000
	Second           = 1000 * Millisecond
)

func (t Time) String() string { return fmt.Sprintf("%d.%06ds", t/Second, t%Second) }

// event is something that will happen. Events at the same instant happen in
// the order they were scheduled, so the order is always defined.
type event struct {
	at  Time
	seq uint64
	do  func()
}

func (e event) before(o event) bool { return e.at < o.at || e.at == o.at && e.seq < o.seq }

// queue is a binary heap of events. The standard container/heap would box
// every event in an interface, which costs a third of the running time.
type queue []event

func (q *queue) push(e event) {
	h := append(*q, e)
	i := len(h) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if !h[i].before(h[parent]) {
			break
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
	*q = h
}

func (q *queue) pop() event {
	h := *q
	top := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h[last] = event{}
	h = h[:last]
	for i := 0; ; {
		child := 2*i + 1
		if child >= len(h) {
			break
		}
		if child+1 < len(h) && h[child+1].before(h[child]) {
			child++
		}
		if !h[child].before(h[i]) {
			break
		}
		h[i], h[child] = h[child], h[i]
		i = child
	}
	*q = h
	return top
}

// Kind says what a Record describes.
type Kind uint8

const (
	Sent Kind = iota + 1
	Dropped
	Delivered
	BecameLeader
	BecameCandidate
	SteppedDown
	Committed
	Installed
	Crashed
	Restarted
	Paused
	Slowed
	LinkCut
	LinkHealed
	NetworkChanged
	Called
	Returned
	FaultsStopped
)

// Record is one line of a run's history. Every field except Text and Flight goes
// into the trace hash, so two runs with equal hashes made the same decisions
// all the way. Those two only repeat what the other fields stand for.
type Record struct {
	At   Time
	Kind Kind
	Node int // the server or client it happened to
	Peer int // the other server, if there is one
	A, B uint64
	Text string
	// Flight is the message that a Sent, Dropped or Delivered record is about.
	Flight *Flight
}

func (r Record) String() string {
	var s string
	switch r.Kind {
	case Sent:
		s = fmt.Sprintf("server %d -> %d  %s", r.Node, r.Peer, r.Text)
	case Dropped:
		s = fmt.Sprintf("server %d -x %d  lost: %s", r.Node, r.Peer, r.Text)
	case Delivered:
		s = fmt.Sprintf("server %d <- %d  %s", r.Peer, r.Node, r.Text)
	case BecameLeader:
		s = fmt.Sprintf("server %d BECAME LEADER for term %d", r.Node, r.A)
	case BecameCandidate:
		s = fmt.Sprintf("server %d stands for election in term %d", r.Node, r.A)
	case SteppedDown:
		s = fmt.Sprintf("server %d is no longer leader (now in term %d)", r.Node, r.A)
	case Committed:
		s = fmt.Sprintf("entry %d (term %d) is committed, first seen on server %d: %s", r.A, r.B, r.Node, r.Text)
	case Installed:
		s = fmt.Sprintf("server %d installed a snapshot up to entry %d", r.Node, r.A)
	case Crashed:
		s = fmt.Sprintf("server %d CRASHED %s", r.Node, r.Text)
	case Restarted:
		s = fmt.Sprintf("server %d RESTARTED in term %d with the log up to entry %d", r.Node, r.B, r.A)
	case Paused:
		s = fmt.Sprintf("server %d is paused for %v", r.Node, Time(r.A))
	case Slowed:
		s = fmt.Sprintf("server %d has a disk that is %dx slower", r.Node, r.A)
	case LinkCut:
		s = "NETWORK CUT: " + r.Text
	case LinkHealed:
		s = "NETWORK HEALED"
	case NetworkChanged:
		s = "network: " + r.Text
	case Called:
		s = fmt.Sprintf("client %d calls    %s", r.Node, r.Text)
	case Returned:
		s = fmt.Sprintf("client %d gets    %s", r.Node, r.Text)
	case FaultsStopped:
		s = "FAULTS STOP: every server is up and the network is whole"
	}
	return r.At.String() + "  " + strings.TrimSpace(s)
}

// hasher is 64-bit FNV-1a over whole words.
type hasher uint64

const newHash hasher = 14695981039346656037

func (h *hasher) word(v uint64) {
	*h = (*h ^ hasher(v)) * 1099511628211
	// Plain FNV mixes upwards only. Folding the high half back in lets every
	// bit of a word affect every bit of the hash.
	*h ^= *h >> 32
}

func hashBytes[T []byte | string](b T) uint64 {
	h := newHash
	for i := range len(b) {
		c := b[i]
		h = (h ^ hasher(c)) * 1099511628211
	}
	h ^= h >> 32
	return uint64(h)
}
