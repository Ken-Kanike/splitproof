package check

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
)

// The search builds an order from the front, one operation at a time. An
// operation may come next only if no other unplaced operation had already
// returned before it was called. So the candidates are always the operations
// called before the earliest return among those not yet placed.
//
// Writes with an unknown outcome are kept apart. They never have to be placed,
// so they are only brought in when an answer cannot be explained without them.
// A run with many timeouts has many of these writes, and trying every subset
// of them would take forever.

// need says when an operation can come next, given the register's content.
type need uint8

const (
	anything  need = iota // the content does not matter
	equal                 // the content must be want
	different             // the content must be anything but want
)

// effect is an operation reduced to what it needs and what it leaves behind.
type effect struct {
	need   need
	want   int32
	writes bool
	next   int32 // content afterwards, if writes is set
}

func (e effect) fits(content int32) bool {
	switch e.need {
	case equal:
		return content == e.want
	case different:
		return content != e.want
	}
	return true
}

// absent is the number of the missing value. Every register starts with it.
const absent int32 = 0

// interner numbers the distinct values of a history, so that comparing two of
// them does not mean comparing strings.
type interner map[string]int32

func (in interner) id(v Value) int32 {
	if !v.Present {
		return absent
	}
	id, ok := in[v.Data]
	if !ok {
		id = int32(len(in)) + 1
		in[v.Data] = id
	}
	return id
}

func (in interner) effect(op Op) effect {
	switch op.Kind {
	case Put:
		return effect{writes: true, next: in.id(Value{Present: true, Data: op.Arg})}
	case Delete:
		return effect{writes: true, next: absent}
	case CAS:
		want, next := in.id(op.Expect), in.id(Value{Present: true, Data: op.Arg})
		if !op.Unknown && !op.Swapped {
			return effect{need: different, want: want}
		}
		// Swapping a value for itself is no more than a read.
		return effect{need: equal, want: want, writes: want != next, next: next}
	default:
		return effect{need: equal, want: in.id(op.Out)}
	}
}

// answered is an operation whose result the client saw. It must be placed.
type answered struct {
	effect
	call, ret int64
}

// maybe is a write whose outcome is unknown. It may be placed or left out.
type maybe struct {
	effect
	call int64

	// twin is the previous maybe with the same effect, or -1. The two are
	// interchangeable and the twin became available first, so this one is only
	// worth trying after the twin has been placed.
	twin int32
}

// link is an element of the doubly linked list of events. With n answered
// operations, element 0 is the list's head, 1..n are their calls and n+1..2n
// are their returns.
type link struct{ prev, next int32 }

// move is one way to continue the order: first the maybes in via, then op.
type move struct {
	op  int32
	via []int32

	// Where to back up to before making the move.
	placed  int
	content int32
}

// visit records which maybes were used up when a situation was explored.
type visit struct {
	used  []uint64
	older int32 // the previous visit to the same situation, or -1
}

type searcher struct {
	answered []answered // sorted by call
	maybes   []maybe    // sorted by call
	makers   [][]int32  // makers[v] lists the maybes that write v, sorted by call

	// events holds the calls and returns of unplaced operations, sorted by
	// time. Placing an operation unlinks its two events. The links inside an
	// unlinked event stay as they were, which is what makes undoing cheap.
	events []link

	// placed is the order built so far. An entry i >= 0 is an answered
	// operation, and an entry i < 0 is the maybe with index ^i.
	placed  []int32
	used    []uint64 // bit set of the maybes in placed
	content int32    // what the register holds after everything in placed

	// These count operations per value. sources[v] is the number of unplaced
	// operations that write v, and demand[v] the number of unplaced answered
	// ones that need it. asked[v] is the number that could tell v from another
	// value: unplaced answered ones, and all maybes.
	sources []int32
	demand  []int32
	asked   []int32

	// doomed is set when the content moves on from a value that is still in
	// demand but has no source left. Such an order cannot be completed.
	doomed bool

	todo   []move           // alternatives not tried yet, best one last
	seen   map[string]int32 // the latest visit to every situation explored
	visits []visit

	// Buffers that firstVisit reuses.
	key  []byte
	bits []uint64

	steps, maxSteps int
	frontier        int64 // the latest deadline the search got to
}

// search looks for a valid order of one key's operations, which must be sorted
// by Call. For a violation it also returns the time of the latest answer that
// it tried to explain. That is where the problem is likely to be.
func search(ops []Op, maxSteps int) (v Verdict, frontier int64) {
	s := newSearcher(ops)
	s.maxSteps = maxSteps
	return s.run(), s.frontier
}

func newSearcher(ops []Op) *searcher {
	s := &searcher{seen: make(map[string]int32), frontier: math.MinInt64}
	in := make(interner)
	last := make(map[effect]int32)
	for _, op := range ops {
		if !op.Unknown {
			s.answered = append(s.answered, answered{in.effect(op), op.Call, op.Return})
			continue
		}
		if op.Kind == Get {
			continue // a read nobody saw the answer of
		}
		e := in.effect(op)
		if !e.writes {
			continue
		}
		m := maybe{effect: e, call: op.Call, twin: -1}
		if t, ok := last[e]; ok {
			m.twin = t
		}
		last[e] = int32(len(s.maybes))
		s.maybes = append(s.maybes, m)
	}

	values := len(in) + 1
	s.makers = make([][]int32, values)
	s.sources = make([]int32, values)
	s.demand = make([]int32, values)
	s.asked = make([]int32, values)
	for i, m := range s.maybes {
		s.makers[m.next] = append(s.makers[m.next], int32(i))
		s.sources[m.next]++
		if m.need == equal {
			s.asked[m.want]++
		}
	}
	for _, a := range s.answered {
		s.count(a.effect, 1)
	}
	s.used = make([]uint64, (len(s.maybes)+63)/64)
	s.linkEvents()
	return s
}

// linkEvents merges the calls, which are already sorted, with the returns.
func (s *searcher) linkEvents() {
	n := int32(len(s.answered))
	returns := make([]int32, n)
	for i := range returns {
		returns[i] = int32(i)
	}
	slices.SortFunc(returns, func(a, b int32) int {
		return cmp.Compare(s.answered[a].ret, s.answered[b].ret)
	})

	s.events = make([]link, 2*n+1)
	tail := int32(0)
	add := func(e int32) {
		s.events[tail].next = e
		s.events[e].prev = tail
		tail = e
	}
	call := int32(0)
	for _, r := range returns {
		// On a tie the call goes first, because only a strictly earlier return
		// puts one operation before another.
		for call < n && s.answered[call].call <= s.answered[r].ret {
			add(1 + call)
			call++
		}
		add(1 + n + r)
	}
	s.events[tail].next = 0
	s.events[0].prev = tail
}

func (s *searcher) run() Verdict {
	for {
		s.placeReads()
		if s.events[0].next == 0 {
			return Consistent
		}
		if !s.doomed && s.firstVisit() {
			s.addMoves()
		}
		// Running out of steps may have cut addMoves short, so check for it
		// before taking an empty todo list as proof that there is no order.
		if s.steps++; s.steps > s.maxSteps {
			return Inconclusive
		}
		if len(s.todo) == 0 {
			return Violation
		}
		last := len(s.todo) - 1
		m := s.todo[last]
		s.todo = s.todo[:last]
		s.undo(m)
		for _, i := range m.via {
			s.placeMaybe(i)
		}
		s.place(m.op)
	}
}

// candidate returns the operation that event e is the call of, or false if e
// is something else. The operations that can be placed next are those whose
// calls are at the front of the list, before the first return.
func (s *searcher) candidate(e int32) (op int32, ok bool) {
	return e - 1, e != 0 && int(e) <= len(s.answered)
}

// firstReturn returns the event and the time of the earliest return among
// unplaced operations. Whatever was called later cannot be placed yet.
func (s *searcher) firstReturn() (e int32, time int64) {
	e = s.events[0].next
	for int(e) <= len(s.answered) {
		e = s.events[e].next
	}
	return e, s.answered[int(e)-1-len(s.answered)].ret
}

// placeReads places every candidate that fits and does not write. That needs
// no alternatives: such an operation leaves the content alone, so placing it
// at the first opportunity cannot get in the way of anything else.
func (s *searcher) placeReads() {
	e := s.events[0].next
	for {
		op, ok := s.candidate(e)
		if !ok {
			return
		}
		if a := &s.answered[op]; a.writes || !a.fits(s.content) {
			e = s.events[e].next
			continue
		}
		// Placing may remove the first return as well and so bring in new
		// candidates. Continue from the previous event, which stays.
		prev := s.events[e].prev
		s.place(op)
		e = s.events[prev].next
	}
}

// addMoves adds every way to place one more answered operation.
//
// A maybe is only considered as a means to an end, directly before the
// operation that needs it. This loses nothing. Take a valid order with as few
// maybes as possible. If the operation after some maybe would also have fitted
// without it, then the maybe could have been dropped if that operation writes,
// or moved behind it if it only reads.
//
// The move added last is tried first. Moves without maybes are the best bet,
// because they keep all options open, and among them the operation that was
// called first.
func (s *searcher) addMoves() {
	end, deadline := s.firstReturn()
	s.frontier = max(s.frontier, deadline)
	for e := s.events[end].prev; e != 0; e = s.events[e].prev {
		op := e - 1
		switch a := &s.answered[op]; {
		case a.fits(s.content):
			// see below
		case a.need == equal:
			s.reach(a.want, op, nil, deadline)
		default:
			s.leave(op, deadline)
		}
	}
	for e := s.events[end].prev; e != 0; e = s.events[e].prev {
		if op := e - 1; s.answered[op].fits(s.content) {
			s.addMove(op, nil)
		}
	}
}

func (s *searcher) addMove(op int32, via []int32) {
	s.todo = append(s.todo, move{op, via, len(s.placed), s.content})
}

// reach adds the moves that first turn the content into want using maybes, and
// then place the maybes in via, followed by op.
//
// It works backwards. A put or delete produces want from anything. A swap
// needs the right content before it, which may take another maybe to get.
func (s *searcher) reach(want, op int32, via []int32, deadline int64) {
	for _, i := range s.makers[want] {
		m := &s.maybes[i]
		if m.call > deadline {
			return
		}
		if !s.available(i) {
			continue
		}
		if s.steps++; s.steps > s.maxSteps {
			return
		}
		via := append([]int32{i}, via...)
		if m.fits(s.content) {
			s.addMove(op, via)
			continue
		}
		// Passing through the same content twice would be a pointless detour.
		detour := slices.ContainsFunc(via, func(j int32) bool { return s.maybes[j].next == m.want })
		if !detour {
			s.reach(m.want, op, via, deadline)
		}
	}
}

// leave adds the moves that use a maybe to get away from the current content,
// which is the one that op cannot follow. One maybe is always enough.
func (s *searcher) leave(op int32, deadline int64) {
	for i := range s.maybes {
		m := &s.maybes[i]
		if m.call > deadline {
			return
		}
		if s.available(int32(i)) && m.fits(s.content) && m.next != s.content {
			s.steps++
			s.addMove(op, []int32{int32(i)})
		}
	}
}

func (s *searcher) available(i int32) bool {
	twin := s.maybes[i].twin
	return !hasBit(s.used, i) && (twin < 0 || hasBit(s.used, twin))
}

func (s *searcher) placeMaybe(i int32) {
	setBit(s.used, i)
	next := s.maybes[i].next
	s.sources[next]--
	s.write(next)
	s.placed = append(s.placed, ^i)
}

func (s *searcher) place(op int32) {
	a := &s.answered[op]
	s.count(a.effect, -1)
	if a.writes {
		s.write(a.next)
	}
	s.unlink(1 + op)
	s.unlink(1 + op + int32(len(s.answered)))
	s.placed = append(s.placed, op)
}

// undo returns to the point where the move m was added.
func (s *searcher) undo(m move) {
	for len(s.placed) > m.placed {
		op := s.placed[len(s.placed)-1]
		s.placed = s.placed[:len(s.placed)-1]
		if op < 0 {
			clearBit(s.used, ^op)
			s.sources[s.maybes[^op].next]++
			continue
		}
		s.relink(1 + op + int32(len(s.answered)))
		s.relink(1 + op)
		s.count(s.answered[op].effect, 1)
	}
	s.content = m.content
	s.doomed = false
}

// count adds n to the counters that an unplaced answered operation appears in.
func (s *searcher) count(e effect, n int32) {
	if e.writes {
		s.sources[e.next] += n
	}
	if e.need == equal {
		s.demand[e.want] += n
	}
	if e.need != anything {
		s.asked[e.want] += n
	}
}

func (s *searcher) write(next int32) {
	if old := s.content; old != next && s.demand[old] > 0 && s.sources[old] == 0 {
		s.doomed = true
	}
	s.content = next
}

func (s *searcher) unlink(e int32) {
	l := s.events[e]
	s.events[l.prev].next = l.next
	s.events[l.next].prev = l.prev
}

// relink reverses unlink. Events must be put back in the opposite order of
// their removal, so that the neighbours an event remembers are in the list.
func (s *searcher) relink(e int32) {
	l := s.events[e]
	s.events[l.prev].next = e
	s.events[l.next].prev = e
}

// firstVisit reports whether the search is in a new situation, and remembers
// it. What can still follow depends only on which operations are placed and on
// the content, not on the order that led here, so there is no point in
// exploring the same situation twice. Nor is there in exploring it again with
// fewer maybes left than before: spare maybes never hurt.
//
// Spelling out the set of placed operations would take space proportional to
// the history for every situation. The candidates that were passed over say
// the same in a few bytes: the first return belongs to one of them, and every
// operation that was called before that return and is not a candidate has been
// placed.
//
// The key is a full description and not a hash. The map compares whole keys,
// so two situations are never confused.
func (s *searcher) firstVisit() bool {
	s.key = binary.AppendUvarint(s.key[:0], uint64(s.content))
	prev := int32(-1)
	for e := s.events[0].next; ; e = s.events[e].next {
		op, ok := s.candidate(e)
		if !ok {
			break
		}
		s.key = binary.AppendUvarint(s.key, uint64(op-prev))
		prev = op
	}
	s.normalizeUsed()

	latest, ok := s.seen[string(s.key)]
	if !ok {
		latest = -1
	}
	for i, n := latest, 1; i >= 0; i, n = s.visits[i].older, n+1 {
		if contains(s.bits, s.visits[i].used) {
			return false
		}
		if n%32 == 0 {
			s.steps++ // comparing is cheap, but not free
		}
	}

	// Consecutive visits mostly agree on the maybes. Let them share a copy.
	v := visit{older: latest}
	if n := len(s.visits); n > 0 && slices.Equal(s.visits[n-1].used, s.bits) {
		v.used = s.visits[n-1].used
	} else {
		v.used = slices.Clone(s.bits)
	}
	s.seen[string(s.key)] = int32(len(s.visits))
	s.visits = append(s.visits, v)
	return true
}

// normalizeUsed sets bits to a copy of used in which it does not matter which
// of several equally useful maybes were used up, only how many. This is about
// puts of values that nobody asks about any more. They are still good for
// explaining why a swap was refused, but any of them will do. A long history
// collects many of these, and without this step the search would have to go
// through all ways to choose from them.
func (s *searcher) normalizeUsed() {
	s.bits = append(s.bits[:0], s.used...)
	alike := func(i int32) bool {
		m := &s.maybes[i]
		return m.need == anything && s.asked[m.next] == 0
	}
	first := int32(0)
	for i := range int32(len(s.maybes)) {
		if !hasBit(s.used, i) || !alike(i) {
			continue
		}
		for !alike(first) {
			first++
		}
		clearBit(s.bits, i)
		setBit(s.bits, first)
		first++
	}
}

func hasBit(set []uint64, i int32) bool { return set[i/64]&(1<<(i%64)) != 0 }
func setBit(set []uint64, i int32)      { set[i/64] |= 1 << (i % 64) }
func clearBit(set []uint64, i int32)    { set[i/64] &^= 1 << (i % 64) }

// contains reports whether set includes all of sub. They have the same length.
func contains(set, sub []uint64) bool {
	for i, w := range sub {
		if w&^set[i] != 0 {
			return false
		}
	}
	return true
}
