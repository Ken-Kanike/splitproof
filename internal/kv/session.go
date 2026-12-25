package kv

import (
	"container/list"
	"encoding/binary"

	"github.com/Ken-Kanike/splitproof/internal/wire"
)

// MaxSessions bounds how many clients are remembered. Every server must use
// the same number, because it decides which session is forgotten next.
const MaxSessions = 4096

// session remembers the last write of one client.
//
// A client that gets no answer cannot know whether its write happened, so it
// sends the same write again. The log may then hold it twice. The sequence
// number lets every server recognise the second copy and return the first
// answer instead of applying it again.
type session struct {
	id     uint64
	seq    uint64
	result Result
}

// sessions is ordered by last use, oldest first. The order comes only from the
// log, so every server forgets the same client at the same moment.
type sessions struct {
	max   int
	byID  map[uint64]*list.Element // of *session
	order *list.List
}

func newSessions(limit int) *sessions {
	return &sessions{max: limit, byID: map[uint64]*list.Element{}, order: list.New()}
}

func (s *sessions) add(v *session) {
	s.byID[v.id] = s.order.PushBack(v)
	for s.order.Len() > s.max {
		oldest := s.order.Remove(s.order.Front()).(*session)
		delete(s.byID, oldest.id)
	}
}

// use returns a session and marks it as recently used.
func (s *sessions) use(id uint64) *session {
	e := s.byID[id]
	if e == nil {
		return nil
	}
	s.order.MoveToBack(e)
	return e.Value.(*session)
}

func (s *sessions) appendTo(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(s.order.Len()))
	for e := s.order.Front(); e != nil; e = e.Next() {
		v := e.Value.(*session)
		b = binary.AppendUvarint(b, v.id)
		b = binary.AppendUvarint(b, v.seq)
		b = append(b, byte(v.result.Status))
		b = appendValue(b, v.result.Current)
	}
	return b
}

func readSessions(r *wire.Reader, limit int) *sessions {
	s := newSessions(limit)
	n := r.Count(4)
	if n > limit {
		r.Fail()
		return s
	}
	for range n {
		v := &session{id: r.Uvarint(), seq: r.Uvarint()}
		v.result.Status = Status(r.Byte())
		v.result.Current = readValue(r)
		if v.id == 0 || s.byID[v.id] != nil || v.result.Status > maxStatus {
			r.Fail()
			return s
		}
		s.add(v)
	}
	return s
}
