package raft

import (
	"encoding/binary"

	"github.com/Ken-Kanike/splitproof/internal/wire"
)

// AppendEntry appends the encoding of e to b.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Term)
	b = binary.AppendUvarint(b, e.Index)
	b = append(b, byte(e.Type))
	return wire.AppendBytes(b, e.Data)
}

// DecodeEntry reads one entry from b and returns what follows it.
func DecodeEntry(b []byte) (Entry, []byte, error) {
	r := wire.NewReader(b)
	e := readEntry(r)
	return e, r.Rest(), r.Err()
}

const (
	flagReject   = 1
	flagSnapshot = 2
)

// AppendMessage appends the encoding of m to b.
func AppendMessage(b []byte, m Message) []byte {
	b = append(b, byte(m.Type))
	var flags byte
	if m.Reject {
		flags |= flagReject
	}
	if m.Snapshot != nil {
		flags |= flagSnapshot
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(m.From))
	b = binary.AppendUvarint(b, uint64(m.To))
	b = binary.AppendUvarint(b, m.Term)
	b = binary.AppendUvarint(b, m.Index)
	b = binary.AppendUvarint(b, m.LogTerm)
	b = binary.AppendUvarint(b, m.Commit)
	b = binary.AppendUvarint(b, m.ConflictIndex)
	b = binary.AppendUvarint(b, m.ConflictTerm)
	b = binary.AppendUvarint(b, m.ReadRound)
	b = binary.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = AppendEntry(b, e)
	}
	if s := m.Snapshot; s != nil {
		b = binary.AppendUvarint(b, s.Index)
		b = binary.AppendUvarint(b, s.Term)
		b = wire.AppendBytes(b, s.Data)
	}
	return b
}

// Size returns the length of m's encoding, rounded up. Queues use it to limit
// how much memory waiting messages hold, without encoding them first.
func (m Message) Size() int {
	n := maxMessageHead
	for _, e := range m.Entries {
		n += maxEntryHead + len(e.Data)
	}
	if m.Snapshot != nil {
		n += maxEntryHead + len(m.Snapshot.Data)
	}
	return n
}

const (
	// maxMessageHead covers the type, the flags, nine numbers and a count, and
	// maxEntryHead covers three numbers and the type. Each number takes at
	// most binary.MaxVarintLen64 bytes.
	maxMessageHead = 2 + 10*binary.MaxVarintLen64
	maxEntryHead   = 1 + 3*binary.MaxVarintLen64
)

// DecodeMessage reads one message from b and returns what follows it. It is
// safe to call on untrusted bytes.
func DecodeMessage(b []byte) (Message, []byte, error) {
	r := wire.NewReader(b)
	var m Message
	m.Type = MessageType(r.Byte())
	flags := r.Byte()
	if m.Type == 0 || m.Type > maxMessageType || flags&^(flagReject|flagSnapshot) != 0 {
		r.Fail()
	}
	m.Reject = flags&flagReject != 0
	m.From = NodeID(r.Uvarint())
	m.To = NodeID(r.Uvarint())
	m.Term = r.Uvarint()
	m.Index = r.Uvarint()
	m.LogTerm = r.Uvarint()
	m.Commit = r.Uvarint()
	m.ConflictIndex = r.Uvarint()
	m.ConflictTerm = r.Uvarint()
	m.ReadRound = r.Uvarint()
	if n := r.Count(minEntrySize); n > 0 {
		m.Entries = make([]Entry, 0, n)
		for range n {
			m.Entries = append(m.Entries, readEntry(r))
		}
	}
	if flags&flagSnapshot != 0 {
		m.Snapshot = &Snapshot{Index: r.Uvarint(), Term: r.Uvarint(), Data: r.Bytes()}
	}
	if err := r.Err(); err != nil {
		return Message{}, nil, err
	}
	return m, r.Rest(), nil
}

// minEntrySize is the encoded size of an entry with no data and small numbers.
const minEntrySize = 4

func readEntry(r *wire.Reader) Entry {
	var e Entry
	e.Term = r.Uvarint()
	e.Index = r.Uvarint()
	e.Type = EntryType(r.Byte())
	if e.Type > EntryNoop {
		r.Fail()
	}
	e.Data = r.Bytes()
	return e
}
