package raft

import (
	"encoding/binary"
	"errors"
)

// ErrCorrupt means that some bytes do not decode to what they should be.
var ErrCorrupt = errors.New("raft: corrupt encoding")

// AppendEntry appends the encoding of e to b.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Term)
	b = binary.AppendUvarint(b, e.Index)
	b = append(b, byte(e.Type))
	return appendBytes(b, e.Data)
}

// DecodeEntry reads one entry from b and returns what follows it.
func DecodeEntry(b []byte) (Entry, []byte, error) {
	d := decoder{b: b}
	e := d.entry()
	return e, d.b, d.err
}

const flagReject = 1

// AppendMessage appends the encoding of m to b.
func AppendMessage(b []byte, m Message) []byte {
	b = append(b, byte(m.Type))
	var flags byte
	if m.Reject {
		flags |= flagReject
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
	return b
}

// DecodeMessage reads one message from b and returns what follows it. It is
// safe to call on untrusted bytes.
func DecodeMessage(b []byte) (Message, []byte, error) {
	d := decoder{b: b}
	var m Message
	m.Type = MessageType(d.byte())
	flags := d.byte()
	if m.Type == 0 || m.Type > maxMessageType || flags&^flagReject != 0 {
		d.fail()
	}
	m.Reject = flags&flagReject != 0
	m.From = NodeID(d.uvarint())
	m.To = NodeID(d.uvarint())
	m.Term = d.uvarint()
	m.Index = d.uvarint()
	m.LogTerm = d.uvarint()
	m.Commit = d.uvarint()
	m.ConflictIndex = d.uvarint()
	m.ConflictTerm = d.uvarint()
	m.ReadRound = d.uvarint()
	n := d.uvarint()
	// An entry takes at least four bytes, so a larger count is a lie. Checking
	// it first stops a tiny message from asking for a huge allocation.
	if n > uint64(len(d.b))/4 {
		d.fail()
	}
	if d.err == nil && n > 0 {
		m.Entries = make([]Entry, 0, n)
		for range n {
			m.Entries = append(m.Entries, d.entry())
		}
	}
	if d.err != nil {
		return Message{}, nil, d.err
	}
	return m, d.b, nil
}

func appendBytes(b, data []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(data)))
	return append(b, data...)
}

// decoder reads fields until one fails, then returns zero values. Callers
// check err once at the end.
type decoder struct {
	b   []byte
	err error
}

func (d *decoder) fail() {
	d.err = ErrCorrupt
	d.b = nil
}

func (d *decoder) byte() byte {
	if len(d.b) == 0 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	if n == 0 {
		return nil
	}
	v := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return v
}

func (d *decoder) entry() Entry {
	var e Entry
	e.Term = d.uvarint()
	e.Index = d.uvarint()
	e.Type = EntryType(d.byte())
	if e.Type > EntryNoop {
		d.fail()
	}
	e.Data = d.bytes()
	return e
}
