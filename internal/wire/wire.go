// Package wire reads the compact binary encoding used for messages, log
// entries, commands and snapshots.
package wire

import (
	"encoding/binary"
	"errors"
)

// ErrCorrupt means that some bytes do not decode to what they should be.
var ErrCorrupt = errors.New("corrupt encoding")

// AppendBytes appends the length of data and then data itself.
func AppendBytes[T []byte | string](b []byte, data T) []byte {
	b = binary.AppendUvarint(b, uint64(len(data)))
	return append(b, data...)
}

// Reader reads fields until one fails, and returns zero values after that.
// Callers read everything they expect and check Err once at the end. It never
// allocates more than the input holds, so it is safe on untrusted bytes.
type Reader struct {
	b   []byte
	err error
}

// NewReader reads from b, which must not change while the reader is in use.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

// Err returns ErrCorrupt if any read has failed.
func (r *Reader) Err() error { return r.err }

// Rest returns the bytes that have not been read.
func (r *Reader) Rest() []byte { return r.b }

// Fail marks the input as corrupt.
func (r *Reader) Fail() {
	r.err = ErrCorrupt
	r.b = nil
}

// End marks the input as corrupt if anything is left.
func (r *Reader) End() {
	if len(r.b) > 0 {
		r.Fail()
	}
}

// Byte reads one byte.
func (r *Reader) Byte() byte {
	if len(r.b) == 0 {
		r.Fail()
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

// Uvarint reads a variable-length integer.
func (r *Reader) Uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.Fail()
		return 0
	}
	r.b = r.b[n:]
	return v
}

// Count reads the number of items that follow, each at least minSize bytes
// long. A count the input cannot hold is rejected here, before anyone
// allocates memory for it.
func (r *Reader) Count(minSize int) int {
	n := r.Uvarint()
	if n > uint64(len(r.b)/minSize) {
		r.Fail()
		return 0
	}
	return int(n)
}

// Bytes reads a length and that many bytes, and returns a copy.
func (r *Reader) Bytes() []byte {
	v := r.view()
	if len(v) == 0 {
		return nil
	}
	return append([]byte(nil), v...)
}

// String reads a length and that many bytes.
func (r *Reader) String() string { return string(r.view()) }

func (r *Reader) view() []byte {
	n := r.Count(1)
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}
