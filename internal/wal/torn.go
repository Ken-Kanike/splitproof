package wal

import (
	"encoding/binary"
	"hash/crc32"
	"math/bits"
)

// noRecordFrom reports whether b, the contents of segment seq, holds no intact
// record that starts at offset from or later.
//
// This is what separates a torn write from damage. A record is only written
// after the one before it was synced. So if an intact record follows a bad one,
// the bad one was once complete and confirmed, and something damaged it later.
//
// The length field of a bad record cannot be trusted, so an intact record may
// start at any byte and every offset has to be tried. Checking each candidate
// the simple way would take time proportional to the square of the size. A user
// could fill a value with bytes that all look like the start of a long record,
// and a node that lost power while writing it would be busy for minutes at the
// next start. Instead the checksum of every candidate is worked out from
// running checksums of the file, in the same small time for any length.
func noRecordFrom(b []byte, seq uint64, from int) bool {
	sums := newRunningChecksums(b, from)
	for off := from; off < len(b); off++ {
		rec, ok := recordAt(b, off)
		if !ok {
			continue
		}
		end := off + len(rec)
		want := binary.LittleEndian.Uint32(b[end:])
		if sums.between(off, end, placeChecksum(seq, uint64(off))) == want {
			return false
		}
	}
	return true
}

// runningChecksums can tell the CRC-32C of any range of b that starts at or
// after from.
//
// It rests on one property of a CRC. Appending n bytes B to some data A changes
// the checksum like this, where ^ is exclusive or and shift(c, n) is a function
// of c and n alone:
//
//	crc(A followed by B) = shift(crc(A), n) ^ crc(B)
//
// With A = everything before a range and B = the range itself, crc(B) follows
// from two running checksums, without looking at B again.
type runningChecksums struct {
	b    []byte
	from int
	// every holds the checksum of b[from:from+i*stride] at position i. Storing
	// one for each byte would take four times the memory of b.
	every []uint32

	// Records in a row often have the same length, so the last shift is kept.
	lastLen   int
	lastShift uint32
}

const stride = 64

func newRunningChecksums(b []byte, from int) *runningChecksums {
	s := &runningChecksums{b: b, from: from, lastShift: xToThe0}
	s.every = make([]uint32, 0, (len(b)-from)/stride+1)
	crc := uint32(0)
	for i := from; ; i += stride {
		s.every = append(s.every, crc)
		if i+stride > len(b) {
			return s
		}
		crc = crc32.Update(crc, castagnoli, b[i:i+stride])
	}
}

// upTo returns the checksum of b[from:end].
func (s *runningChecksums) upTo(end int) uint32 {
	i := (end - s.from) / stride
	return crc32.Update(s.every[i], castagnoli, s.b[s.from+i*stride:end])
}

// between returns the checksum of b[start:end], continued from the checksum of
// something that comes before it.
func (s *runningChecksums) between(start, end int, before uint32) uint32 {
	// The range is appended to two different things here: to b[from:start] and
	// to whatever has the checksum before. In the exclusive or of both cases
	// crc(B) cancels out, and what is left is one shift.
	if n := end - start; n != s.lastLen {
		s.lastLen, s.lastShift = n, xToThe8n(n)
	}
	return s.upTo(end) ^ multiply(s.upTo(start)^before, s.lastShift)
}

// A CRC treats data as one long polynomial whose coefficients are the bits, and
// the checksum is the remainder after division by a fixed polynomial. Appending
// n bytes multiplies the polynomial by x to the power 8n, so shift(c, n) is a
// multiplication by that power. In a uint32 the highest bit is the coefficient
// of x to the power 0.
const (
	xToThe0 = 1 << 31
	xToThe8 = 1 << 23
)

// multiply returns the product of two remainders, again as a remainder.
func multiply(a, b uint32) uint32 {
	var product uint32
	for a != 0 {
		if a&xToThe0 != 0 {
			product ^= b
		}
		a <<= 1
		// Multiply b by x. A bit that falls off the end stands for a power
		// that the fixed polynomial reduces.
		b = b>>1 ^ crc32.Castagnoli&-(b&1)
	}
	return product
}

// powers holds x to the power 8 times 2 to the power i, for each bit i that a
// record length can have.
var powers = func() (p [bits.UintSize - 1]uint32) {
	p[0] = xToThe8
	for i := 1; i < len(p); i++ {
		p[i] = multiply(p[i-1], p[i-1])
	}
	return p
}()

// xToThe8n returns x to the power 8n, built from the powers for the bits of n.
func xToThe8n(n int) uint32 {
	result := uint32(xToThe0)
	for rest := uint(n); rest != 0; rest &= rest - 1 {
		result = multiply(result, powers[bits.TrailingZeros(rest)])
	}
	return result
}
