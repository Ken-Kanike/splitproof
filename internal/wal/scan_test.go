package wal

import (
	"hash/crc32"
	"math/rand/v2"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

func TestRunningChecksums(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	b := make([]byte, 1000)
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	for _, from := range []int{0, 1, 63, 64, 500, 999, 1000} {
		sums := newRunningChecksums(b, from)
		for range 2000 {
			start := from + rng.IntN(len(b)-from+1)
			end := start + rng.IntN(len(b)-start+1)
			before := rng.Uint32()
			want := crc32.Update(before, castagnoli, b[start:end])
			if got := sums.between(start, end, before); got != want {
				t.Fatalf("from %d: checksum of [%d:%d] after %#x is %#x, want %#x", from, start, end, before, got, want)
			}
		}
	}
}

// The scan must find a record at any offset, whatever is around it, and must
// agree with simply trying every offset.
func TestScanFindsRecordAnywhere(t *testing.T) {
	const seq = 9
	rng := rand.New(rand.NewPCG(1, 2))
	for range 3000 {
		b := make([]byte, rng.IntN(300))
		for i := range b {
			b[i] = byte(rng.IntN(3)) // low bytes look like lengths and types
		}
		at := len(b)
		if rng.IntN(3) > 0 {
			b = append(b, sealedBatch(seq, int64(at), nil, raft.Entry{Index: 1, Term: 1, Data: make([]byte, rng.IntN(200))})...)
			b = append(b, make([]byte, rng.IntN(20))...)
		}
		from := rng.IntN(len(b) + 1)
		want := true
		for off := from; off < len(b); off++ {
			if _, _, ok := parseRecord(b, seq, off); ok {
				want = false
			}
		}
		if got := noRecordFrom(b, seq, from); got != want {
			t.Fatalf("noRecordFrom(%d of %d bytes, record at %d) = %v, want %v", from, len(b), at, got, want)
		}
	}
}

// These bytes come from a user and are chosen to be slow: every fifth one
// starts something that looks like a record of a megabyte. Checking them one by
// one would read about 200 gigabytes.
func hostileValue() []byte {
	b := make([]byte, 0, 2<<20)
	for len(b) < cap(b)-5 {
		b = append(b, byte(len(b)), byte(len(b)>>8), 0x10, 0, typeBatch)
	}
	return b
}

func TestScanOfHostileValue(t *testing.T) {
	if !noRecordFrom(hostileValue(), 1, 0) {
		t.Error("found a record")
	}
}

func BenchmarkScan(b *testing.B) {
	value := hostileValue()
	b.SetBytes(int64(len(value)))
	for b.Loop() {
		noRecordFrom(value, 1, 0)
	}
}
