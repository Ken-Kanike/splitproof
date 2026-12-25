package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

func sealedBatch(seq uint64, offset int64, hs *raft.HardState, entries ...raft.Entry) []byte {
	return sealRecord(appendBatch(beginRecord(nil, typeBatch), hs, entries), 0, seq, offset)
}

func TestRecordIsOnlyValidInItsPlace(t *testing.T) {
	const seq, offset = 3, 50
	rec := sealedBatch(seq, offset, nil, raft.Entry{Index: 1, Term: 1, Data: []byte("data")})
	at := func(offset int) []byte { return append(make([]byte, offset), rec...) }

	if recordType, _, ok := parseRecord(at(offset), seq, offset); !ok || recordType != typeBatch {
		t.Fatal("the record is not valid where it was written")
	}
	if _, _, ok := parseRecord(at(offset), seq+1, offset); ok {
		t.Error("the record is valid in another segment")
	}
	if _, _, ok := parseRecord(at(offset+1), seq, offset+1); ok {
		t.Error("the record is valid at another offset")
	}
}

func TestPlaceChecksum(t *testing.T) {
	for _, v := range [][2]uint64{{0, 0}, {1, 36}, {1 << 63, 0xdeadbeefcafe}, {^uint64(0), ^uint64(0)}} {
		b := binary.LittleEndian.AppendUint64(nil, v[0])
		b = binary.LittleEndian.AppendUint64(b, v[1])
		if got, want := placeChecksum(v[0], v[1]), crc32.Checksum(b, castagnoli); got != want {
			t.Errorf("placeChecksum(%d, %d) = %#x, want %#x", v[0], v[1], got, want)
		}
	}
}

func TestZerosAreNoRecord(t *testing.T) {
	b := make([]byte, 64)
	for off := range b {
		if _, ok := recordAt(b, off); ok {
			t.Fatalf("found a record in zeros at %d", off)
		}
	}
}

// A length field can say anything. It must be checked before it is used.
func TestAbsurdLengths(t *testing.T) {
	for _, length := range []uint32{12, 13, maxPayload, maxPayload + 1, 1<<31 - 1, 1 << 31, 1<<32 - 1} {
		b := binary.LittleEndian.AppendUint32(nil, length)
		b = append(b, typeBatch)
		b = append(b, make([]byte, 11+recordTail)...) // room for 11 bytes
		if _, ok := recordAt(b, 0); ok {
			t.Errorf("accepted length %d", length)
		}
	}
}

func TestHeader(t *testing.T) {
	want := header{seq: 1 << 40, checkpoint: true, body: 12345}
	b := appendHeader(nil, want)
	if len(b) != headerSize {
		t.Fatalf("a header has %d bytes", len(b))
	}
	if got, err := parseHeader(append(b, "and more"...)); err != nil || got != want {
		t.Errorf("got %+v, %v; want %+v", got, err, want)
	}

	// A file from a newer version is intact, so the message must not send
	// somebody looking for a broken disk.
	for _, field := range []int{8, 12} { // version, flags
		newer := append([]byte(nil), b[:32]...)
		newer[field] = 2
		newer = binary.LittleEndian.AppendUint32(newer, crc32.Checksum(newer, castagnoli))
		if _, err := parseHeader(newer); err == nil || errors.Is(err, errBadHeader) {
			t.Errorf("changed byte %d: %v", field, err)
		}
	}
}

func TestFileNames(t *testing.T) {
	for _, seq := range []uint64{0, 1, 0xabcdef, ^uint64(0)} {
		if got, ok := parseSegmentName(segmentName(seq)); !ok || got != seq {
			t.Errorf("%s parses to %d, %v", segmentName(seq), got, ok)
		}
	}
	for _, name := range []string{
		"", "wal-.log", "wal-1.log", "0000000000000001", "wal-0000000000000001", "0000000000000001.log",
		"wal-000000000000000A.log", "wal-+000000000000001.log", "wal-00000000000000001.log", tempName(1),
	} {
		if _, ok := parseSegmentName(name); ok {
			t.Errorf("%q passes for a segment", name)
		}
	}
	if !isTemp(tempName(1)) || isTemp(segmentName(1)) || isTemp("snap-1.tmp") {
		t.Error("isTemp is wrong")
	}
}

func TestOutlineTerms(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	for range 200 {
		o := outline{base: Position{Index: 10, Term: 2}, last: 10}
		terms := []uint64{2} // terms[i] belongs to entry 10+i
		for range 20 {
			keep := 1 + rng.IntN(len(terms))
			terms = terms[:keep]
			term := terms[keep-1]
			var entries []raft.Entry
			for range 1 + rng.IntN(4) {
				term += uint64(rng.IntN(2))
				entries = append(entries, raft.Entry{Index: 10 + uint64(len(terms)), Term: term})
				terms = append(terms, term)
			}
			if err := o.check(nil, entries); err != nil {
				t.Fatal(err)
			}
			o.apply(nil, entries)
			for i, want := range terms {
				if got := o.termAt(10 + uint64(i)); got != want {
					t.Fatalf("entry %d has term %d, want %d (all: %v)", 10+i, got, want, terms)
				}
			}
			if o.last != 9+uint64(len(terms)) {
				t.Fatalf("last is %d with terms %v", o.last, terms)
			}
		}
	}
}

func BenchmarkEncode(b *testing.B) {
	w := &WAL{file: nullFile{}, limit: 1 << 62}
	entries := []raft.Entry{{Index: 1, Term: 1, Data: make([]byte, 128)}}
	b.ReportAllocs()
	for b.Loop() {
		if err := w.Save(nil, entries); err != nil {
			b.Fatal(err)
		}
	}
}

type nullFile struct{}

func (nullFile) Write(p []byte) (int, error) { return len(p), nil }
func (nullFile) Sync() error                 { return nil }
func (nullFile) Close() error                { return nil }

// FuzzReplay gives recovery records with a valid checksum and arbitrary
// contents. Random damage never gets this far, but a bug in Save might.
func FuzzReplay(f *testing.F) {
	hs := raft.HardState{Term: 2, Vote: 1}
	entries := []raft.Entry{{Index: 8, Term: 1, Data: []byte("x")}, {Index: 9, Term: 2, Type: raft.EntryNoop}}
	batch := appendBatch(nil, &hs, entries)
	checkpoint := appendHardState([]byte{7, 1}, hs) // base is entry 7 of term 1
	f.Add(checkpoint, batch, byte(typeCheckpoint), byte(typeBatch))
	f.Add(checkpoint, appendBatch(nil, nil, entries[:1]), byte(typeCheckpoint), byte(typeBatch))
	f.Add(batch, checkpoint, byte(typeBatch), byte(typeCheckpoint))
	f.Add([]byte{}, []byte{}, byte(typeCheckpoint), byte(typeBatch))

	f.Fuzz(func(t *testing.T, first, second []byte, firstType, secondType byte) {
		const seq = 4
		b := make([]byte, headerSize)
		for _, r := range []struct {
			recordType byte
			payload    []byte
		}{{firstType, first}, {secondType, second}} {
			start := len(b)
			b = append(beginRecord(b, r.recordType), r.payload...)
			b = sealRecord(b, start, seq, int64(start))
		}
		h := header{seq: seq, checkpoint: true, body: uint64(recordHead + len(first) + recordTail)}
		copy(b, appendHeader(nil, h))

		w, st := &WAL{}, State{}
		end, err := w.replay(&segment{header: h, name: "test", data: b}, &st)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error %v is not ErrCorrupt", err)
			}
			return
		}
		if end != len(b) || st.Torn != 0 {
			t.Fatalf("stopped at %d of %d bytes, torn %d", end, len(b), st.Torn)
		}
		if w.log.last != st.Base.Index+uint64(len(st.Entries)) || w.log.term != st.HardState.Term {
			t.Fatalf("the outline %+v does not match the state %+v", w.log, st)
		}
		for i, e := range st.Entries {
			if e.Index != st.Base.Index+1+uint64(i) || w.log.termAt(e.Index) != e.Term {
				t.Fatalf("entry %+v is out of place", e)
			}
		}
	})
}
