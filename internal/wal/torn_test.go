package wal_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// oneSegment writes a log of three records into one segment. It returns the
// offset at which each record starts, the end of the file, and the state after
// each record.
func oneSegment(t *testing.T) (d *simdisk.Disk, starts []int, states []wal.State) {
	t.Helper()
	d = newDisk(1)
	w, st := open(t, d, 0)
	starts, states = []int{len(read(t, d, segment(1)))}, []wal.State{st}
	for i := uint64(1); i <= 3; i++ {
		hs := raft.HardState{Term: i, Vote: 1}
		e := entry(i, i, fmt.Sprintf("this is value number %d", i))
		save(t, w, &hs, e)
		st = wal.State{HardState: hs, Entries: append(slices.Clone(st.Entries), e)}
		starts, states = append(starts, len(read(t, d, segment(1)))), append(states, st)
	}
	return d, starts, states
}

func TestTornTailAtEveryLength(t *testing.T) {
	original, starts, states := oneSegment(t)
	data := read(t, original, segment(1))
	for n := starts[0]; n <= len(data); n++ {
		// The number of records that are still complete.
		whole := 0
		for whole+1 < len(starts) && starts[whole+1] <= n {
			whole++
		}
		tail := n - starts[whole]
		fillers := map[string][]byte{
			"short":  data[:n],
			"zeros":  append(bytes.Clone(data[:n]), make([]byte, 40)...),
			"sector": append(bytes.Clone(data[:n]), bytes.Repeat([]byte{1, 0, 0, 0}, 200)...),
		}
		for name, torn := range fillers {
			d := copyOf(t, original)
			put(t, d, segment(1), torn)
			w, st := open(t, d, 0)
			wantState(t, st, states[whole])
			if want := tail + len(torn) - n; st.Torn != want {
				t.Fatalf("%s at %d: Torn is %d, want %d", name, n, st.Torn, want)
			}

			// The log must go on right where it was cut, and the cut must
			// survive a crash.
			next := entry(uint64(whole)+1, 9, "after the crash")
			save(t, w, nil, next)
			_, st = reopen(t, d, w, 0)
			want := states[whole]
			want.Entries = append(slices.Clone(want.Entries), next)
			wantState(t, st, want)
			if st.Torn != 0 {
				t.Fatalf("%s at %d: still torn after a clean Save", name, n)
			}
		}
	}
}

// The record after the damaged one proves that the damaged one was confirmed.
func TestDamagedEarlierRecordIsCorrupt(t *testing.T) {
	d, starts, _ := oneSegment(t)
	data := read(t, d, segment(1))
	for i := range starts[2] {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			bad := bytes.Clone(data)
			bad[i] ^= flip
			put(t, d, segment(1), bad)
			wantCorrupt(t, d, segment(1))
		}
	}
	// A hole of zeros in the middle.
	bad := bytes.Clone(data)
	clear(bad[starts[0]:starts[1]])
	put(t, d, segment(1), bad)
	wantCorrupt(t, d, segment(1))

	// The same damage in the last record cannot be told from a torn write.
	bad = bytes.Clone(data)
	bad[starts[2]+8] ^= 1
	put(t, d, segment(1), bad)
	if _, st := open(t, d, 0); len(st.Entries) != 2 {
		t.Errorf("%d entries are left", len(st.Entries))
	}
}

// A user can store anything, also bytes that were copied from a log file. If
// the record that holds them is torn, the copy inside must not count as the
// intact record that turns a torn write into damage.
func TestRecordInsideValue(t *testing.T) {
	original, starts, states := oneSegment(t)
	data := read(t, original, segment(1))
	w, _ := open(t, original, 0)
	save(t, w, nil, entry(4, 4, string(data)))
	long := read(t, original, segment(1))

	last := starts[len(starts)-1]
	for n := last + 1; n < len(long); n++ {
		d := copyOf(t, original)
		put(t, d, segment(1), long[:n])
		_, st := open(t, d, 0)
		wantState(t, st, states[3])
	}
	// The front of the record is lost, the rest of it is there.
	bad := bytes.Clone(long)
	clear(bad[last : last+5])
	put(t, original, segment(1), bad)
	_, st := open(t, original, 0)
	wantState(t, st, states[3])
}

func TestTornSegmentCreation(t *testing.T) {
	original := threeSegments(t)
	w, st := open(t, original, 60)
	save(t, w, nil, entry(4, 1, "fourth segment"))
	whole := read(t, original, segment(4))
	const headerSize = 36

	garbage := bytes.Repeat([]byte{0xa5}, 700)
	for n := range headerSize {
		for _, torn := range [][]byte{whole[:n], append(bytes.Clone(whole[:n]), make([]byte, 100)...), append(bytes.Clone(whole[:n]), garbage...)} {
			d := copyOf(t, original)
			put(t, d, segment(4), torn)
			w, got := open(t, d, 60)
			wantState(t, got, st)
			if got.Torn != len(torn) {
				t.Fatalf("Torn is %d, want %d", got.Torn, len(torn))
			}
			if names := list(t, d); len(names) != 3 {
				t.Fatalf("files are %v", names)
			}
			save(t, w, nil, entry(4, 1, "again"))
			_, got = reopen(t, d, w, 60)
			want := st
			want.Entries = append(slices.Clone(st.Entries), entry(4, 1, "again"))
			wantState(t, got, want)
		}

		// With a record in it, the segment did exist.
		d := copyOf(t, original)
		bad := bytes.Clone(whole)
		bad[n] ^= 1
		put(t, d, segment(4), bad)
		wantCorrupt(t, d, segment(4))
	}
}

func TestTornFirstSegment(t *testing.T) {
	d := newDisk(1)
	open(t, d, 0)
	whole := read(t, d, segment(1))
	for n := range whole {
		d := newDisk(1)
		put(t, d, segment(1), whole[:n])
		w, st := open(t, d, 0)
		wantState(t, st, wal.State{})
		save(t, w, nil, entry(1, 1, "works"))
		_, st = reopen(t, d, w, 0)
		wantState(t, st, wal.State{Entries: []raft.Entry{entry(1, 1, "works")}})
	}

	// Any later segment on its own replaced a log that had something in it, so
	// it is never a fresh start.
	d = newDisk(1)
	put(t, d, segment(5), whole[:10])
	wantCorrupt(t, d, segment(5))
}

// The process dies after it wrote a record and before it synced it. The next
// process can read the record and will act on it, so Open must make it safe.
func TestOpenSyncsWhatItFound(t *testing.T) {
	// Operations of the first Save: write, then sync.
	disk := newDisk(1)
	opening := &flakyFS{FS: disk}
	open(t, opening, 0)

	for seed := range uint64(50) {
		disk = newDisk(seed)
		w, _ := open(t, &flakyFS{FS: disk, failAt: opening.ops + 2}, 0)
		if err := w.Save(nil, []raft.Entry{entry(1, 1, "written but not synced")}); !errors.Is(err, errDisk) {
			t.Fatal(err)
		}
		w, st := open(t, disk, 0)
		if len(st.Entries) != 1 {
			t.Fatal("the test did not leave an unsynced record behind")
		}
		_, st = reopen(t, disk, w, 0)
		if len(st.Entries) != 1 {
			t.Fatal("Open returned an entry that a crash could still erase")
		}
	}
}
