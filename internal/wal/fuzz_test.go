package wal_test

import (
	"errors"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// FuzzOpen puts arbitrary bytes where a segment should be, alone or after an
// intact one. Open has to give either an error or a log that works.
func FuzzOpen(f *testing.F) {
	d := newDisk(1)
	w, _, err := wal.Open(d, wal.Options{SegmentBytes: 60})
	if err != nil {
		f.Fatal(err)
	}
	hs := raft.HardState{Term: 3, Vote: 1}
	seed := func(name string) {
		b, err := d.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b, false)
		f.Add(b, true)
		f.Add(b[:len(b)-1], true)
		f.Add(append(b, 0xff, 0xff, 0xff, 0x0f, 1, 0, 0, 0, 0, 0), true)
	}
	seed(segment(1))
	err = errors.Join(
		w.Save(&hs, []raft.Entry{entry(1, 1, "one"), entry(2, 3, "two")}),
		w.Save(nil, []raft.Entry{entry(2, 3, "replaced")}),
	)
	seed(segment(1))
	seed(segment(2))
	err = errors.Join(err, w.Reset(wal.Position{Index: 1, Term: 1}, hs, []raft.Entry{entry(2, 3, "replaced")}))
	if err != nil {
		f.Fatal(err)
	}
	seed(segment(3))

	f.Fuzz(func(t *testing.T, data []byte, second bool) {
		d := newDisk(1)
		name := segment(1)
		if second {
			w, _ := open(t, d, 0)
			save(t, w, nil, entry(1, 1, "intact"))
			name = segment(2)
		}
		put(t, d, name, data)
		w, st, err := wal.Open(d, wal.Options{})
		if err != nil {
			return
		}
		for i, e := range st.Entries {
			if e.Index != st.Base.Index+1+uint64(i) {
				t.Fatalf("entry %d comes at position %d after %d", e.Index, i, st.Base.Index)
			}
		}
		next := entry(st.Base.Index+uint64(len(st.Entries))+1, 1<<63, "next")
		if next.Index == 0 {
			return // the log ends at the highest possible index
		}
		if err := w.Save(nil, []raft.Entry{next}); err != nil {
			t.Fatal(err)
		}
		st.Entries = append(st.Entries, next)
		_, again := reopen(t, d, w, 0)
		wantState(t, again, st)
	})
}
