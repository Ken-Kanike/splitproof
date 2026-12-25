package wal_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func newDisk(seed uint64) *simdisk.Disk {
	return simdisk.New(rand.New(rand.NewPCG(seed, 0)).IntN)
}

func open(t *testing.T, fs wal.FS, segmentBytes int64) (*wal.WAL, wal.State) {
	t.Helper()
	w, st, err := wal.Open(fs, wal.Options{SegmentBytes: segmentBytes})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return w, st
}

// reopen closes the log, cuts the power, and opens the log again.
func reopen(t *testing.T, d *simdisk.Disk, w *wal.WAL, segmentBytes int64) (*wal.WAL, wal.State) {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d.Crash()
	d.Restart()
	return open(t, d, segmentBytes)
}

func save(t *testing.T, w *wal.WAL, hs *raft.HardState, entries ...raft.Entry) {
	t.Helper()
	if err := w.Save(hs, entries); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

func wantState(t *testing.T, got, want wal.State) {
	t.Helper()
	if err := sameState(got, want); err != nil {
		t.Fatal(err)
	}
}

// sameState compares two states. Torn is left out, because it says how the
// state was found and not what it is.
func sameState(got, want wal.State) error {
	if got.HardState != want.HardState {
		return fmt.Errorf("hard state is %+v, want %+v", got.HardState, want.HardState)
	}
	if got.Base != want.Base {
		return fmt.Errorf("base is %+v, want %+v", got.Base, want.Base)
	}
	same := slices.EqualFunc(got.Entries, want.Entries, func(a, b raft.Entry) bool {
		return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && bytes.Equal(a.Data, b.Data)
	})
	if !same {
		return fmt.Errorf("entries are %v, want %v", brief(got.Entries), brief(want.Entries))
	}
	return nil
}

func brief(entries []raft.Entry) string {
	var b bytes.Buffer
	for _, e := range entries {
		fmt.Fprintf(&b, "[%d@%d %d bytes]", e.Index, e.Term, len(e.Data))
	}
	return b.String()
}

func list(t *testing.T, fs wal.FS) []string {
	t.Helper()
	names, err := fs.List()
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func read(t *testing.T, fs wal.FS, name string) []byte {
	t.Helper()
	b, err := fs.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// put replaces a file and makes the change permanent.
func put(t *testing.T, fs wal.FS, name string, data []byte) {
	t.Helper()
	f, err := fs.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.Write(data)
	if err := errors.Join(writeErr, f.Sync(), f.Close(), fs.SyncDir()); err != nil {
		t.Fatal(err)
	}
}

// copyOf returns a new disk with the same files.
func copyOf(t *testing.T, d *simdisk.Disk) *simdisk.Disk {
	t.Helper()
	c := newDisk(1)
	for _, name := range list(t, d) {
		put(t, c, name, read(t, d, name))
	}
	return c
}

func segment(seq int) string { return fmt.Sprintf("wal-%016x.log", seq) }
