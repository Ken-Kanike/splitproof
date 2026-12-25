package wal_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func TestRoundTrip(t *testing.T) {
	d := newDisk(1)
	w, st := open(t, d, 0)
	wantState(t, st, wal.State{})

	save(t, w, &raft.HardState{Term: 1, Vote: 2})
	w, st = reopen(t, d, w, 0)
	wantState(t, st, wal.State{HardState: raft.HardState{Term: 1, Vote: 2}})

	noop := raft.Entry{Index: 1, Term: 1, Type: raft.EntryNoop}
	save(t, w, nil, noop, entry(2, 1, "two"))
	w, st = reopen(t, d, w, 0)
	wantState(t, st, wal.State{
		HardState: raft.HardState{Term: 1, Vote: 2},
		Entries:   []raft.Entry{noop, entry(2, 1, "two")},
	})

	big := strings.Repeat("x", 100_000)
	save(t, w, &raft.HardState{Term: 1 << 60, Vote: 1 << 50}, entry(3, 1<<60, big))
	save(t, w, nil)
	w, st = reopen(t, d, w, 0)
	wantState(t, st, wal.State{
		HardState: raft.HardState{Term: 1 << 60, Vote: 1 << 50},
		Entries:   []raft.Entry{noop, entry(2, 1, "two"), entry(3, 1<<60, big)},
	})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Save(nil, []raft.Entry{entry(4, 1<<60, "")}); err == nil {
		t.Error("Save worked on a closed log")
	}
}

func TestOverwriteSuffix(t *testing.T) {
	d := newDisk(1)
	w, _ := open(t, d, 0)
	save(t, w, &raft.HardState{Term: 1}, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"), entry(4, 1, "d"))
	save(t, w, &raft.HardState{Term: 2}, entry(3, 2, "C"))
	w, st := reopen(t, d, w, 0)
	want := wal.State{
		HardState: raft.HardState{Term: 2},
		Entries:   []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "C")},
	}
	wantState(t, st, want)

	// Entry 4 is gone, so the log has to continue at 4 and not at 5.
	if err := w.Save(nil, []raft.Entry{entry(5, 2, "e")}); err == nil {
		t.Error("Save accepted a gap")
	}
	save(t, w, nil, entry(1, 2, "all new"))
	_, st = reopen(t, d, w, 0)
	wantState(t, st, wal.State{HardState: want.HardState, Entries: []raft.Entry{entry(1, 2, "all new")}})
}

func TestSegmentsRoll(t *testing.T) {
	d := newDisk(1)
	const limit = 200
	w, _ := open(t, d, limit)
	want := wal.State{HardState: raft.HardState{Term: 3}}
	save(t, w, &want.HardState)
	for i := uint64(1); i <= 40; i++ {
		e := entry(i, 3, strings.Repeat("v", int(i)))
		save(t, w, nil, e)
		want.Entries = append(want.Entries, e)
		if i%7 == 0 {
			var st wal.State
			w, st = reopen(t, d, w, limit)
			wantState(t, st, want)
		}
	}
	names := list(t, d)
	if len(names) < 5 {
		t.Errorf("the log has %d segments: %v", len(names), names)
	}
	for _, name := range names {
		if n := len(read(t, d, name)); n > limit+100 {
			t.Errorf("%s has %d bytes", name, n)
		}
	}
	_, st := reopen(t, d, w, limit)
	wantState(t, st, want)
}

func TestReset(t *testing.T) {
	d := newDisk(1)
	const limit = 150
	w, _ := open(t, d, limit)
	var entries []raft.Entry
	hs := raft.HardState{Term: 2, Vote: 1}
	save(t, w, &hs)
	for i := uint64(1); i <= 30; i++ {
		e := entry(i, 1+i/20, fmt.Sprint("value ", i))
		entries = append(entries, e)
		save(t, w, nil, e)
	}

	// Compaction: the entries after the snapshot stay.
	if err := w.Reset(wal.Position{Index: 25, Term: 2}, hs, entries[25:]); err != nil {
		t.Fatal(err)
	}
	if names := list(t, d); len(names) != 1 {
		t.Errorf("Reset left %v", names)
	}
	w, st := reopen(t, d, w, limit)
	want := wal.State{HardState: hs, Base: wal.Position{Index: 25, Term: 2}, Entries: entries[25:]}
	wantState(t, st, want)

	if err := w.Save(nil, []raft.Entry{entry(25, 2, "")}); err == nil {
		t.Error("Save replaced an entry that is part of the snapshot")
	}
	next := entry(31, 2, "more")
	save(t, w, nil, next)
	want.Entries = append(slices.Clone(want.Entries), next)
	w, st = reopen(t, d, w, limit)
	wantState(t, st, want)

	// A snapshot from a leader: it is ahead of everything we have.
	hs = raft.HardState{Term: 9}
	if err := w.Reset(wal.Position{Index: 1000, Term: 8}, hs, nil); err != nil {
		t.Fatal(err)
	}
	w, st = reopen(t, d, w, limit)
	wantState(t, st, wal.State{HardState: hs, Base: wal.Position{Index: 1000, Term: 8}})
	if err := w.Save(nil, []raft.Entry{entry(1001, 7, "")}); err == nil {
		t.Error("Save accepted an entry that is older than the snapshot")
	}
	save(t, w, nil, entry(1001, 9, "after"))
	_, st = reopen(t, d, w, limit)
	wantState(t, st, wal.State{
		HardState: hs, Base: wal.Position{Index: 1000, Term: 8}, Entries: []raft.Entry{entry(1001, 9, "after")},
	})
}

// A long log does not fit into one record, so Reset has to split it.
func TestResetWithLongLog(t *testing.T) {
	d := newDisk(1)
	w, _ := open(t, d, 0)
	var entries []raft.Entry
	for i := uint64(1); i <= 50; i++ {
		entries = append(entries, entry(i, i, strings.Repeat("z", int(i)*5000)))
	}
	if err := w.Reset(wal.Position{}, raft.HardState{Term: 50}, entries); err != nil {
		t.Fatal(err)
	}
	_, st := reopen(t, d, w, 0)
	wantState(t, st, wal.State{HardState: raft.HardState{Term: 50}, Entries: entries})
}

// A call with impossible arguments must fail without touching the log, because
// Open would refuse to read what it wrote.
func TestRefusesImpossibleRecords(t *testing.T) {
	d := newDisk(1)
	w, _ := open(t, d, 0)
	hs := raft.HardState{Term: 5}
	save(t, w, &hs, entry(1, 2, "a"), entry(2, 4, "b"), entry(3, 4, "c"))
	before := read(t, d, segment(1))

	saves := map[string]struct {
		hs      *raft.HardState
		entries []raft.Entry
	}{
		"gap":                        {entries: []raft.Entry{entry(5, 5, "")}},
		"gap inside":                 {entries: []raft.Entry{entry(4, 5, ""), entry(6, 5, "")}},
		"index zero":                 {entries: []raft.Entry{entry(0, 5, "")}},
		"entry term goes back":       {entries: []raft.Entry{entry(4, 3, "")}},
		"replacement term goes back": {entries: []raft.Entry{entry(2, 1, "")}},
		"term goes back inside":      {entries: []raft.Entry{entry(4, 5, ""), entry(5, 4, "")}},
		"hard state term goes back":  {hs: &raft.HardState{Term: 4}},
		"unknown entry type":         {entries: []raft.Entry{{Index: 4, Term: 5, Type: 9}}},
	}
	for name, s := range saves {
		if err := w.Save(s.hs, s.entries); err == nil {
			t.Errorf("Save accepted: %s", name)
		}
	}
	if err := w.Reset(wal.Position{Index: 9, Term: 4}, raft.HardState{Term: 4}, nil); err == nil {
		t.Error("Reset accepted a term that goes back")
	}
	if err := w.Reset(wal.Position{Index: 9, Term: 4}, hs, []raft.Entry{entry(11, 5, "")}); err == nil {
		t.Error("Reset accepted a gap")
	}

	if !bytes.Equal(before, read(t, d, segment(1))) || len(list(t, d)) != 1 {
		t.Error("a refused call changed the log")
	}
	save(t, w, nil, entry(2, 3, "still usable"))
	_, st := reopen(t, d, w, 0)
	wantState(t, st, wal.State{HardState: hs, Entries: []raft.Entry{entry(1, 2, "a"), entry(2, 3, "still usable")}})
}

func TestIgnoresForeignFiles(t *testing.T) {
	d := newDisk(1)
	foreign := []string{"LOCK", "snap-0000000000000001-0000000000000001.snap", "snap-1.tmp", "wal-1.log", "wal-000000000000000A.log", "wal-0000000000000001.log.old"}
	for _, name := range foreign {
		put(t, d, name, []byte("not a log"))
	}
	put(t, d, "wal-0000000000000007.tmp", []byte("left behind by a crash"))
	w, _ := open(t, d, 0)
	save(t, w, nil, entry(1, 1, "a"))
	if err := w.Reset(wal.Position{Index: 1, Term: 1}, raft.HardState{Term: 1}, nil); err != nil {
		t.Fatal(err)
	}
	reopen(t, d, w, 0)
	want := append(slices.Clone(foreign), segment(2))
	slices.Sort(want)
	if got := list(t, d); !slices.Equal(got, want) {
		t.Errorf("files are %v, want %v", got, want)
	}
}

// threeSegments writes a log with a checkpoint in the first of three segments.
func threeSegments(t *testing.T) *simdisk.Disk {
	t.Helper()
	d := newDisk(1)
	w, _ := open(t, d, 60)
	save(t, w, &raft.HardState{Term: 1}, entry(1, 1, "first segment"))
	save(t, w, nil, entry(2, 1, "second segment"))
	save(t, w, nil, entry(3, 1, "third segment"))
	if names := list(t, d); len(names) != 3 {
		t.Fatalf("files are %v", names)
	}
	return d
}

func wantCorrupt(t *testing.T, fs wal.FS, inMessage string) {
	t.Helper()
	_, st, err := wal.Open(fs, wal.Options{})
	if !errors.Is(err, wal.ErrCorrupt) {
		t.Fatalf("Open returned %v and state %v, want ErrCorrupt", err, brief(st.Entries))
	}
	if !strings.Contains(err.Error(), inMessage) {
		t.Fatalf("error %q does not mention %q", err, inMessage)
	}
}

func TestMissingSegmentIsCorrupt(t *testing.T) {
	for seq := 1; seq <= 2; seq++ {
		d := threeSegments(t)
		if err := d.Remove(segment(seq)); err != nil {
			t.Fatal(err)
		}
		// Either segment 2 has nothing before it, or it is missing itself.
		wantCorrupt(t, d, segment(2))
	}
	// Without its last segment the log looks like one that is a little
	// shorter. Only another node could know better.
}

func TestDamagedEarlierSegmentIsCorrupt(t *testing.T) {
	original := threeSegments(t)
	for seq := 1; seq <= 2; seq++ {
		name := segment(seq)
		data := read(t, original, name)
		for i := range data {
			d := copyOf(t, original)
			bad := bytes.Clone(data)
			bad[i] ^= 0x10
			put(t, d, name, bad)
			wantCorrupt(t, d, name)
		}
		// Cut at a record boundary, only the entry numbers give it away.
		for n := range data {
			d := copyOf(t, original)
			put(t, d, name, data[:n])
			wantCorrupt(t, d, "wal-")
		}
	}
}

func TestSegmentUnderWrongNameIsCorrupt(t *testing.T) {
	d := threeSegments(t)
	put(t, d, segment(3), read(t, d, segment(2)))
	wantCorrupt(t, d, segment(3))
}

// A checkpoint was completely on disk before it got its name. Damage in it is
// therefore corruption even when nothing follows it.
func TestDamagedCheckpointIsCorrupt(t *testing.T) {
	d := newDisk(1)
	w, _ := open(t, d, 0)
	hs := raft.HardState{Term: 1}
	if err := w.Reset(wal.Position{Index: 7, Term: 1}, hs, []raft.Entry{entry(8, 1, "kept"), entry(9, 1, "kept too")}); err != nil {
		t.Fatal(err)
	}
	data := read(t, d, segment(2))
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 1
		put(t, d, segment(2), bad)
		wantCorrupt(t, d, segment(2))
		put(t, d, segment(2), data[:i])
		wantCorrupt(t, d, segment(2))
	}
}

// If a crash interrupts Reset after the rename, the old segments are still
// there. They must be ignored even if they are unreadable.
func TestIgnoresSegmentsBeforeCheckpoint(t *testing.T) {
	d := newDisk(1)
	w, _ := open(t, d, 0)
	if err := w.Reset(wal.Position{Index: 7, Term: 1}, raft.HardState{Term: 1}, nil); err != nil {
		t.Fatal(err)
	}
	put(t, d, segment(1), []byte("rubbish"))
	_, st := reopen(t, d, w, 0)
	wantState(t, st, wal.State{HardState: raft.HardState{Term: 1}, Base: wal.Position{Index: 7, Term: 1}})
	if names := list(t, d); !slices.Equal(names, []string{segment(2)}) {
		t.Errorf("files are %v", names)
	}
}

var errDisk = errors.New("input/output error")

// flakyFS passes everything on to another filesystem, except that one
// operation fails. The machine keeps running.
type flakyFS struct {
	wal.FS
	ops    int // operations that change something, so far
	failAt int // the number of the one that fails
}

func (f *flakyFS) op() error {
	f.ops++
	if f.ops == f.failAt {
		return errDisk
	}
	return nil
}

func (f *flakyFS) Create(name string) (wal.File, error) {
	if err := f.op(); err != nil {
		return nil, err
	}
	file, err := f.FS.Create(name)
	return &flakyFile{file, f}, err
}

func (f *flakyFS) OpenAppend(name string, size int64) (wal.File, error) {
	if err := f.op(); err != nil {
		return nil, err
	}
	file, err := f.FS.OpenAppend(name, size)
	return &flakyFile{file, f}, err
}

func (f *flakyFS) Rename(oldName, newName string) error {
	return errors.Join(f.op(), f.FS.Rename(oldName, newName))
}
func (f *flakyFS) Remove(name string) error { return errors.Join(f.op(), f.FS.Remove(name)) }
func (f *flakyFS) SyncDir() error           { return errors.Join(f.op(), f.FS.SyncDir()) }

type flakyFile struct {
	wal.File
	fs *flakyFS
}

func (f *flakyFile) Write(p []byte) (int, error) {
	if err := f.fs.op(); err != nil {
		n, _ := f.File.Write(p[:len(p)/2])
		return n, err
	}
	return f.File.Write(p)
}

func (f *flakyFile) Sync() error {
	if err := f.fs.op(); err != nil {
		return err
	}
	return f.File.Sync()
}

// After any failed operation the log must refuse all further work with the same
// error, and must not touch the disk again.
func TestDiskErrorsPoison(t *testing.T) {
	seen := map[string]bool{}
	for failAt := 1; ; failAt++ {
		fs := &flakyFS{FS: newDisk(1), failAt: failAt}
		w, _, err := wal.Open(fs, wal.Options{SegmentBytes: 60})
		if err != nil {
			if !errors.Is(err, errDisk) {
				t.Fatal(err)
			}
			seen["Open"] = true
			continue
		}
		var failed error
		try := func(what string, err error) {
			switch {
			case failed != nil && err != failed:
				t.Fatalf("operation %d failed, but %s then returned %v", failAt, what, err)
			case failed == nil && err != nil:
				if !errors.Is(err, errDisk) {
					t.Fatal(err)
				}
				failed = err
				seen[what] = true
			}
		}
		hs := raft.HardState{Term: 1}
		try("Save", w.Save(&hs, []raft.Entry{entry(1, 1, "a longer value")}))
		try("Save", w.Save(nil, []raft.Entry{entry(2, 1, "in a new segment")}))
		try("Reset", w.Reset(wal.Position{Index: 1, Term: 1}, hs, []raft.Entry{entry(2, 1, "in a new segment")}))
		try("Save", w.Save(nil, []raft.Entry{entry(3, 1, "x")}))
		try("Save with nothing to do", w.Save(nil, nil))
		if failed == nil {
			if !seen["Open"] || !seen["Save"] || !seen["Reset"] {
				t.Errorf("only saw failures in %v", seen)
			}
			return
		}
		if fs.ops != failAt {
			t.Fatalf("operation %d failed and %d more followed", failAt, fs.ops-failAt)
		}
		try("Close", w.Close())
	}
}

// tracingFS writes down the operations that matter for safety.
type tracingFS struct {
	wal.FS
	trace []string
}

func (f *tracingFS) add(op string) { f.trace = append(f.trace, op) }

func (f *tracingFS) Create(name string) (wal.File, error) {
	f.add("create " + name)
	file, err := f.FS.Create(name)
	return &tracingFile{file, f, name}, err
}

func (f *tracingFS) OpenAppend(name string, size int64) (wal.File, error) {
	file, err := f.FS.OpenAppend(name, size)
	return &tracingFile{file, f, name}, err
}

func (f *tracingFS) Rename(oldName, newName string) error {
	f.add("rename " + oldName + " to " + newName)
	return f.FS.Rename(oldName, newName)
}
func (f *tracingFS) Remove(name string) error { f.add("remove " + name); return f.FS.Remove(name) }
func (f *tracingFS) SyncDir() error           { f.add("sync directory"); return f.FS.SyncDir() }

type tracingFile struct {
	wal.File
	fs   *tracingFS
	name string
}

func (f *tracingFile) Write(p []byte) (int, error) {
	f.fs.add("write " + f.name)
	return f.File.Write(p)
}
func (f *tracingFile) Sync() error { f.fs.add("sync " + f.name); return f.File.Sync() }

// The order of operations is what the whole design rests on, so it is spelled
// out here. The crash test proves that most of it is needed. A few steps only
// matter on disks that behave worse than the simulated one.
func TestOrderOfOperations(t *testing.T) {
	fs := &tracingFS{FS: newDisk(1)}
	expect := func(what string, want ...string) {
		t.Helper()
		if !slices.Equal(fs.trace, want) {
			t.Errorf("%s did:\n  %s\nwant:\n  %s", what, strings.Join(fs.trace, "\n  "), strings.Join(want, "\n  "))
		}
		fs.trace = nil
	}

	w, _ := open(t, fs, 60)
	expect("Open of a new log",
		"create "+segment(1), "write "+segment(1), "sync "+segment(1), "sync directory")

	hs := raft.HardState{Term: 1}
	save(t, w, &hs, entry(1, 1, "a longer value"))
	expect("Save", "write "+segment(1), "sync "+segment(1))

	save(t, w, nil, entry(2, 1, "in a new segment"))
	expect("Save into a new segment",
		"sync "+segment(1),
		"create "+segment(2), "write "+segment(2), "sync "+segment(2), "sync directory",
		"write "+segment(2), "sync "+segment(2))

	if err := w.Reset(wal.Position{Index: 2, Term: 1}, hs, nil); err != nil {
		t.Fatal(err)
	}
	temp := strings.Replace(segment(3), ".log", ".tmp", 1)
	expect("Reset",
		"create "+temp, "write "+temp, "sync "+temp,
		"rename "+temp+" to "+segment(3), "sync directory",
		"remove "+segment(1), "remove "+segment(2))
}

func ExampleOpen() {
	var disk wal.FS = newDisk(1)
	w, _, _ := wal.Open(disk, wal.Options{})
	_ = w.Save(&raft.HardState{Term: 1, Vote: 3}, []raft.Entry{{Index: 1, Term: 1, Data: []byte("hello")}})
	_ = w.Close()

	_, state, _ := wal.Open(disk, wal.Options{})
	fmt.Printf("%+v %s\n", state.HardState, state.Entries[0].Data)
	// Output: {Term:1 Vote:3} hello
}
