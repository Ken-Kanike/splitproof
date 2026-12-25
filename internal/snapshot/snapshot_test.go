package snapshot_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/snapshot"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func newDisk(seed uint64) *simdisk.Disk {
	return simdisk.New(rand.New(rand.NewPCG(seed, 0)).IntN)
}

func open(t *testing.T, fs wal.FS) *snapshot.Store {
	t.Helper()
	s, err := snapshot.Open(fs)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func save(t *testing.T, s *snapshot.Store, snap raft.Snapshot) {
	t.Helper()
	if err := s.Save(snap); err != nil {
		t.Fatal(err)
	}
}

func same(a, b raft.Snapshot) bool {
	return a.Index == b.Index && a.Term == b.Term && bytes.Equal(a.Data, b.Data)
}

func wantSnapshot(t *testing.T, s *snapshot.Store, want raft.Snapshot) {
	t.Helper()
	if got, ok, err := s.Load(); err != nil || !ok || !same(got, want) {
		t.Fatalf("Load returned %v, %v and entry %d, term %d, %d bytes; want entry %d, term %d, %d bytes",
			ok, err, got.Index, got.Term, len(got.Data), want.Index, want.Term, len(want.Data))
	}
}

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

func TestRoundTrip(t *testing.T) {
	d := newDisk(1)
	s := open(t, d)
	if snap, ok, err := s.Load(); ok || err != nil {
		t.Fatalf("Load of an empty store returned %+v, %v, %v", snap, ok, err)
	}
	for _, snap := range []raft.Snapshot{
		{Index: 9, Term: 3}, // no data
		{Index: 10, Term: 3, Data: []byte("ten")},
		{Index: 0x1000, Term: 3, Data: bytes.Repeat([]byte("big "), 100_000)},
		{Index: 0x1000, Term: 3, Data: []byte("the same entry again")},
	} {
		save(t, s, snap)
		wantSnapshot(t, s, snap)
		if names, _ := d.List(); len(names) != 1 {
			t.Errorf("files are %v", names)
		}
		d.Crash()
		d.Restart()
		s = open(t, d)
		wantSnapshot(t, s, snap)
	}
	if err := s.Save(raft.Snapshot{Index: 0xfff, Term: 3}); err == nil {
		t.Error("Save accepted a snapshot that is older than the newest")
	}
	save(t, s, raft.Snapshot{Index: 0x1001, Term: 4})
}

func TestIgnoresForeignFiles(t *testing.T) {
	d := newDisk(1)
	foreign := []string{"LOCK", "snap-1-1.snap", "snap-00000000000000FF-0000000000000001.snap", "wal-0000000000000001.log", "wal-0000000000000002.tmp"}
	for _, name := range foreign {
		put(t, d, name, []byte("not a snapshot"))
	}
	put(t, d, "snap-0000000000000001-0000000000000001.tmp", []byte("left behind by a crash"))
	s := open(t, d)
	if _, ok, err := s.Load(); ok || err != nil {
		t.Fatalf("Load returned %v, %v", ok, err)
	}
	save(t, s, raft.Snapshot{Index: 5, Term: 1})
	save(t, s, raft.Snapshot{Index: 6, Term: 1})
	want := append(slices.Clone(foreign), "snap-0000000000000006-0000000000000001.snap")
	slices.Sort(want)
	if got, _ := d.List(); !slices.Equal(got, want) {
		t.Errorf("files are %v, want %v", got, want)
	}
}

func TestDamageIsAnError(t *testing.T) {
	d := newDisk(1)
	save(t, open(t, d), raft.Snapshot{Index: 7, Term: 2, Data: []byte("some state")})
	const newest = "snap-0000000000000007-0000000000000002.snap"
	// An older snapshot that is fine. It must not be used instead.
	older := newDisk(1)
	save(t, open(t, older), raft.Snapshot{Index: 6, Term: 2, Data: []byte("older state")})
	const olderName = "snap-0000000000000006-0000000000000002.snap"
	olderData, err := older.ReadFile(olderName)
	if err != nil {
		t.Fatal(err)
	}
	put(t, d, olderName, olderData)

	good, err := d.ReadFile(newest)
	if err != nil {
		t.Fatal(err)
	}
	damaged := [][]byte{append(bytes.Clone(good), 0), olderData}
	for i := range good {
		flipped := bytes.Clone(good)
		flipped[i] ^= 0x04
		damaged = append(damaged, flipped, good[:i])
	}
	for i, b := range damaged {
		put(t, d, newest, b)
		_, ok, err := open(t, d).Load()
		if ok || !errors.Is(err, snapshot.ErrCorrupt) || !strings.Contains(err.Error(), newest) {
			t.Fatalf("case %d: Load returned %v, %v", i, ok, err)
		}
	}
}

// failingFS fails one SyncDir. The machine keeps running.
type failingFS struct {
	wal.FS
	fail bool
}

var errDisk = errors.New("input/output error")

func (f *failingFS) SyncDir() error {
	if f.fail {
		f.fail = false
		return errDisk
	}
	return f.FS.SyncDir()
}

func TestDiskErrorsPoison(t *testing.T) {
	fs := &failingFS{FS: newDisk(1)}
	s := open(t, fs)
	save(t, s, raft.Snapshot{Index: 1, Term: 1})
	fs.fail = true
	first := s.Save(raft.Snapshot{Index: 2, Term: 1})
	if !errors.Is(first, errDisk) {
		t.Fatalf("Save returned %v", first)
	}
	if err := s.Save(raft.Snapshot{Index: 3, Term: 1}); err != first {
		t.Errorf("the next Save returned %v", err)
	}
	if _, _, err := s.Load(); err != first {
		t.Errorf("Load returned %v", err)
	}
	if names, _ := fs.List(); len(names) != 2 {
		t.Errorf("the old snapshot was removed although the new one is not safe: %v", names)
	}
}

func stateAt(index uint64) []byte {
	return bytes.Repeat(fmt.Append(nil, "state ", index, ";"), int(index%7)*20)
}

// compactionRun works like a real node: it saves entries, now and then saves a
// snapshot, and then cuts the log. The machine crashes during operation crashAt
// and a few more times. Snapshot and log together must always reach the last
// confirmed entry without a gap.
func compactionRun(seed uint64, crashAt int, ignoreSync bool) (crashes int, err error) {
	changes := rand.New(rand.NewPCG(seed, 0))
	faults := rand.New(rand.NewPCG(seed, uint64(crashAt)))
	d := simdisk.New(faults.IntN)
	d.IgnoreSync(ignoreSync)
	d.CrashAfter(crashAt)

	const term = 1
	hs := raft.HardState{Term: term}
	var (
		snapshots *snapshot.Store
		log       *wal.WAL
		entries   []raft.Entry // the ones in the log

		newest raft.Snapshot // must be there
		last   uint64        // the last entry that must be there
		// A crash can also leave the effect of the call that it interrupted.
		maybeNewest, maybeLast uint64
	)
	start := func() error {
		var err error
		if snapshots, err = snapshot.Open(d); err != nil {
			return err
		}
		snap, _, err := snapshots.Load()
		if err != nil {
			return err
		}
		if !same(snap, newest) && !same(snap, raft.Snapshot{Index: maybeNewest, Term: term, Data: stateAt(maybeNewest)}) {
			return fmt.Errorf("found snapshot %d, want %d", snap.Index, newest.Index)
		}
		// What was found once has to stay, whatever happens next.
		newest, maybeNewest = snap, 0

		var st wal.State
		if log, st, err = wal.Open(d, wal.Options{SegmentBytes: 200}); err != nil {
			return err
		}
		if st.Base.Index > snap.Index {
			return fmt.Errorf("the log starts after entry %d, the snapshot ends at %d", st.Base.Index, snap.Index)
		}
		end := st.Base.Index + uint64(len(st.Entries))
		if end != last && end != maybeLast {
			return fmt.Errorf("the log ends at %d, want %d", end, last)
		}
		last, maybeLast = end, end
		entries = st.Entries
		return nil
	}
	step := func() error {
		if changes.IntN(4) > 0 || last == newest.Index {
			e := raft.Entry{Index: last + 1, Term: term, Data: make([]byte, changes.IntN(60))}
			maybeLast = e.Index
			if err := log.Save(&hs, []raft.Entry{e}); err != nil {
				return err
			}
			last = e.Index
			entries = append(entries, e)
			return nil
		}
		index := newest.Index + 1 + uint64(changes.IntN(int(last-newest.Index)))
		snap := raft.Snapshot{Index: index, Term: term, Data: stateAt(index)}
		maybeNewest = index
		if err := snapshots.Save(snap); err != nil {
			return err
		}
		newest = snap
		entries = entries[uint64(len(entries))-(last-index):]
		return log.Reset(wal.Position{Index: index, Term: term}, hs, entries)
	}

	running := false
	for steps := 0; steps < 15 || !running; {
		if running {
			err = step()
			steps++
		} else {
			err = start()
		}
		running = err == nil
		if !d.Crashed() {
			if err != nil {
				return crashes, err
			}
			continue
		}
		running = false
		crashes++
		d.Restart()
		if faults.IntN(2) == 0 {
			d.CrashAfter(1 + faults.IntN(12))
		}
	}
	d.Crash()
	d.Restart()
	return crashes, start()
}

func TestCrashAtEveryOperation(t *testing.T) {
	seeds := uint64(60)
	if testing.Short() {
		seeds = 15
	}
	runs := 0
	for seed := range seeds {
		for crashAt := 1; ; crashAt++ {
			crashes, err := compactionRun(seed, crashAt, false)
			if err != nil {
				t.Fatalf("seed %d, crash at operation %d: %v", seed, crashAt, err)
			}
			runs++
			if crashes == 0 {
				break
			}
		}
	}
	t.Logf("%d histories", runs)
}

func TestCrashTestNoticesMissingSync(t *testing.T) {
	caught := 0
	const runs = 200
	for seed := range uint64(runs) {
		if _, err := compactionRun(seed, 20, true); err != nil {
			caught++
		}
	}
	if caught < runs/2 {
		t.Errorf("only %d of %d runs without syncs broke a promise", caught, runs)
	}
}
