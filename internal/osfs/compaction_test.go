package osfs_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/snapshot"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// The log and the snapshots run on the simulated disk in their own tests. This
// is one round on a real one, with files of both in one directory.
func TestLogAndSnapshots(t *testing.T) {
	dir := t.TempDir()
	hs := raft.HardState{Term: 2, Vote: 1}
	var entries []raft.Entry
	for i := uint64(1); i <= 50; i++ {
		entries = append(entries, raft.Entry{Index: i, Term: 2, Data: fmt.Append(nil, "value ", i)})
	}
	opts := wal.Options{SegmentBytes: 300}

	fs := newFS(t, dir)
	log, _, err := wal.Open(fs, opts)
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := snapshot.Open(fs)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Save(&hs, entries[:1]); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 50; i++ {
		if err := log.Save(nil, entries[i:i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if names, _ := fs.List(); len(names) < 3 {
		t.Errorf("only %v after 50 entries", names)
	}
	snap := raft.Snapshot{Index: 40, Term: 2, Data: []byte("state after 40 entries")}
	if err := snapshots.Save(snap); err != nil {
		t.Fatal(err)
	}
	if err := log.Reset(wal.Position{Index: 40, Term: 2}, hs, entries[40:]); err != nil {
		t.Fatal(err)
	}
	if names, _ := fs.List(); len(names) != 2 {
		t.Errorf("files after compaction: %v", names)
	}
	if err := errors.Join(log.Close(), fs.Close()); err != nil {
		t.Fatal(err)
	}

	fs = newFS(t, dir)
	log, st, err := wal.Open(fs, opts)
	if err != nil {
		t.Fatal(err)
	}
	if st.HardState != hs || st.Base != (wal.Position{Index: 40, Term: 2}) || len(st.Entries) != 10 || string(st.Entries[9].Data) != "value 50" {
		t.Errorf("recovered %+v", st)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if snapshots, err = snapshot.Open(fs); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := snapshots.Load(); err != nil || !ok || got.Index != 40 || string(got.Data) != string(snap.Data) {
		t.Errorf("loaded %+v, %v, %v", got, ok, err)
	}
}
