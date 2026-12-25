package replica

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func config(id raft.NodeID, peers int, disk wal.FS) Config {
	c := Config{
		Raft: raft.Config{
			ID: id, ElectionTicks: 10, HeartbeatTicks: 2,
			MaxEntriesPerMessage: 64, MaxBytesPerMessage: 1 << 20, MaxInflight: 16, MaxUncommitted: 1000,
			SnapshotRetryTicks: 40,
			Rand:               rand.New(rand.NewSource(int64(id))).Intn,
		},
		FS: disk, SnapshotEvery: 10, KeepEntries: 2, SegmentBytes: 1024,
	}
	for i := range peers {
		c.Raft.Peers = append(c.Raft.Peers, raft.NodeID(i+1))
	}
	return c
}

func newDisk() *simdisk.Disk { return simdisk.New(rand.New(rand.NewSource(1)).Intn) }

func open(t *testing.T, c Config) *Replica {
	t.Helper()
	r, err := Open(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func flush(t *testing.T, r *Replica) Output {
	t.Helper()
	out, err := r.Flush()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// alone starts a cluster of one server and makes it the leader.
func alone(t *testing.T, disk wal.FS) *Replica {
	t.Helper()
	r := open(t, config(1, 1, disk))
	for r.Status().Role != raft.Leader {
		r.Tick()
	}
	flush(t, r)
	return r
}

func put(k, v string) kv.Command { return kv.Command{Op: kv.OpPut, Key: k, Value: v} }

func TestWriteThenRead(t *testing.T) {
	r := alone(t, newDisk())
	if err := r.Write(7, put("k", "v")); err != nil {
		t.Fatal(err)
	}
	if out := flush(t, r); len(out.Responses) != 1 || out.Responses[0].ID != 7 || out.Responses[0].Err != nil {
		t.Fatalf("write: %+v", out.Responses)
	}
	if err := r.Read(8, "k"); err != nil {
		t.Fatal(err)
	}
	if out := flush(t, r); len(out.Responses) != 1 || out.Responses[0].ID != 8 || out.Responses[0].Value != kv.Some("v") {
		t.Fatalf("read: %+v", out.Responses)
	}
}

func TestEverythingConfirmedSurvivesAPowerCut(t *testing.T) {
	disk := newDisk()
	r := alone(t, disk)
	const writes = 57
	for i := range writes {
		if err := r.Write(uint64(i), put(fmt.Sprint("k", i), fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
		if out := flush(t, r); len(out.Responses) != 1 || out.Responses[0].Err != nil {
			t.Fatalf("write %d: %+v", i, out.Responses)
		}
	}
	disk.Crash()
	disk.Restart()

	r = alone(t, disk)
	if r.Recovery.Snapshot == 0 || r.Recovery.Entries > 12 {
		t.Errorf("recovered %+v: the log was not trimmed", r.Recovery)
	}
	for i := range writes {
		if got := r.Machine().Get(fmt.Sprint("k", i)); got != kv.Some(fmt.Sprint(i)) {
			t.Errorf("k%d holds %+v after the power cut", i, got)
		}
	}
}

func TestNothingLeavesAServerWhoseDiskFailed(t *testing.T) {
	disk := newDisk()
	r := alone(t, disk)
	if err := r.Write(1, put("k", "v")); err != nil {
		t.Fatal(err)
	}
	disk.CrashAfter(2) // the write succeeds, the sync does not
	out, err := r.Flush()
	if err == nil || len(out.Responses) != 0 || len(out.Messages) != 0 {
		t.Fatalf("after a failed sync: output %+v, err %v", out, err)
	}
	if _, again := r.Flush(); again == nil {
		t.Fatal("the server carried on after its disk failed")
	}
}

// lead makes a server of a three-server cluster the leader by answering its
// vote requests.
func lead(t *testing.T, r *Replica) {
	t.Helper()
	for range 100 {
		r.Tick()
		for _, m := range flush(t, r).Messages {
			switch m.Type {
			case raft.MsgPreVote:
				r.Step(raft.Message{Type: raft.MsgPreVoteResp, From: m.To, To: m.From, Term: m.Term})
			case raft.MsgVote:
				r.Step(raft.Message{Type: raft.MsgVoteResp, From: m.To, To: m.From, Term: m.Term})
			}
		}
		if r.Status().Role == raft.Leader {
			flush(t, r)
			return
		}
	}
	t.Fatal("no leader")
}

func TestReplacedWriteIsReportedLost(t *testing.T) {
	r := open(t, config(1, 3, newDisk()))
	lead(t, r)
	if err := r.Write(1, put("k", "mine")); err != nil {
		t.Fatal(err)
	}
	flush(t, r)
	// A new leader has other entries at the same places.
	term := r.Status().Term + 1
	r.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: term, Commit: 2, Entries: []raft.Entry{
		{Term: term, Index: 1, Type: raft.EntryNoop},
		{Term: term, Index: 2, Data: put("k", "theirs").Encode()},
	}})
	out := flush(t, r)
	if len(out.Responses) != 1 || !errors.Is(out.Responses[0].Err, ErrLost) {
		t.Fatalf("responses: %+v, want one ErrLost", out.Responses)
	}
	if got := r.Machine().Get("k"); got != kv.Some("theirs") {
		t.Fatalf("k holds %+v", got)
	}
}

func TestWriteCoveredByASnapshotIsUnknown(t *testing.T) {
	r := open(t, config(1, 3, newDisk()))
	lead(t, r)
	if err := r.Write(1, put("k", "mine")); err != nil {
		t.Fatal(err)
	}
	flush(t, r)
	state := kv.New()
	state.Apply(1, put("k", "other").Encode())
	term := r.Status().Term + 1
	r.Step(raft.Message{Type: raft.MsgSnapshot, From: 2, To: 1, Term: term,
		Snapshot: &raft.Snapshot{Index: 50, Term: term, Data: state.Snapshot()}})
	out := flush(t, r)
	if len(out.Responses) != 1 || !errors.Is(out.Responses[0].Err, ErrUnknown) {
		t.Fatalf("responses: %+v, want one ErrUnknown", out.Responses)
	}
	if got := r.Machine().Get("k"); got != kv.Some("other") {
		t.Fatalf("k holds %+v after the snapshot", got)
	}
}

// TestCrashWhileInstallingASnapshot cuts the power at every disk operation of
// an installation. The server must always start again, with either its old log
// or the snapshot, and never with a mix.
func TestCrashWhileInstallingASnapshot(t *testing.T) {
	state := kv.New()
	state.Apply(1, put("k", "from the leader").Encode())
	finished := false
	for op := 1; !finished; op++ {
		if op > 100 {
			t.Fatal("the installation never finished")
		}
		for seed := range int64(20) {
			disk := simdisk.New(rand.New(rand.NewSource(seed)).Intn)
			r := open(t, config(1, 3, disk))
			lead(t, r)
			// Entries that conflict with the snapshot and reach beyond it.
			for i := range 8 {
				if err := r.Write(uint64(i), put("k", "stale")); err != nil {
					t.Fatal(err)
				}
			}
			flush(t, r)
			term := r.Status().Term + 1
			disk.CrashAfter(op)
			r.Step(raft.Message{Type: raft.MsgSnapshot, From: 2, To: 1, Term: term,
				Snapshot: &raft.Snapshot{Index: 5, Term: term, Data: state.Snapshot()}})
			_, err := r.Flush()
			finished = err == nil
			if !disk.Crashed() {
				disk.Crash()
			}
			disk.Restart()

			r = open(t, config(1, 3, disk))
			s := r.Status()
			installed := s.Snapshot == 5
			switch {
			case finished && !installed:
				t.Fatalf("op %d: the snapshot was confirmed and is gone", op)
			case installed && (s.LastIndex != 5 || r.Machine().Get("k") != kv.Some("from the leader")):
				t.Fatalf("op %d: snapshot is there, but the log ends at %d and k holds %+v", op, s.LastIndex, r.Machine().Get("k"))
			case !installed && s.LastIndex != 9:
				t.Fatalf("op %d: neither snapshot nor old log: it ends at %d", op, s.LastIndex)
			}
		}
	}
}

func TestMissingSnapshotIsAnError(t *testing.T) {
	disk := newDisk()
	r := alone(t, disk)
	for i := range 30 {
		if err := r.Write(uint64(i), put("k", "v")); err != nil {
			t.Fatal(err)
		}
		flush(t, r)
	}
	names, err := disk.List()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if strings.HasPrefix(name, "snap-") {
			if err := disk.Remove(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := Open(config(1, 1, disk)); err == nil || !strings.Contains(err.Error(), "files are missing") {
		t.Fatalf("err = %v, want it to say that files are missing", err)
	}
}

// A count of entries does not bound memory when the values are large, so their
// size counts too.
func TestLargeValuesAreCompactedBySize(t *testing.T) {
	const limit = 100 << 10
	c := config(1, 1, newDisk())
	c.SnapshotEvery, c.KeepEntries, c.SnapshotBytes = 1<<30, 1000, limit
	r := open(t, c)
	for r.Status().Role != raft.Leader {
		r.Tick()
	}
	flush(t, r)
	inMemory := func() (bytes int) {
		for _, e := range r.Entries(0) {
			bytes += len(e.Data)
		}
		return bytes
	}
	value := strings.Repeat("x", 10<<10)
	write := func(i int, key string) {
		if err := r.Write(uint64(i), put(key, value)); err != nil {
			t.Fatal(err)
		}
		if out := flush(t, r); len(out.Responses) != 1 || out.Responses[0].Err != nil {
			t.Fatalf("write %d: %+v", i, out.Responses)
		}
	}
	for i := range 100 {
		write(i, "k") // always the same key, so the state stays small
		// The entries since the snapshot, those kept from before it, and the
		// one that crosses the line.
		if got, most := inMemory(), 2*limit+len(value)+100; got > most {
			t.Fatalf("after %d writes the log holds %d bytes, more than %d", i+1, got, most)
		}
	}
	if r.Status().Snapshot == 0 {
		t.Fatal("no snapshot was made")
	}

	// With a state larger than the limit, snapshots become rarer.
	snapshots := 0
	r.cfg.Hooks.Snapshot = func(raft.Snapshot) { snapshots++ }
	for i := range 100 {
		write(i, fmt.Sprint("k", i))
	}
	if snapshots < 2 || snapshots > 5 {
		t.Errorf("%d snapshots while the state grew to ten times the limit, want one for each doubling", snapshots)
	}
}
