package raft

import (
	"fmt"
	"reflect"
	"testing"
)

// compactAll snapshots a node at its applied index and drops the log.
func compactAll(r *Raft, keep int) Snapshot {
	s := r.SnapshotAt([]byte(fmt.Sprint("state at ", r.log.applied)))
	r.Compact(s, keep)
	return s
}

func TestLaggingFollowerReceivesASnapshot(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.elect(1)
	c.isolate(3)
	for i := range 50 {
		propose(t, lead, fmt.Sprint(i))
	}
	c.settle()
	s := compactAll(lead, 0)
	propose(t, lead, "after")
	c.settle()

	c.heal()
	c.tick(5)
	if got := c.installed[3]; !reflect.DeepEqual(got, []uint64{s.Index}) {
		t.Fatalf("node 3 installed snapshots %v, want exactly one at %d", got, s.Index)
	}
	if got := dataOf(c.applied[3]); !reflect.DeepEqual(got, []string{"after"}) {
		t.Fatalf("after the snapshot node 3 applied %v, want [after]", got)
	}
}

func TestSlightlyLaggingFollowerNeedsNoSnapshot(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.elect(1)
	for i := range 50 {
		propose(t, lead, fmt.Sprint(i))
	}
	c.settle()
	c.isolate(3)
	propose(t, lead, "missed")
	c.settle()
	compactAll(lead, 10)
	c.heal()
	c.tick(5)
	if len(c.installed[3]) != 0 {
		t.Fatal("node 3 got a whole snapshot to learn one entry")
	}
	if got := len(dataOf(c.applied[3])); got != 51 {
		t.Fatalf("node 3 applied %d commands, want 51", got)
	}
}

func TestLostSnapshotIsSentAgain(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.elect(1)
	c.isolate(3)
	propose(t, lead, "x")
	c.settle()
	compactAll(lead, 0)
	lost := 0
	c.filter = func(m Message) bool {
		if m.Type == MsgSnapshot && lost < 2 {
			lost++
			return false
		}
		return true
	}
	c.heal()
	c.tick(100)
	if lost != 2 || len(c.installed[3]) != 1 {
		t.Fatalf("after losing %d snapshots, node 3 installed %d, want 1", lost, len(c.installed[3]))
	}
}

func TestSnapshotRules(t *testing.T) {
	for _, tc := range []struct {
		name          string
		index, term   uint64
		wantInstall   bool
		wantLast      uint64
		wantCommitted uint64
	}{
		{"older than what is committed", 1, 1, false, 4, 2},
		{"entries are already here", 3, 2, false, 4, 3},
		{"conflicts with an entry here", 3, 5, true, 3, 3},
		{"beyond the end", 9, 5, true, 9, 9},
	} {
		cfg := testConfig(2, 1, 2, 3)
		cfg.HardState.Term = 5
		cfg.Entries = entriesOf(1, 1, 2, 2)
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		r.log.commitTo(2)
		drain(r)
		r.Step(Message{Type: MsgSnapshot, From: 1, To: 2, Term: 5, Snapshot: &Snapshot{Index: tc.index, Term: tc.term}})
		rd := r.Ready()
		if got := rd.Snapshot != nil; got != tc.wantInstall {
			t.Errorf("%s: installs = %v, want %v", tc.name, got, tc.wantInstall)
		}
		if r.log.lastIndex() != tc.wantLast || r.log.committed != tc.wantCommitted {
			t.Errorf("%s: log ends at %d, committed %d; want %d and %d", tc.name, r.log.lastIndex(), r.log.committed, tc.wantLast, tc.wantCommitted)
		}
		if m := rd.Messages[0]; m.Type != MsgAppResp || m.Reject || m.Index != tc.wantCommitted {
			t.Errorf("%s: answered %+v", tc.name, m)
		}
	}
}

func TestRestartFromASnapshot(t *testing.T) {
	cfg := testConfig(1, 1)
	cfg.HardState.Term = 3
	cfg.Snapshot = Snapshot{Index: 10, Term: 2, Data: []byte("s")}
	cfg.Entries = []Entry{{Term: 3, Index: 11, Data: []byte("x")}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s := r.Status(); s.Applied != 10 || s.Committed != 10 || s.LastIndex != 11 {
		t.Fatalf("status after restart: %+v", s)
	}
	r.campaign()
	var applied []uint64
	for rd := r.Ready(); !rd.Empty(); rd = r.Ready() {
		for _, e := range rd.Committed {
			applied = append(applied, e.Index)
		}
		r.Advance()
	}
	if !reflect.DeepEqual(applied, []uint64{11, 12}) {
		t.Fatalf("applied %v, want [11 12]", applied)
	}
}

func TestCompactionNeverDropsUnappliedEntries(t *testing.T) {
	l := logOf(1, 1, 1)
	l.commitTo(2)
	l.applied = 1
	mustPanic(t, "compacting past the applied index", func() { l.compact(2) })
}

func TestEntriesAfterReturnsWhatIsLeft(t *testing.T) {
	c := newCluster(t, 1)
	n := c.elect(1)
	for i := range 9 {
		propose(t, n, fmt.Sprint(i))
	}
	c.settle()
	compactAll(n, 3) // entries 1 to 10, of which 8 to 10 stay
	for after, want := range map[uint64]int{0: 3, 6: 3, 7: 3, 8: 2, 10: 0, 11: 0} {
		if got := n.EntriesAfter(after); len(got) != want {
			t.Errorf("%d entries after %d, want %d", len(got), after, want)
		}
	}
}
