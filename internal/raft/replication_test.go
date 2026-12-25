package raft

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func propose(t *testing.T, r *Raft, data string) uint64 {
	t.Helper()
	index, _, err := r.Propose([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func dataOf(es []Entry) []string {
	var out []string
	for _, e := range es {
		if e.Type == EntryNormal {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func TestEveryNodeAppliesTheSameCommands(t *testing.T) {
	for _, n := range []int{1, 2, 3, 5} {
		c := newCluster(t, n)
		lead := c.elect(1)
		var want []string
		for i := range 200 {
			cmd := fmt.Sprint("cmd", i)
			want = append(want, cmd)
			propose(t, lead, cmd)
			if i%7 == 0 {
				c.settle()
			}
		}
		c.settle()
		for _, id := range c.ids {
			if got := dataOf(c.applied[id]); !reflect.DeepEqual(got, want) {
				t.Errorf("%d nodes: node %d applied %d commands, want %d in order", n, id, len(got), len(want))
			}
		}
	}
}

func TestOnlyTheLeaderAcceptsProposals(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	if _, _, err := c.nodes[2].Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want ErrNotLeader", err)
	}
}

func TestNothingCommitsWithoutAMajority(t *testing.T) {
	c := newCluster(t, 5)
	lead := c.elect(1)
	for _, id := range []NodeID{3, 4, 5} {
		c.isolate(id)
	}
	index := propose(t, lead, "x")
	c.settle()
	if lead.log.committed >= index {
		t.Fatal("an entry on two of five nodes was committed")
	}
	c.heal()
	c.tick(5)
	if lead.log.committed < index {
		t.Fatal("the entry was not committed after the network healed")
	}
}

func TestTheLeadersOwnCopyCountsOnlyOnceOnDisk(t *testing.T) {
	r, err := New(testConfig(1, 1))
	if err != nil {
		t.Fatal(err)
	}
	r.campaign()
	propose(t, r, "x")
	rd := r.Ready()
	if len(rd.Entries) != 2 || len(rd.Committed) != 0 {
		t.Fatalf("first Ready: %d entries, %d committed; want 2 and 0", len(rd.Entries), len(rd.Committed))
	}
	r.Advance()
	if rd = r.Ready(); len(rd.Committed) != 2 {
		t.Fatalf("after writing to disk: %d committed, want 2", len(rd.Committed))
	}
}

// TestFigure8 replays the scenario from the Raft paper in which an entry from
// an old term is on a majority but must not be treated as committed.
func TestFigure8(t *testing.T) {
	cfg := testConfig(1, 1, 2, 3, 4, 5)
	cfg.HardState = HardState{Term: 3}
	cfg.Entries = entriesOf(1, 2)
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.campaign() // term 4
	drain(r)
	for _, id := range []NodeID{2, 3} {
		r.Step(Message{Type: MsgVoteResp, From: id, To: 1, Term: 4})
	}
	drain(r)
	// Nodes 2 and 3 confirm entry 2, which is from term 2. That makes a
	// majority, but node 5 could still win with a term-3 entry and erase it.
	for _, id := range []NodeID{2, 3} {
		r.Step(Message{Type: MsgAppResp, From: id, To: 1, Term: 4, Index: 2})
	}
	drain(r)
	if r.log.committed != 0 {
		t.Fatalf("committed up to %d by counting copies of an old entry", r.log.committed)
	}
	// Once the leader's own no-op (entry 3) is on a majority, all are safe.
	for _, id := range []NodeID{2, 3} {
		r.Step(Message{Type: MsgAppResp, From: id, To: 1, Term: 4, Index: 3})
	}
	if r.log.committed != 3 {
		t.Fatalf("committed up to %d, want 3", r.log.committed)
	}
}

func TestFollowerLogsAreRepaired(t *testing.T) {
	// Figure 7 of the Raft paper: possible follower logs when a leader for
	// term 8 takes over.
	leader := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	for name, terms := range map[string][]uint64{
		"a missing one":       {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b missing many":      {1, 1, 1, 4},
		"c one extra":         {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d two from term 7":   {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e wrong tail":        {1, 1, 1, 4, 4, 4, 4},
		"f wrong for a while": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
		"empty":               nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 3)
			for _, id := range c.ids {
				cfg := testConfig(id, c.ids...)
				cfg.HardState.Term = 7
				cfg.Entries = entriesOf(leader...)
				if id == 2 {
					cfg.Entries = entriesOf(terms...)
				}
				r, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				c.nodes[id] = r
			}
			// Node 2 may have the longer log, so ask node 3 for the vote.
			c.elect(1)
			c.tick(5)
			got, want := c.nodes[2].log.terms(), append(leader[:len(leader):len(leader)], 8)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("follower's log is %v, want %v", got, want)
			}
		})
	}
}

func TestLostAppendsAreResent(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxInflight = 3 })
	lead := c.elect(1)
	c.settle()
	// Lose every append for a while, long enough to fill the window.
	c.filter = func(m Message) bool { return m.Type != MsgApp }
	for i := range 10 {
		propose(t, lead, fmt.Sprint(i))
		c.settle()
	}
	if n := len(lead.progress[2].inflight); n > 3 {
		t.Fatalf("%d appends in flight, limit is 3", n)
	}
	c.filter = nil
	c.tick(10)
	for _, id := range c.ids {
		if got := len(dataOf(c.applied[id])); got != 10 {
			t.Errorf("node %d applied %d commands, want 10", id, got)
		}
	}
}

func TestBatchLimitIsRespected(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxEntriesPerMessage = 4 })
	lead := c.elect(1)
	c.filter = func(m Message) bool {
		if len(m.Entries) > 4 {
			t.Errorf("a message carries %d entries, limit is 4", len(m.Entries))
		}
		return true
	}
	for i := range 50 {
		propose(t, lead, fmt.Sprint(i))
	}
	c.settle()
	if got := len(dataOf(c.applied[3])); got != 50 {
		t.Fatalf("node 3 applied %d commands, want 50", got)
	}
}

func TestLeaderRefusesMoreThanItCanHold(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxUncommitted = 5 })
	lead := c.elect(1)
	c.isolate(1)
	var err error
	for range 10 {
		if _, _, err = lead.Propose([]byte("x")); err != nil {
			break
		}
	}
	if !errors.Is(err, ErrBusy) {
		t.Fatalf("err = %v, want ErrBusy", err)
	}
}

func TestDelayedShortAppendDoesNotCutTheLog(t *testing.T) {
	r, err := New(testConfig(2, 1, 2, 3))
	if err != nil {
		t.Fatal(err)
	}
	es := entriesOf(1, 1, 1)
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es})
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es[:1]})
	if got := r.log.lastIndex(); got != 3 {
		t.Fatalf("log ends at %d after a delayed duplicate, want 3", got)
	}
}

func TestCommitIndexStopsAtWhatTheAppendCovered(t *testing.T) {
	cfg := testConfig(2, 1, 2, 3)
	cfg.HardState.Term = 2
	cfg.Entries = entriesOf(1, 2) // entry 2 is a leftover the leader lacks
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, Index: 1, LogTerm: 1, Commit: 5})
	if r.log.committed != 1 {
		t.Fatalf("committed %d, want 1: entry 2 was never confirmed by this leader", r.log.committed)
	}
}

func TestDriverCannotInterruptAReady(t *testing.T) {
	c := newCluster(t, 1)
	r := c.nodes[1]
	r.campaign()
	r.Ready()
	mustPanic(t, "Tick between Ready and Advance", func() { r.Tick() })
	mustPanic(t, "Propose between Ready and Advance", func() { _, _, _ = r.Propose(nil) })
}

func TestConflictHints(t *testing.T) {
	follower := logOf(1, 1, 2, 2, 2, 3)
	for _, tc := range []struct {
		index       uint64
		first, term uint64
	}{
		{9, 7, 0}, // too short
		{6, 6, 3}, // a term with one entry
		{5, 3, 2}, // the start of a longer term
		{2, 1, 1}, // the start of the log
	} {
		if first, term := follower.conflict(tc.index); first != tc.first || term != tc.term {
			t.Errorf("conflict(%d) = %d, %d; want %d, %d", tc.index, first, term, tc.first, tc.term)
		}
	}
	leader := logOf(1, 1, 1, 3, 3, 5)
	for _, tc := range []struct{ first, term, want uint64 }{
		{4, 0, 4}, // the follower is short: start where it ends
		{2, 3, 6}, // shared term: resume after the leader's last entry of it
		{3, 2, 3}, // a term the leader never saw: skip all of it
		{1, 1, 4},
	} {
		if got := leader.resumeAfter(tc.first, tc.term); got != tc.want {
			t.Errorf("resumeAfter(%d, %d) = %d, want %d", tc.first, tc.term, got, tc.want)
		}
	}
}

// TestBacktrackingTakesOneProbePerTerm makes a follower with a long wrong tail
// and counts how many rejections it takes to repair it.
func TestBacktrackingTakesOneProbePerTerm(t *testing.T) {
	leaderTerms, followerTerms := []uint64{1}, []uint64{1}
	for range 500 {
		leaderTerms = append(leaderTerms, 9)
	}
	for term := uint64(2); term <= 5; term++ {
		for range 100 {
			followerTerms = append(followerTerms, term)
		}
	}
	c := newCluster(t, 3)
	for _, id := range c.ids {
		cfg := testConfig(id, c.ids...)
		cfg.HardState.Term = 9
		cfg.Entries = entriesOf(leaderTerms...)
		if id == 2 {
			cfg.Entries = entriesOf(followerTerms...)
		}
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = r
	}
	rejections := 0
	c.filter = func(m Message) bool {
		if m.Type == MsgAppResp && m.Reject {
			rejections++
		}
		return true
	}
	c.elect(1)
	if got, want := c.nodes[2].log.lastIndex(), c.nodes[1].log.lastIndex(); got != want {
		t.Fatalf("follower ends at %d, leader at %d", got, want)
	}
	// Four wrong terms, plus one probe that finds the log too short.
	if rejections > 5 {
		t.Fatalf("repair took %d rejections for a tail with 4 wrong terms", rejections)
	}
}

func TestUncommittedBytes(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.elect(1)
	propose(t, lead, "committed")
	c.settle()
	compactAll(lead, 0)
	if got := lead.UncommittedBytes(); got != 0 {
		t.Errorf("%d bytes are uncommitted, want 0", got)
	}
	propose(t, lead, "abc")
	propose(t, lead, "de")
	if got := lead.UncommittedBytes(); got != 5 {
		t.Errorf("%d bytes are uncommitted, want 5", got)
	}
}
