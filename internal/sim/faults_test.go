package sim

import (
	"fmt"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/check"
)

// do runs one client operation to its end.
func do(t *testing.T, w *World, c *Client, op check.Op) (check.Op, Outcome) {
	t.Helper()
	var result check.Op
	outcome, ended := Unknown, false
	c.Do(op, func(o check.Op, how Outcome) { result, outcome, ended = o, how, true })
	for end := w.Now() + c.GiveUp + Second; !ended; {
		if w.Now() > end || !w.RunUntil(w.Now()+Millisecond) {
			t.Fatalf("%v never ended (violation: %v)", describeOp(op), w.Violation())
		}
	}
	return result, outcome
}

func putOp(k, v string) check.Op { return check.Op{Kind: check.Put, Key: k, Arg: v} }
func getOp(k string) check.Op    { return check.Op{Kind: check.Get, Key: k} }

func newTestCluster(t *testing.T, seed uint64) (*World, *Client) {
	t.Helper()
	w := New(DefaultConfig(seed))
	elect(t, w)
	return w, w.NewClient(true, 200*Millisecond, 2*Second)
}

func mustPut(t *testing.T, w *World, c *Client, k, v string) {
	t.Helper()
	if _, how := do(t, w, c, putOp(k, v)); how != Done {
		t.Fatalf("put %s=%s ended with outcome %d", k, v, how)
	}
}

func mustGet(t *testing.T, w *World, c *Client, k, want string) {
	t.Helper()
	if op, how := do(t, w, c, getOp(k)); how != Done || op.Out.Data != want {
		t.Fatalf("get %s = %q (outcome %d), want %q", k, op.Out.Data, how, want)
	}
}

func TestConfirmedWritesSurviveTheLeadersCrash(t *testing.T) {
	w, c := newTestCluster(t, 1)
	mustPut(t, w, c, "k", "v")
	w.Crash(w.Leader())
	mustGet(t, w, c, "k", "v")
}

func TestTwoCrashesAreFineAndThreeAreNot(t *testing.T) {
	w, c := newTestCluster(t, 2)
	mustPut(t, w, c, "k", "1")
	w.Crash(w.Leader())
	elect(t, w)
	w.Crash(w.Leader())
	mustPut(t, w, c, "k", "2")

	var third int
	for id := 1; third == 0; id++ {
		if w.Node(id).Up {
			third = id
		}
	}
	w.Crash(third)
	if w.Available() {
		t.Error("two of five servers claim to be available")
	}
	if _, how := do(t, w, c, putOp("k", "3")); how == Done {
		t.Error("a write was confirmed by two of five servers")
	}
	w.Restart(third)
	if op, how := do(t, w, c, getOp("k")); how != Done || op.Out.Data == "1" {
		t.Errorf("after the third server returned, k = %q (outcome %d)", op.Out.Data, how)
	}
}

func TestEveryServerLosingPowerLosesNothing(t *testing.T) {
	w, c := newTestCluster(t, 3)
	mustPut(t, w, c, "k", "v")
	for id := 1; id <= 5; id++ {
		w.Crash(id)
	}
	for id := 1; id <= 5; id++ {
		w.Restart(id)
	}
	mustGet(t, w, c, "k", "v")
}

func TestOnlyTheLargerSideOfAPartitionWrites(t *testing.T) {
	w, c := newTestCluster(t, 4)
	old := w.Leader()
	other := old%5 + 1
	w.Partition([]int{old, other})
	mustPut(t, w, c, "k", "from the larger side")
	if id := w.Leader(); id == old || id == other {
		t.Errorf("server %d on the smaller side still counts as leader", id)
	}
	w.Heal()
	mustGet(t, w, c, "k", "from the larger side")
}

func TestPausedLeaderDoesNotServeOldData(t *testing.T) {
	w, c := newTestCluster(t, 5)
	mustPut(t, w, c, "k", "old")
	old := w.Leader()
	w.Pause(old, 3*Second)
	mustPut(t, w, c, "k", "new")
	reader := w.NewClient(true, 200*Millisecond, 5*Second)
	reader.target = old
	mustGet(t, w, reader, "k", "new")
}

func TestMessagesUnderWayAreLostWhenTheLinkIsCut(t *testing.T) {
	w, _ := newTestCluster(t, 6)
	for len(w.Flights()) == 0 {
		w.Step()
	}
	f := w.Flights()[0]
	w.CutLink(f.From, f.To)
	if f.Lost == 0 {
		t.Error("the message is still going to arrive")
	}
}

func TestSeedsReplayExactly(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		a, b := Run(seed, Options{}), Run(seed, Options{KeepRecords: true})
		if a.Hash != b.Hash {
			t.Errorf("seed %d gave %016x and then %016x", seed, a.Hash, b.Hash)
		}
	}
}

// TestFaultsReallyHappen guards against a sweep that passes because nothing
// went wrong in it.
func TestFaultsReallyHappen(t *testing.T) {
	var total Stats
	for seed := uint64(1); seed <= 100; seed++ {
		res := Run(seed, Options{})
		if res.Violation != nil {
			t.Fatalf("seed %d: %v", seed, res.Violation)
		}
		total.Add(res.Stats)
	}
	for name, n := range map[string]int{
		"lost messages":           total.Dropped,
		"elections":               total.Elections,
		"crashes":                 total.Crashes,
		"crashes in a disk write": total.DiskFailures,
		"torn writes":             total.TornWrites,
		"network cuts":            total.Partitions,
		"snapshots":               total.Snapshots,
		"operations":              total.Operations,
		"unknown client outcomes": total.Unknown,
	} {
		if n < 20 {
			t.Errorf("only %d %s in 100 seeds", n, name)
		}
	}
	t.Logf("%+v", total)
}

// With the bug that skips syncs, a crash can leave a disk from which no server
// can start. That is a violation to report. It must not make the server look
// alive, because whoever then looks inside finds nothing there.
func TestAServerThatCannotStartIsDown(t *testing.T) {
	found := false
	for seed := uint64(1); seed <= 300 && !found; seed++ {
		cfg := DefaultConfig(seed)
		cfg.Bug = AnswerBeforeSync
		cfg.SnapshotEvery, cfg.KeepEntries = 10, 2
		w := New(cfg)
		c := w.NewClient(true, Second, 5*Second)
		var next func(check.Op, Outcome)
		n := 0
		next = func(check.Op, Outcome) {
			n++
			w.After(1, func() { c.Do(check.Op{Kind: check.Put, Key: "k", Arg: fmt.Sprint(n)}, next) })
		}
		next(check.Op{}, Done)
		for range 40 {
			w.RunUntil(w.Now() + 300*Millisecond)
			for id := 1; id <= cfg.Nodes; id++ {
				w.Crash(id)
			}
			for id := 1; id <= cfg.Nodes; id++ {
				w.Restart(id)
				if v := w.Node(id); v.Up != (v.Replica != nil) {
					t.Fatalf("seed %d: server %d is up without a process", seed, id)
				}
			}
			if v := w.Violation(); v != nil {
				found = found || v.Rule == "recovery"
				break
			}
		}
	}
	if !found {
		t.Fatal("no server ever failed to start, so this test shows nothing")
	}
}
