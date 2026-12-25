package sim

import (
	"strings"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// TestRulesNoticeBrokenPromises feeds each rule a story in which it is broken.
// A rule that can never fire would make every sweep look good.
func TestRulesNoticeBrokenPromises(t *testing.T) {
	entry := func(index, term uint64, value string) raft.Entry {
		return raft.Entry{Index: index, Term: term, Data: kv.Command{Op: kv.OpPut, Key: "k", Value: value}.Encode()}
	}
	for _, tc := range []struct {
		rule  string
		story func(w *World, r *rules)
	}{
		{"one leader per term", func(w *World, r *rules) {
			r.leader(w, 1, 5)
			r.leader(w, 2, 5)
		}},
		{"log matching", func(w *World, r *rules) {
			r.appended(w, 1, []raft.Entry{entry(1, 1, "a")})
			r.appended(w, 2, []raft.Entry{entry(1, 1, "b")})
		}},
		{"log matching", func(w *World, r *rules) { // same entry, different predecessor
			r.appended(w, 1, []raft.Entry{entry(1, 1, "a"), entry(2, 3, "c")})
			r.appended(w, 2, []raft.Entry{entry(1, 2, "b"), entry(2, 3, "c")})
		}},
		{"leader completeness", func(w *World, r *rules) {
			r.appended(w, 1, []raft.Entry{entry(1, 1, "a")})
			r.applied(w, 1, entry(1, 1, "a"))
			r.leader(w, 2, 9)
		}},
		{"applied in order", func(w *World, r *rules) {
			r.applied(w, 1, entry(1, 1, "a"))
			r.applied(w, 1, entry(3, 1, "c"))
		}},
		{"same entry everywhere", func(w *World, r *rules) {
			r.applied(w, 1, entry(1, 1, "a"))
			r.applied(w, 2, entry(1, 1, "b"))
		}},
		{"same state everywhere", func(w *World, r *rules) {
			r.applied(w, 1, entry(1, 1, "a"))
			r.snapshot(w, 1, raft.Snapshot{Index: 1, Data: []byte("x")})
			r.snapshot(w, 2, raft.Snapshot{Index: 1, Data: []byte("y")})
		}},
		{"confirmed writes are kept", func(w *World, r *rules) {
			r.confirmed(w, 1, 1, kv.Command{Op: kv.OpPut, Key: "k", Value: "a"})
		}},
		{"reads are current", func(w *World, r *rules) {
			r.applied(w, 1, entry(1, 1, "a"))
			r.watchRead(w.nodes[1], func(reply) {})(reply{})
		}},
	} {
		w := New(DefaultConfig(1))
		w.rules.leaders = map[uint64]int{}
		tc.story(w, w.rules)
		if v := w.Violation(); v == nil || v.Rule != tc.rule {
			t.Errorf("%s: got %v", tc.rule, v)
		}
	}
}

func TestLateWinnerOfAnOldTermIsNotBlamed(t *testing.T) {
	w := New(DefaultConfig(1))
	e := raft.Entry{Index: 1, Term: 0, Type: raft.EntryNoop}
	w.rules.applied(w, 1, e)
	w.rules.committed[0].during = 7
	// Server 2 collects its last vote for term 6 after the leader of term 7
	// has committed something. It never needed to know that entry.
	w.rules.leader(w, 2, 6)
	if v := w.Violation(); v != nil {
		t.Error(v)
	}
}

func TestStuckClusterIsReported(t *testing.T) {
	s := newScenario(1)
	w := New(s.config)
	for i := range w.nodes {
		w.Crash(i + 1) // nobody restarts them, because no saboteur is watching
	}
	load := newWorkload(w, s)
	load.start()
	if w.waitFor(recoveryLimit, func() bool { return load.allSucceededSince(0) }) {
		t.Error("clients succeeded without any server")
	}
}

func TestTimelineTellsTheStory(t *testing.T) {
	res := Run(3, Options{KeepRecords: true})
	text := Timeline(res.Records, false)
	for _, want := range []string{"BECAME LEADER", "client 1 calls", "is committed", "FAULTS STOP"} {
		if !strings.Contains(text, want) {
			t.Errorf("the timeline never says %q", want)
		}
	}
	if strings.Contains(text, "Heartbeat ") {
		t.Error("heartbeats should be left out")
	}
	if all := Timeline(res.Records, true); !strings.Contains(all, "Heartbeat ") {
		t.Error("heartbeats should be included on request")
	}
}

// TestSweep runs a fixed set of seeds on every push. The nightly job runs new
// ones.
func TestSweep(t *testing.T) {
	seeds := uint64(500)
	if testing.Short() {
		seeds = 50
	}
	var total Stats
	for seed := uint64(1); seed <= seeds; seed++ {
		res := Run(seed, Options{})
		total.Add(res.Stats)
		if res.Violation != nil {
			t.Fatalf("seed %d: %v\n%s", seed, res.Violation, res.Explanation)
		}
		if res.Inconclusive {
			t.Errorf("seed %d: the linearizability check ran out of steps", seed)
		}
	}
	t.Logf("%d seeds: %+v", seeds, total)
}

func TestHistoryIsWorthChecking(t *testing.T) {
	kinds := map[check.Kind]int{}
	swapped := 0
	for seed := uint64(1); seed <= 20; seed++ {
		s := newScenario(seed)
		w := New(s.config)
		w.run(s)
		for _, op := range w.History() {
			kinds[op.Kind]++
			if op.Swapped {
				swapped++
			}
		}
	}
	for _, k := range []check.Kind{check.Get, check.Put, check.Delete, check.CAS} {
		if kinds[k] < 50 {
			t.Errorf("only %d operations of kind %d in 20 seeds", kinds[k], k)
		}
	}
	if swapped < 20 {
		t.Errorf("only %d compare-and-swaps succeeded", swapped)
	}
}
