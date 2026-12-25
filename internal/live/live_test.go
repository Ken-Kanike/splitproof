package live

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/sim"
)

func act(t *testing.T, c *Cluster, a Action) {
	t.Helper()
	if err := c.Act(a); err != nil {
		t.Fatalf("%+v: %v", a, err)
	}
}

// wait advances until the condition holds, in steps like those of a browser.
func wait(t *testing.T, c *Cluster, what string, ok func(State) bool) State {
	t.Helper()
	for range 60 * 60 {
		if s := c.State(); ok(s) {
			return s
		}
		c.Advance(1000.0 / 60)
	}
	t.Fatalf("waited a minute for this: %s\n%+v", what, c.State())
	return State{}
}

func start(t *testing.T, seed uint32) (*Cluster, State) {
	t.Helper()
	c := New(seed)
	act(t, c, Action{Type: "traffic", On: true})
	return c, wait(t, c, "a leader", func(s State) bool { return s.Leader > 0 })
}

func allWell(s State) bool {
	for _, n := range s.Nodes {
		if !n.Up || int(n.Leader) != s.Leader {
			return false
		}
	}
	return s.Leader > 0 && s.Available && len(s.Side) == 0
}

func TestKillingTheLeader(t *testing.T) {
	c, s := start(t, 1)
	old, before := s.Leader, s.Confirmed
	act(t, c, Action{Type: "crash", Node: old})
	s = wait(t, c, "a new leader", func(s State) bool { return s.Leader > 0 && s.Leader != old })
	if s.Nodes[old-1].Up || len(s.Nodes[old-1].Log) == 0 {
		t.Error("the dead server should be shown as down, with the log it had")
	}
	wait(t, c, "more confirmed writes", func(s State) bool { return s.Confirmed > before })
	act(t, c, Action{Type: "restart", Node: old})
	wait(t, c, "everyone following the leader", allWell)
}

func TestWithoutAMajorityWritesAreNotConfirmed(t *testing.T) {
	c, _ := start(t, 2)
	for id := 1; id <= 3; id++ {
		act(t, c, Action{Type: "crash", Node: id})
	}
	c.Advance(3000) // answers that were on their way still arrive
	s := c.State()
	if s.Available {
		t.Error("two of five servers claim to be available")
	}
	act(t, c, Action{Type: "put", Key: "city", Value: "Mumbai"})
	c.Advance(30_000)
	after := c.State()
	if after.Confirmed != s.Confirmed {
		t.Errorf("%d writes were confirmed without a majority", after.Confirmed-s.Confirmed)
	}
	for _, op := range after.Ops {
		if op.Key == "city" && op.Status != "refused" {
			t.Errorf("the visitor's write ended as %q, want refused", op.Status)
		}
	}
	act(t, c, Action{Type: "calm"})
	wait(t, c, "recovery", func(s State) bool { return allWell(s) && s.Confirmed > after.Confirmed })
}

func TestVisitorsRequests(t *testing.T) {
	c, _ := start(t, 3)
	act(t, c, Action{Type: "traffic", On: false})
	last := func() Op { return *c.State().Ops[len(c.State().Ops)-1] }
	run := func(a Action) Op {
		act(t, c, a)
		wait(t, c, "an answer", func(State) bool { return last().Status != "pending" })
		return last()
	}
	c.Advance(10_000)
	if op := run(Action{Type: "put", Key: "city", Value: "Mumbai"}); op.Status != "ok" || op.By != "you" {
		t.Errorf("put: %+v", op)
	}
	if op := run(Action{Type: "get", Key: "city"}); op.Status != "ok" || op.Result != "Mumbai" {
		t.Errorf("get: %+v", op)
	}
	if op := run(Action{Type: "delete", Key: "city"}); op.Status != "ok" {
		t.Errorf("delete: %+v", op)
	}
	if op := run(Action{Type: "get", Key: "city"}); op.Status != "ok" || op.Result != "" {
		t.Errorf("get after delete: %+v", op)
	}
}

func TestSharedRunReplaysExactly(t *testing.T) {
	c, s := start(t, 4)
	act(t, c, Action{Type: "crash", Node: s.Leader})
	c.Advance(777.777)
	act(t, c, Action{Type: "put", Key: "näme", Value: "a&b=c #1"})
	act(t, c, Action{Type: "partition", Side: []int{4, 2}})
	c.Step()
	c.Step()
	act(t, c, Action{Type: "loss", Percent: 20})
	act(t, c, Action{Type: "delay", Ms: 450})
	c.Advance(6000)
	act(t, c, Action{Type: "heal"})
	act(t, c, Action{Type: "chaos"})
	c.Advance(12_345.6)
	link, err := c.Share()
	if err != nil {
		t.Fatal(err)
	}
	want := c.State()

	r, err := Load(link)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.State(); !got.Replay.Active || got.Replay.End != want.Time {
		t.Fatalf("replay is %+v, want it to end at %v", got.Replay, want.Time)
	}
	if again, err := r.Share(); err != nil || again != link {
		t.Error("sharing a running replay should give the same link")
	}
	if r.Act(Action{Type: "heal"}) == nil {
		t.Error("an action was accepted in the middle of a replay")
	}
	for r.State().Replay.Active {
		r.Advance(min(17.3, want.Time-r.State().Time))
	}
	got := r.State()
	if !got.Replay.Matched {
		t.Error("the replay does not match the original")
	}
	got.Replay = want.Replay
	if !reflect.DeepEqual(got, want) {
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		t.Errorf("the replay ended in a different state:\n%s\nwant\n%s", a, b)
	}

	// The visitor can take over and share the longer run.
	act(t, r, Action{Type: "calm"})
	r.Advance(5000)
	longer, err := r.Share()
	if err != nil {
		t.Fatal(err)
	}
	rr, err := Load(longer)
	if err != nil {
		t.Fatal(err)
	}
	rr.Advance(1e7)
	if !rr.State().Replay.Matched {
		t.Error("a continued run does not replay exactly")
	}
}

func TestDamagedLinksAreRefused(t *testing.T) {
	c, _ := start(t, 5)
	link, err := c.Share()
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "x", "%%%", link[:len(link)-1], link + "A", strings.Replace(link, link[3:4], "-", 1)} {
		if _, err := Load(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	// A link that is intact but unreasonable.
	long := recording{end: 100 * maxLength}
	if _, err := Load(long.encode()); err == nil {
		t.Error("accepted a run of a hundred hours")
	}
	wrong := recording{end: 10, actions: []timedAction{{5, Action{Type: "crash", Node: 77}}}}
	if _, err := Load(wrong.encode()); err == nil {
		t.Error("accepted a crash of server 77")
	}
}

func TestChaosEndsAndLeavesAWorkingCluster(t *testing.T) {
	for seed := uint32(10); seed < 20; seed++ {
		c, _ := start(t, seed)
		act(t, c, Action{Type: "chaos"})
		if c.State().ChaosUntil == 0 {
			t.Fatal("chaos did not start")
		}
		c.Advance(30_001)
		if c.State().ChaosUntil != 0 {
			t.Fatal("chaos did not end")
		}
		s := wait(t, c, "recovery after chaos", allWell)
		if s.Verdict.Status != "consistent" {
			t.Errorf("seed %d: %+v", seed, s.Verdict)
		}
		crashed := false
		for _, e := range s.Events {
			crashed = crashed || e.Kind == "crash" || e.Kind == "network"
		}
		if !crashed {
			t.Errorf("seed %d: nothing happened in 30 seconds of chaos", seed)
		}
	}
}

func TestStepDescribesWhatHappens(t *testing.T) {
	c, _ := start(t, 6)
	at := c.State().Time
	for range 50 {
		if text := c.Step(); text == "" {
			t.Fatal("a step has no description")
		}
	}
	if c.State().Time <= at {
		t.Error("time stood still")
	}
}

func TestBadActionsAreRefused(t *testing.T) {
	c, _ := start(t, 7)
	before := len(c.record.actions)
	for _, a := range []Action{
		{Type: "explode"}, {Type: "crash", Node: 0}, {Type: "crash", Node: 6}, {Type: "restart", Node: 1},
		{Type: "partition"}, {Type: "partition", Side: []int{1, 2, 3, 4, 5}}, {Type: "partition", Side: []int{1, 1}},
		{Type: "put"}, {Type: "put", Key: strings.Repeat("k", maxText+1)}, {Type: "loss", Percent: 51}, {Type: "delay", Ms: 5},
	} {
		if err := c.Act(a); err == nil {
			t.Errorf("accepted %+v", a)
		}
	}
	if len(c.record.actions) != before {
		t.Error("a refused action was recorded")
	}
}

func TestVerdictNoticesABug(t *testing.T) {
	for seed := uint32(1); seed < 40; seed++ {
		c := newCluster(seed, trial{bug: sim.IgnoreSessions})
		act(t, c, Action{Type: "traffic", On: true})
		act(t, c, Action{Type: "loss", Percent: 40})
		for range 120 {
			c.Advance(1000)
		}
		if s := c.State(); s.Verdict.Status == "violation" {
			if s.Verdict.Detail == "" {
				t.Error("the violation is not explained")
			}
			return
		}
	}
	t.Error("retried writes were applied twice and nobody noticed")
}

func TestStateHasNoNulls(t *testing.T) {
	b, err := json.Marshal(New(1).State())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "null") {
		t.Errorf("the page expects empty lists, not null: %s", b)
	}
}

func FuzzLoad(f *testing.F) {
	c := New(1)
	_ = c.Act(Action{Type: "put", Key: "k", Value: "v"})
	c.Advance(100)
	link, _ := c.Share()
	f.Add(link)
	f.Fuzz(func(t *testing.T, text string) {
		r, err := decodeRecording(text)
		if err != nil {
			return
		}
		again, err := decodeRecording(r.encode())
		if err != nil || !reflect.DeepEqual(r, again) {
			t.Fatalf("%+v became %+v (%v)", r, again, err)
		}
	})
}

func BenchmarkFrame(b *testing.B) {
	c := New(1)
	_ = c.Act(Action{Type: "traffic", On: true})
	c.Advance(60_000)
	for b.Loop() {
		c.Advance(1000.0 / 60)
		if _, err := json.Marshal(c.State()); err != nil {
			b.Fatal(err)
		}
	}
}
