package live

import (
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/sim"
)

// startTrial begins a trial the way the page does.
func startTrial(t *testing.T, seed uint32, bug sim.Bug, fixed bool) *Cluster {
	t.Helper()
	c, err := NewTrial(seed, bug.String(), fixed)
	if err != nil {
		t.Fatal(err)
	}
	act(t, c, Action{Type: "traffic", On: true})
	c.Advance(5000)
	act(t, c, Action{Type: "chaos"})
	return c
}

// Whoever switches on a bug should not have to wait long for the checkers.
func TestEveryBreakableBugIsCaughtSoon(t *testing.T) {
	for _, bug := range Breakable {
		for seed := uint32(1); seed <= 40; seed++ {
			c := startTrial(t, seed, bug, false)
			for c.State().Verdict.Status != "violation" {
				if c.State().Time > 250_000 {
					t.Fatalf("%s: nothing found with seed %d in 250 seconds", bug, seed)
				}
				c.Advance(1000)
			}
			if c.State().Verdict.Detail == "" {
				t.Errorf("%s: the verdict gives no reason", bug)
			}
		}
	}
}

// The trouble alone must not be enough: correct code gets through it.
func TestCorrectCodeSurvivesTheSameTrouble(t *testing.T) {
	for _, bug := range Breakable {
		for seed := uint32(1); seed <= 15; seed++ {
			c := startTrial(t, seed, bug, true)
			c.Advance(200_000)
			s := c.State()
			if s.Verdict.Status != "consistent" {
				t.Fatalf("%s, seed %d: %+v", bug, seed, s.Verdict)
			}
			if s.Bug != bug.String() || !s.Fixed {
				t.Fatalf("the state says bug %q, fixed %v", s.Bug, s.Fixed)
			}
			if s.Confirmed < 10 {
				t.Errorf("%s, seed %d: only %d writes got through", bug, seed, s.Confirmed)
			}
		}
	}
}

// A link to a broken run must show the same mistake again, also when the two
// pages advance the simulation in steps of different sizes.
func TestTrialsCanBeShared(t *testing.T) {
	for _, bug := range Breakable {
		for _, fixed := range []bool{false, true} {
			c := startTrial(t, 3, bug, fixed)
			for range 700 {
				c.Advance(100.5)
			}
			link, err := c.Share()
			if err != nil {
				t.Fatal(err)
			}
			again, err := Load(link)
			if err != nil {
				t.Fatal(err)
			}
			again.Advance(c.State().Time + 1)
			got, want := again.State(), c.State()
			if !got.Replay.Matched || got.Bug != want.Bug || got.Fixed != want.Fixed || got.Verdict.Status != want.Verdict.Status {
				t.Errorf("%s, fixed %v: replay gave %v %q %v %+v, want %+v", bug, fixed,
					got.Replay.Matched, got.Bug, got.Fixed, got.Verdict, want.Verdict)
			}
		}
	}
}

func TestOnlyKnownBugsCanBeTried(t *testing.T) {
	for _, name := range []string{"", "none", "forget-vote", "nonsense"} {
		if _, err := NewTrial(1, name, false); err == nil {
			t.Errorf("a trial of %q was accepted", name)
		}
	}
}
