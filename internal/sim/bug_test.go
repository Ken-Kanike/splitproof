package sim

import (
	"slices"
	"testing"
)

// TestInjectedBugsAreCaught switches on one known mistake at a time and
// requires the ordinary sweep to find it. Without this, "no violations" could
// just as well mean that the simulator is not looking hard enough.
func TestInjectedBugsAreCaught(t *testing.T) {
	const limit = 3000
	for _, tc := range []struct {
		bug Bug
		// rules that this mistake may break first
		rules []string
	}{
		{CommitOldTerms, []string{"leader completeness", "same entry everywhere", "internal check"}},
		{AnswerBeforeSync, []string{"recovery", "internal check", "leader completeness", "one leader per term", "log matching", "same entry everywhere"}},
		{ReadWithoutProof, []string{"reads are current"}},
		{ForgetVote, []string{"one leader per term", "log matching"}},
		{IgnoreSessions, []string{"same state everywhere", "linearizability"}},
	} {
		t.Run(tc.bug.String(), func(t *testing.T) {
			t.Parallel()
			for seed := uint64(1); seed <= limit; seed++ {
				res := Run(seed, Options{Bug: tc.bug})
				if res.Violation == nil {
					continue
				}
				if !slices.Contains(tc.rules, res.Violation.Rule) {
					t.Errorf("caught by an unexpected rule: %v", res.Violation)
				}
				if clean := Run(seed, Options{}); clean.Violation != nil {
					t.Errorf("seed %d fails without the bug too: %v", seed, clean.Violation)
				}
				t.Logf("caught by seed %d: %v", seed, res.Violation)
				return
			}
			t.Errorf("not caught in %d seeds", limit)
		})
	}
}

// TestClientsAloneNoticeWrongAnswers switches off everything but the check of
// what clients saw, which knows nothing about how the servers work.
func TestClientsAloneNoticeWrongAnswers(t *testing.T) {
	for _, bug := range []Bug{ReadWithoutProof, IgnoreSessions} {
		t.Run(bug.String(), func(t *testing.T) {
			t.Parallel()
			for seed := uint64(1); seed <= 6000; seed++ {
				if res := Run(seed, Options{Bug: bug, ClientsOnly: true}); res.Violation != nil {
					if res.Violation.Rule != "linearizability" {
						t.Fatalf("seed %d: %v", seed, res.Violation)
					}
					t.Logf("caught by seed %d:\n%s", seed, res.Explanation)
					return
				}
			}
			t.Error("not caught")
		})
	}
}

func TestBugNames(t *testing.T) {
	for _, b := range append([]Bug{NoBug}, Bugs...) {
		if got, err := ParseBug(b.String()); err != nil || got != b {
			t.Errorf("ParseBug(%q) = %v, %v", b, got, err)
		}
	}
	if _, err := ParseBug("typo"); err == nil {
		t.Error("accepted an unknown name")
	}
}
