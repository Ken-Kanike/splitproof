package sim

import "fmt"

// Bug is a known mistake that can be switched on, to prove that the simulator
// would notice it.
type Bug uint8

const (
	NoBug Bug = iota
	// CommitOldTerms counts copies of entries from earlier terms (the problem
	// in Figure 8 of the Raft paper).
	CommitOldTerms
	// AnswerBeforeSync sends messages and answers before the disk has
	// finished writing what they promise.
	AnswerBeforeSync
	// ReadWithoutProof lets a leader answer reads without checking that it is
	// still the leader.
	ReadWithoutProof
	// ForgetVote loses the recorded vote when a server restarts.
	ForgetVote
	// IgnoreSessions applies a retried write a second time.
	IgnoreSessions
)

// Bugs lists every known mistake.
var Bugs = []Bug{CommitOldTerms, AnswerBeforeSync, ReadWithoutProof, ForgetVote, IgnoreSessions}

func (b Bug) String() string {
	switch b {
	case NoBug:
		return "none"
	case CommitOldTerms:
		return "commit-old-terms"
	case AnswerBeforeSync:
		return "answer-before-sync"
	case ReadWithoutProof:
		return "read-without-proof"
	case ForgetVote:
		return "forget-vote"
	case IgnoreSessions:
		return "ignore-sessions"
	}
	return fmt.Sprintf("bug(%d)", uint8(b))
}

// ParseBug finds a bug by name.
func ParseBug(name string) (Bug, error) {
	for _, b := range append([]Bug{NoBug}, Bugs...) {
		if b.String() == name {
			return b, nil
		}
	}
	return NoBug, fmt.Errorf("unknown bug %q; known bugs are %v", name, Bugs)
}
