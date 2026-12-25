package raft

// Sabotage switches on mistakes that are easy to make when implementing Raft.
// The simulator has to catch every one of them. If it did not, a clean result
// would say little about the real code. The server never sets these.
type Sabotage struct {
	// CommitOldTerms commits an entry of an earlier term as soon as a majority
	// has it.
	CommitOldTerms bool
	// ReadWithoutProof answers reads without asking a majority whether this
	// node is still the leader.
	ReadWithoutProof bool
}
