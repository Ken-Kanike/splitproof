package raft

import "fmt"

// NodeID identifies a member of the cluster. Zero means "no node".
type NodeID uint64

// None is the absence of a node: no vote cast, no known leader.
const None NodeID = 0

// Role is what a node is currently doing.
type Role uint8

const (
	Follower Role = iota
	// PreCandidate is asking whether an election could succeed, without
	// starting one.
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "precandidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("role(%d)", uint8(r))
}

// EntryType says who an entry is for.
type EntryType uint8

const (
	// EntryNormal carries a command for the state machine.
	EntryNormal EntryType = iota
	// EntryNoop carries nothing. A new leader writes one so that it has an
	// entry of its own term to commit.
	EntryNoop
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "normal"
	case EntryNoop:
		return "noop"
	}
	return fmt.Sprintf("entrytype(%d)", uint8(t))
}

// Entry is one slot of the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// size is the entry's approximate cost in a message, used to bound batches.
func (e Entry) size() int { return len(e.Data) + 24 }

// HardState is the part of a node's state that must survive a restart. If a
// node forgot either field it could vote twice in one term, and two leaders
// could be elected.
type HardState struct {
	Term uint64
	Vote NodeID
}

// Snapshot replaces every log entry up to and including Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MessageType names a message between nodes.
type MessageType uint8

const (
	MsgPreVote MessageType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnapshot
	maxMessageType = MsgSnapshot
)

func (t MessageType) String() string {
	switch t {
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "Append"
	case MsgAppResp:
		return "AppendResp"
	case MsgHeartbeat:
		return "Heartbeat"
	case MsgHeartbeatResp:
		return "HeartbeatResp"
	case MsgSnapshot:
		return "Snapshot"
	}
	return fmt.Sprintf("msg(%d)", uint8(t))
}

// Message is everything one node ever says to another. Which fields matter
// depends on Type.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	// Term is the sender's term, except in a pre-vote request and its granted
	// answer. There it is the term the sender would move to.
	Term uint64

	// Index and LogTerm describe a log position. In a vote request it is the
	// candidate's last entry. In an append it is the entry just before
	// Entries. In an append response it is the last entry known to match, or
	// the position that was rejected.
	Index   uint64
	LogTerm uint64

	Entries []Entry
	Commit  uint64
	Reject  bool

	// ConflictIndex and ConflictTerm tell a leader where to resume after a
	// rejected append.
	ConflictIndex uint64
	ConflictTerm  uint64

	// ReadRound numbers a leader's heartbeat rounds. Followers echo it, which
	// proves they still accepted the leader after that round began.
	ReadRound uint64

	// Snapshot is set only in a snapshot message. A follower answers it with
	// an append response, as if it had received all those entries.
	Snapshot *Snapshot
}

// Ready is the work a driver must do, in this order:
//
//  1. Write HardState (if it changed), Snapshot (if set) and Entries to disk
//     and sync them.
//  2. Send Messages.
//  3. Restore the state machine from Snapshot (if set), then apply Committed.
//  4. Answer Reads from the state machine, and fail LostReads.
//  5. Call Advance.
//
// Step 1 has to finish before step 2 starts. A message can carry a promise
// ("I voted for you", "I have that entry"), and a promise that a crash can
// erase is how a cluster loses confirmed writes.
type Ready struct {
	// HardState is the current term and vote. Write it when HardStateChanged.
	HardState        HardState
	HardStateChanged bool

	// Snapshot came from the leader because this node fell too far behind. It
	// replaces the whole durable log; Entries then follow it.
	Snapshot *Snapshot

	// Entries to append to the durable log. When the first index is not past
	// the end of the durable log, it and everything after it is replaced.
	Entries []Entry

	Messages  []Message
	Committed []Entry

	// Reads may be answered once Committed is applied.
	Reads []uint64
	// LostReads will never be confirmed, because leadership ended first.
	LostReads []uint64
}

// Empty reports whether there is nothing to do.
func (rd Ready) Empty() bool {
	return !rd.HardStateChanged && rd.Snapshot == nil && len(rd.Entries) == 0 && len(rd.Messages) == 0 &&
		len(rd.Committed) == 0 && len(rd.Reads) == 0 && len(rd.LostReads) == 0
}
