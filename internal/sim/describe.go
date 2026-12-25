package sim

import (
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// describe summarises a message for people.
func describe(m raft.Message) string {
	s := fmt.Sprintf("%v term=%d", m.Type, m.Term)
	switch m.Type {
	case raft.MsgPreVote, raft.MsgVote:
		s += fmt.Sprintf(" last=%d/%d", m.Index, m.LogTerm)
	case raft.MsgPreVoteResp, raft.MsgVoteResp:
		if m.Reject {
			s += " NO"
		} else {
			s += " YES"
		}
	case raft.MsgApp:
		s += fmt.Sprintf(" after=%d/%d commit=%d", m.Index, m.LogTerm, m.Commit)
		if n := len(m.Entries); n > 0 {
			s += fmt.Sprintf(" entries=%d..%d", m.Entries[0].Index, m.Entries[n-1].Index)
		}
	case raft.MsgAppResp:
		if m.Reject {
			s += fmt.Sprintf(" REJECTED %d, resume at %d/%d", m.Index, m.ConflictIndex, m.ConflictTerm)
		} else {
			s += fmt.Sprintf(" has=%d", m.Index)
		}
	case raft.MsgHeartbeat:
		s += fmt.Sprintf(" commit=%d round=%d", m.Commit, m.ReadRound)
	case raft.MsgHeartbeatResp:
		s += fmt.Sprintf(" round=%d", m.ReadRound)
	case raft.MsgSnapshot:
		s += fmt.Sprintf(" up to %d/%d (%d bytes)", m.Snapshot.Index, m.Snapshot.Term, len(m.Snapshot.Data))
	}
	return s
}

func describeEntry(e raft.Entry) string {
	if e.Type == raft.EntryNoop {
		return "no-op"
	}
	c, err := kv.DecodeCommand(e.Data)
	if err != nil {
		return "unreadable"
	}
	return describeCommand(c)
}

func describeCommand(c kv.Command) string {
	var s string
	switch c.Op {
	case kv.OpPut:
		s = fmt.Sprintf("put %s=%s", c.Key, c.Value)
	case kv.OpDelete:
		s = "delete " + c.Key
	case kv.OpCompareAndSwap:
		s = fmt.Sprintf("cas %s: %s -> %s", c.Key, describeValue(c.Expect), c.Value)
	case kv.OpOpenSession:
		return "open session"
	}
	if c.Session != 0 {
		s += fmt.Sprintf(" [session %d, write %d]", c.Session, c.Seq)
	}
	return s
}

func describeOp(op check.Op) string {
	switch op.Kind {
	case check.Put:
		return fmt.Sprintf("put %s=%s", op.Key, op.Arg)
	case check.Delete:
		return "delete " + op.Key
	case check.CAS:
		return fmt.Sprintf("cas %s: %s -> %s", op.Key, describeValue(kv.Value{Exists: op.Expect.Present, Data: op.Expect.Data}), op.Arg)
	}
	return "get " + op.Key
}

func describeOutcome(op check.Op, o Outcome) string {
	s := describeOp(op) + ": "
	switch {
	case o == Refused:
		return s + "refused, nothing happened"
	case o == Unknown:
		return s + "OUTCOME UNKNOWN"
	case op.Kind == check.Get:
		return s + describeValue(kv.Value{Exists: op.Out.Present, Data: op.Out.Data})
	case op.Kind == check.CAS && !op.Swapped:
		return s + "not swapped"
	}
	return s + "ok"
}

func describeValue(v kv.Value) string {
	if !v.Exists {
		return "(missing)"
	}
	return v.Data
}
