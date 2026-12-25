package node

import (
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

type counters struct {
	elections metrics.Counter // times this node stood for election
	leaders   metrics.Counter // times it saw a new leader, itself included
	overflow  metrics.Counter // messages that did not fit into the inbox
	flushes   metrics.Histogram
}

// WriteMetrics adds the node's state and counters to a page.
func (n *Node) WriteMetrics(w *metrics.Writer) {
	s := n.Status()
	leading := uint64(0)
	if s.Role == raft.Leader {
		leading = 1
	}
	w.Gauge("splitproof_is_leader", "1 if this server is the leader, 0 if not.").Value(leading)
	w.Gauge("splitproof_role", "1 for the role that this server has, 0 for the others.")
	for _, r := range []raft.Role{raft.Follower, raft.PreCandidate, raft.Candidate, raft.Leader} {
		v := uint64(0)
		if r == s.Role {
			v = 1
		}
		w.Value(v, "role", r.String())
	}
	for _, g := range []struct {
		name, help string
		value      uint64
	}{
		{"splitproof_leader_id", "ID of the leader that this server follows, or 0 if it knows none.", uint64(s.Leader)},
		{"splitproof_term", "Current election term.", s.Term},
		{"splitproof_commit_index", "Last log entry known to be on a majority of servers.", s.Committed},
		{"splitproof_applied_index", "Last log entry applied to the key-value state.", s.Applied},
		{"splitproof_last_index", "Last entry in this server's log.", s.LastIndex},
		{"splitproof_snapshot_index", "Last log entry that this server's snapshot covers.", s.Snapshot},
		{"splitproof_keys", "Number of keys.", uint64(s.Keys)},
	} {
		w.Gauge(g.name, g.help).Value(g.value)
	}
	for _, c := range []struct {
		name, help string
		value      uint64
	}{
		{"splitproof_elections_total", "Elections in which this server was a candidate.", n.counters.elections.Value()},
		{"splitproof_leader_changes_total", "Times this server saw a new leader.", n.counters.leaders.Value()},
		{"splitproof_inbox_dropped_total", "Consensus messages dropped because this server could not keep up.", n.counters.overflow.Value()},
		{"splitproof_fsyncs_total", "Times this server waited for its disk to make something durable.", n.disk.syncs.Value()},
	} {
		w.Counter(c.name, c.help).Value(c.value)
	}
	w.Histogram("splitproof_flush_duration_seconds", "Time to make one batch of work durable.").Durations(&n.counters.flushes)
}
