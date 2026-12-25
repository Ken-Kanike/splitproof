package node

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/replica"
)

// run is the goroutine that owns the replica.
func (n *Node) run() {
	defer close(n.done)
	defer n.ticker.Stop()
	for {
		// The timer holds at most one tick. A node that was held up does not
		// make up for the time it missed, or it would call an election before
		// it has read the messages that are waiting for it.
		var (
			tick  bool
			first *request
		)
		select {
		case <-n.stop:
			if err := n.rep.Close(); err != nil {
				n.cfg.Log.Error("cannot close the log", "err", err)
			}
			return
		case <-n.ticker.C:
			tick = true
		case <-n.inbox.wake:
		case first = <-n.requests:
		}
		if err := n.turn(tick, first); err != nil {
			n.err = err
			n.cfg.Log.Error("stopping, because this server can no longer be trusted", "err", err)
			_ = n.rep.Close() // reports the same error again
			return
		}
	}
}

// turn handles everything that is waiting, makes it durable, and lets the
// results out.
func (n *Node) turn(tick bool, first *request) (err error) {
	defer func() {
		// The consensus code checks itself and panics when something is
		// impossible, for example when a server has lost entries that it
		// confirmed. Nothing has been sent at this point.
		if p := recover(); p != nil {
			n.cfg.Log.Error("internal check failed", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("internal check failed: %v", p)
		}
	}()

	// Messages go before the tick: a heartbeat that is already here should
	// count before the timer decides that the leader is gone.
	for _, m := range n.inbox.take(maxTurnBytes) {
		n.rep.Step(m)
		n.observe()
	}
	if !tick {
		select {
		case <-n.ticker.C:
			tick = true
		default:
		}
	}
	if tick {
		n.rep.Tick()
		n.observe()
	}
	n.takeRequests(first)

	syncs, started := n.disk.syncs.Value(), time.Now()
	out, err := n.rep.Flush()
	if err != nil {
		return err
	}
	if n.disk.syncs.Value() != syncs {
		n.counters.flushes.Observe(time.Since(started))
	}
	n.observe()
	n.publish()
	n.cfg.Transport.Send(out.Messages)
	for _, r := range out.Responses {
		n.reply(r)
	}
	return nil
}

// takeRequests starts the requests that are waiting. It leaves some of them for
// the next turn if there are too many for one.
func (n *Node) takeRequests(r *request) {
	uncommitted, size := n.rep.UncommittedBytes(), 0
	for i := 0; ; i++ {
		if r != nil {
			size += n.begin(r, maxUncommittedBytes-uncommitted-size)
		}
		if i == maxTurnRequests || size >= maxTurnBytes {
			return
		}
		select {
		case r = <-n.requests:
		default:
			return
		}
	}
}

// begin hands one request to the replica and returns how many bytes it adds to
// the log. It refuses a write that needs more bytes than there is room for.
func (n *Node) begin(r *request, room int) int {
	if !r.state.CompareAndSwap(queued, taken) {
		return 0 // the caller has left, and was told that nothing happened
	}
	size := len(r.command.Key) + len(r.command.Value) + len(r.command.Expect.Data)
	var err error
	switch {
	case r.read && len(n.reads) >= maxPendingReads, size > room:
		err = ErrBusy
	case r.read:
		if err = n.rep.Read(r.id, r.key); err == nil {
			n.reads[r.id] = struct{}{}
		}
	default:
		err = n.rep.Write(r.id, r.command)
	}
	if err != nil {
		n.reply(replica.Response{ID: r.id, Err: err})
		return 0
	}
	return size
}

// publish makes the state visible to Status.
func (n *Node) publish() {
	n.status.Store(&Status{Status: n.last, Keys: n.rep.Machine().Len()})
}

// observe notes what changed since the last call.
func (n *Node) observe() {
	s, was := n.rep.Status(), n.last
	n.last = s
	if s.Term > was.Term && s.Vote == s.ID {
		n.counters.elections.Inc()
	}
	if s.Leader == was.Leader && s.Role == was.Role {
		return
	}
	switch {
	case s.Role == raft.Leader:
		n.counters.leaders.Inc()
		n.cfg.Log.Info("this server is the leader now", "term", s.Term)
	case was.Role == raft.Leader:
		n.cfg.Log.Info("this server is no longer the leader", "term", s.Term)
	case s.Leader != raft.None && s.Leader != was.Leader:
		n.counters.leaders.Inc()
		n.cfg.Log.Info("following a new leader", "leader", s.Leader, "term", s.Term)
	case s.Leader == raft.None && was.Leader != raft.None:
		n.cfg.Log.Info("the leader is gone", "leader", was.Leader, "term", s.Term)
	}
}
