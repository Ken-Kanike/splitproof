package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/replica"
)

// request is one call that waits for the node.
type request struct {
	id      uint64
	read    bool
	key     string
	command kv.Command

	// state settles the race between a caller that runs out of time and the
	// node that picks the request up. Whoever changes it first wins. A caller
	// that wins knows for certain that nothing happened.
	state  atomic.Uint32
	answer chan answer // has room for one, so the node never waits for a caller
}

const (
	queued uint32 = iota
	taken
	withdrawn
)

type answer struct {
	replica.Response
	err error
}

// waiting holds the requests whose callers still want an answer. Callers remove
// themselves when they leave. An answer that comes later finds nobody, and is
// dropped.
type waiting struct {
	mu   sync.Mutex
	byID map[uint64]*request
}

func (w *waiting) add(r *request) {
	w.mu.Lock()
	w.byID[r.id] = r
	w.mu.Unlock()
}

// remove returns the request with this ID, or nil if its caller has left.
func (w *waiting) remove(id uint64) *request {
	w.mu.Lock()
	r := w.byID[id]
	delete(w.byID, id)
	w.mu.Unlock()
	return r
}

// ask hands a request to the node and waits for the answer.
func (n *Node) ask(ctx context.Context, r *request) (replica.Response, error) {
	r.id = n.lastID.Add(1)
	r.answer = make(chan answer, 1)
	n.waiting.add(r)
	defer n.waiting.remove(r.id)

	select {
	case n.requests <- r:
	case <-ctx.Done():
		return replica.Response{}, tooLate(ctx)
	case <-n.done:
		return replica.Response{}, ErrStopped
	}

	stopped := false
	select {
	case a := <-r.answer:
		return a.Response, a.err
	case <-ctx.Done():
	case <-n.done:
		stopped = true
	}
	// The answer may have come at the same moment, and it says more.
	select {
	case a := <-r.answer:
		return a.Response, a.err
	default:
	}
	untouched := r.state.CompareAndSwap(queued, withdrawn)
	switch {
	case stopped && (untouched || r.read):
		return replica.Response{}, ErrStopped
	case untouched:
		return replica.Response{}, tooLate(ctx)
	case r.read:
		return replica.Response{}, ctx.Err()
	case stopped:
		return replica.Response{}, fmt.Errorf("%w: the server stopped before the write was confirmed", ErrUnknown)
	}
	return replica.Response{}, fmt.Errorf("%w: %w", ErrUnknown, ctx.Err())
}

// tooLate is the error for a request that the node never looked at. For the
// caller that is the same as being turned away: nothing was done.
func tooLate(ctx context.Context) error {
	return fmt.Errorf("%w: %w", ErrBusy, ctx.Err())
}

// reply answers a caller who is still there.
func (n *Node) reply(resp replica.Response) {
	delete(n.reads, resp.ID)
	r := n.waiting.remove(resp.ID)
	if r == nil {
		return
	}
	err := resp.Err
	if errors.Is(err, ErrNotLeader) {
		err = &NotLeaderError{Leader: n.last.Leader}
	}
	r.answer <- answer{Response: resp, err: err}
}
