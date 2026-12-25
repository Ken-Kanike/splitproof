// Package node runs one server of the cluster. It gives a replica what it does
// not have itself: a clock, a disk, a network, and many callers at once.
//
// One goroutine owns the replica. It waits until there is something to do,
// takes everything that is waiting, lets the replica write all of it to disk
// with one sync, and only then sends messages and answers callers. While a sync
// is running the next batch gathers by itself. So the more callers there are,
// the more of them share one sync, and nobody waits for a timer.
//
// If the disk fails or an internal check does, the node stops at once and sends
// nothing more. It cannot know what is on the disk then, and a server that
// keeps talking could break a promise that it made earlier. Restarting it is
// safe, because recovery starts from what the disk really holds.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/replica"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

const (
	// maxUncommitted and maxUncommittedBytes limit the writes that are waiting
	// for a majority. Beyond that callers are told to come back later, which is
	// better for them than a queue that grows until the memory is full.
	maxUncommitted      = 4096
	maxUncommittedBytes = 64 << 20
	// maxPendingReads limits the reads that are waiting for a majority to
	// confirm the leader. Without a majority they wait until the leader steps
	// down, even if the caller has given up long before.
	maxPendingReads = 10_000

	// maxQueuedRequests is how many callers may wait for the node to look at
	// their request. The others wait to get into the queue.
	maxQueuedRequests = 1024
	// maxTurnRequests and maxTurnBytes limit what one sync covers, though the
	// last write or message may cross the line. The log cannot hold more than
	// 256 MiB in one record, and a turn that takes too long would delay the
	// heartbeats.
	maxTurnRequests = 1024
	maxTurnBytes    = 32 << 20

	// snapshotBytes and keepEntries bound the part of the log that stays in
	// memory. See replica.Config.
	snapshotBytes = 64 << 20
	keepEntries   = 1000
)

var (
	// ErrNotLeader means that nothing was done and that the leader should be
	// asked. The error is a *NotLeaderError.
	ErrNotLeader = replica.ErrNotLeader
	// ErrBusy means that nothing was done because too much is waiting already.
	ErrBusy = replica.ErrBusy
	// ErrLost means that the write was not applied and never will be.
	ErrLost = replica.ErrLost
	// ErrUnknown means that the write may have been applied, or may still be.
	ErrUnknown = replica.ErrUnknown
	// ErrStopped means that nothing was done because the server is stopping.
	ErrStopped = errors.New("the server is stopping")
)

// NotLeaderError is an ErrNotLeader with a hint.
type NotLeaderError struct {
	// Leader is who this server thinks is the leader, or raft.None. It may be
	// out of date.
	Leader raft.NodeID
}

func (e *NotLeaderError) Error() string {
	if e.Leader == raft.None {
		return "this server is not the leader and does not know who is"
	}
	return fmt.Sprintf("this server is not the leader, server %d is", e.Leader)
}

func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// Transport takes messages to other servers. Send must not block. It may lose
// messages, but the ones it delivers should arrive in order.
type Transport interface {
	Send([]raft.Message)
}

// Config describes a node.
type Config struct {
	ID raft.NodeID
	// Peers lists every member of the cluster, including this node.
	Peers []raft.NodeID
	// FS holds the node's files. Nothing else may use it. The caller closes it
	// after the node has stopped.
	FS        wal.FS
	Transport Transport
	Log       *slog.Logger

	// Tick is the unit of time for the two settings below.
	Tick time.Duration
	// ElectionTicks is how long a follower waits for a sign of the leader. The
	// real wait is random, between one and two times this long.
	ElectionTicks int
	// HeartbeatTicks is how often the leader gives one.
	HeartbeatTicks int
	// SnapshotEvery is how many entries are applied between snapshots.
	SnapshotEvery int
}

// Status describes a node at the end of its latest turn.
type Status struct {
	raft.Status
	Keys int
}

// Node is a running server. All methods are safe for concurrent use.
type Node struct {
	cfg      Config
	disk     *disk
	inbox    inbox
	requests chan *request
	lastID   atomic.Uint64
	waiting  waiting
	status   atomic.Pointer[Status]
	counters counters

	stopOnce sync.Once
	stop     chan struct{} // closed to ask for an end
	done     chan struct{} // closed when the node has ended
	err      error         // why, if nobody asked; may be read once done is closed

	// Only the goroutine that runs the node may touch these.
	rep    *replica.Replica
	ticker *time.Ticker
	reads  map[uint64]struct{} // reads that the replica has not answered yet
	last   raft.Status         // as of the latest observe
}

// Start recovers a node from its disk and runs it.
func Start(cfg Config) (*Node, error) {
	n := &Node{
		cfg:      cfg,
		disk:     &disk{FS: cfg.FS},
		inbox:    inbox{wake: make(chan struct{}, 1)},
		requests: make(chan *request, maxQueuedRequests),
		waiting:  waiting{byID: map[uint64]*request{}},
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		reads:    map[uint64]struct{}{},
	}
	rep, err := replica.Open(replica.Config{
		Raft: raft.Config{
			ID:                   cfg.ID,
			Peers:                cfg.Peers,
			ElectionTicks:        cfg.ElectionTicks,
			HeartbeatTicks:       cfg.HeartbeatTicks,
			MaxEntriesPerMessage: 256,
			MaxBytesPerMessage:   1 << 20,
			MaxInflight:          16,
			MaxUncommitted:       maxUncommitted,
			SnapshotRetryTicks:   4 * cfg.ElectionTicks,
			// The generator seeds itself from the operating system, so no two
			// servers wait equally long before an election.
			Rand: rand.IntN,
		},
		FS:            n.disk,
		SnapshotEvery: cfg.SnapshotEvery,
		SnapshotBytes: snapshotBytes,
		KeepEntries:   keepEntries,
	})
	if err != nil {
		return nil, err
	}
	n.rep = rep
	n.last = rep.Status()
	n.publish()
	cfg.Log.Info("recovered from disk", "term", n.last.Term, "snapshot", rep.Recovery.Snapshot, "entries", rep.Recovery.Entries)
	if torn := rep.Recovery.TornBytes; torn > 0 {
		cfg.Log.Warn("dropped the end of the log, which a crash had cut short; it was never confirmed to anyone", "bytes", torn)
	}
	n.ticker = time.NewTicker(cfg.Tick)
	go n.run()
	return n, nil
}

// Propose applies a command and returns its result and its place in the log.
//
// The error says what is known about the write. With ErrUnknown it may have
// been applied, or may still be. Any other error means that it was not applied
// and never will be.
func (n *Node) Propose(ctx context.Context, c kv.Command) (kv.Result, uint64, error) {
	if err := c.Validate(); err != nil {
		return kv.Result{}, 0, err
	}
	r, err := n.ask(ctx, &request{command: c})
	return r.Result, r.Index, err
}

// Read returns what a key holds. The answer is current: it includes every write
// that was confirmed anywhere before Read was called.
func (n *Node) Read(ctx context.Context, key string) (kv.Value, error) {
	r, err := n.ask(ctx, &request{read: true, key: key})
	return r.Value, err
}

// Receive accepts messages from other servers. It never blocks. If the node
// cannot keep up, messages are dropped, and the protocol repeats what matters.
func (n *Node) Receive(messages []raft.Message) {
	n.counters.overflow.Add(n.inbox.push(messages))
}

// Status describes the node without waiting for it, so it also works while the
// node is held up by its disk.
func (n *Node) Status() Status { return *n.status.Load() }

// Stop ends the node and waits until it has ended. Writes that are still
// waiting are answered with ErrUnknown. Nothing has to be saved: whatever was
// confirmed is on disk already.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stop) })
	<-n.done
}

// Done is closed when the node has ended, whether or not somebody asked for it.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns why the node ended by itself. It is nil while the node runs and
// after Stop.
func (n *Node) Err() error {
	select {
	case <-n.done:
		return n.err
	default:
		return nil
	}
}
