// Package replica is one complete server without the machinery around it. It
// joins the consensus core, the durable log, snapshots and the key-value
// state, and it does each step in the only safe order: write to disk, then
// send, then apply, then answer.
//
// It has no goroutines, clock or network. The real server and the simulator
// both drive this same type, so the order that the simulator tests is the
// order that the real server uses.
package replica

import (
	"errors"
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/snapshot"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

var (
	// ErrNotLeader means nothing was done and the leader should be asked.
	ErrNotLeader = raft.ErrNotLeader
	// ErrBusy means nothing was done because too much is waiting already.
	ErrBusy = raft.ErrBusy
	// ErrLost means the write was not applied and never will be, because
	// another entry was committed in its place. Trying again is safe.
	ErrLost = errors.New("the write was replaced before it was committed")
	// ErrUnknown means this server cannot tell whether the write was applied.
	ErrUnknown = errors.New("outcome unknown")
)

// Config describes one server.
type Config struct {
	// Raft holds the consensus settings. Open fills in the recovered state.
	Raft raft.Config
	// FS is where the log and snapshots live. Nothing else may use it.
	FS wal.FS
	// SnapshotEvery is how many entries are applied between snapshots.
	SnapshotEvery int
	// SnapshotBytes also makes a snapshot due once the entries applied since
	// the last one hold this many bytes, or as many as the whole state if that
	// is more. They all stay in memory until then, so with large values a
	// limit on their number alone is no limit. Zero means there is none.
	SnapshotBytes int
	// KeepEntries is how many entries before a snapshot stay in memory for
	// followers that are slightly behind. They hold at most SnapshotBytes too,
	// if that is set.
	KeepEntries int
	// SegmentBytes is the size at which the log starts a new file.
	SegmentBytes int64
	// Hooks let tests watch what happens inside.
	Hooks Hooks
	// Sabotage switches on known bugs. Only tests may set it.
	Sabotage Sabotage
}

// Sabotage switches on mistakes, to prove that the simulator catches them. See
// also raft.Sabotage.
type Sabotage struct {
	// ForgetVote drops the recorded vote at every restart.
	ForgetVote bool
	// IgnoreSessions applies every copy of a retried write.
	IgnoreSessions bool
}

// Hooks are called as things happen. Any of them may be nil.
type Hooks struct {
	Appended  func([]raft.Entry)
	Applied   func(raft.Entry)
	Installed func(raft.Snapshot)
	Snapshot  func(raft.Snapshot)
}

// Response answers one request.
type Response struct {
	ID  uint64
	Err error
	// Result is the outcome of a write, and Index its place in the log.
	Result kv.Result
	Index  uint64
	// Value is the outcome of a read.
	Value kv.Value
}

// Output is what has to leave the server after a Flush.
type Output struct {
	Messages  []raft.Message
	Responses []Response
}

// Replica is one server. It is not safe for concurrent use.
type Replica struct {
	cfg     Config
	raft    *raft.Raft
	log     *wal.WAL
	snaps   *snapshot.Store
	machine *kv.Machine

	// writes holds the requests waiting for each log index. There can be more
	// than one: this server may lead, lose its uncommitted entries, and lead
	// again. Which of them succeeded is known only once an entry is committed
	// there, because an entry that is gone here may live on elsewhere.
	writes map[uint64][]pendingWrite
	reads  map[uint64]string // key to read, by request ID
	failed error

	appliedBytes  int // size of the entries applied since the last snapshot
	snapshotBytes int // size of that snapshot

	// Recovery describes what Open found on disk.
	Recovery Recovery
}

// Recovery describes what a server found on disk when it started.
type Recovery struct {
	Snapshot  uint64 // index of the snapshot, or zero
	Entries   int    // log entries after it
	TornBytes int    // size of an unfinished last write that was dropped
}

type pendingWrite struct {
	id   uint64
	term uint64
}

// Open recovers a server from its disk, or creates a new one if the disk is
// empty.
func Open(cfg Config) (*Replica, error) {
	if cfg.SnapshotEvery <= 0 || cfg.SnapshotBytes < 0 || cfg.KeepEntries < 0 {
		return nil, errors.New("replica: SnapshotEvery must be positive, and SnapshotBytes and KeepEntries must not be negative")
	}
	snaps, err := snapshot.Open(cfg.FS)
	if err != nil {
		return nil, err
	}
	snap, _, err := snaps.Load()
	if err != nil {
		return nil, err
	}
	log, state, err := wal.Open(cfg.FS, wal.Options{SegmentBytes: cfg.SegmentBytes})
	if err != nil {
		return nil, err
	}
	entries, err := reconcile(log, state, snap)
	if err != nil {
		return nil, errors.Join(err, log.Close())
	}
	if cfg.Sabotage.ForgetVote {
		state.HardState.Vote = raft.None
	}
	machine := kv.New()
	machine.IgnoreSessions = cfg.Sabotage.IgnoreSessions
	if snap.Index > 0 {
		if err := machine.Restore(snap.Data); err != nil {
			return nil, errors.Join(err, log.Close())
		}
	}
	cfg.Raft.HardState = state.HardState
	cfg.Raft.Snapshot = snap
	cfg.Raft.Entries = entries
	core, err := raft.New(cfg.Raft)
	if err != nil {
		return nil, errors.Join(err, log.Close())
	}
	return &Replica{
		cfg:     cfg,
		raft:    core,
		log:     log,
		snaps:   snaps,
		machine: machine,
		writes:  map[uint64][]pendingWrite{},
		reads:   map[uint64]string{},

		snapshotBytes: len(snap.Data),
		Recovery:      Recovery{Snapshot: snap.Index, Entries: len(entries), TornBytes: state.Torn},
	}, nil
}

// reconcile makes the log start exactly where the snapshot ends. The two can
// disagree only if the server stopped after saving a snapshot and before
// trimming the log.
func reconcile(log *wal.WAL, state wal.State, snap raft.Snapshot) ([]raft.Entry, error) {
	at := wal.Position{Index: snap.Index, Term: snap.Term}
	if at == state.Base {
		return state.Entries, nil
	}
	if at.Index <= state.Base.Index {
		return nil, fmt.Errorf("replica: the log starts after entry %d (term %d), but the newest snapshot ends at %d (term %d): files are missing",
			state.Base.Index, state.Base.Term, at.Index, at.Term)
	}
	var rest []raft.Entry
	if n := at.Index - state.Base.Index; n <= uint64(len(state.Entries)) && state.Entries[n-1].Term == at.Term {
		rest = state.Entries[n:]
	}
	// If the log does not contain the snapshot's last entry, the snapshot came
	// from a leader and the log holds a different history. None of it may
	// follow the snapshot.
	return rest, log.Reset(at, state.HardState, rest)
}

// Close releases the log file. It does not need to save anything: whatever was
// promised is already on disk.
func (r *Replica) Close() error { return r.log.Close() }

// Tick advances logical time by one step.
func (r *Replica) Tick() { r.raft.Tick() }

// Step handles a message from another server.
func (r *Replica) Step(m raft.Message) { r.raft.Step(m) }

// Write submits a command. If it returns nil, a Response with this ID follows
// from a later Flush, once the outcome is certain. That can take as long as the
// cluster has no majority, so callers need a time limit of their own.
func (r *Replica) Write(id uint64, c kv.Command) error {
	index, term, err := r.raft.Propose(c.Encode())
	if err != nil {
		return err
	}
	r.writes[index] = append(r.writes[index], pendingWrite{id: id, term: term})
	return nil
}

// Read asks for the current value of a key. If it returns nil, a Response with
// this ID follows from a later Flush: the value, or ErrNotLeader if this server
// was replaced before it could prove that the value is current.
func (r *Replica) Read(id uint64, key string) error {
	if err := r.raft.ReadIndex(id); err != nil {
		return err
	}
	r.reads[id] = key
	return nil
}

// Status describes the consensus state.
func (r *Replica) Status() raft.Status { return r.raft.Status() }

// UncommittedBytes returns the size of the writes that this server has accepted
// and that a majority does not have yet, as far as it knows.
func (r *Replica) UncommittedBytes() int { return r.raft.UncommittedBytes() }

// Machine gives access to the key-value state. Reading it directly skips the
// leadership check, so what it returns may be out of date.
func (r *Replica) Machine() *kv.Machine { return r.machine }

// Entries returns the log entries after index that are still in memory.
func (r *Replica) Entries(after uint64) []raft.Entry { return r.raft.EntriesAfter(after) }
