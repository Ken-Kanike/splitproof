package raft

import (
	"errors"
	"fmt"
	"slices"
)

// Config describes one node and the state it recovered from disk.
type Config struct {
	ID NodeID
	// Peers lists every member of the cluster, including this node.
	Peers []NodeID

	// ElectionTicks is the shortest time, in ticks, that a follower waits
	// without hearing from a leader before it stands for election. The actual
	// wait is random, between one and two times this value.
	ElectionTicks int
	// HeartbeatTicks is how often a leader proves it is alive.
	HeartbeatTicks int

	// MaxEntriesPerMessage and MaxBytesPerMessage bound one append.
	MaxEntriesPerMessage int
	MaxBytesPerMessage   int
	// MaxInflight bounds how many appends to one follower may be waiting for
	// an answer.
	MaxInflight int
	// MaxUncommitted bounds how many entries a leader accepts beyond the last
	// committed one.
	MaxUncommitted int
	// SnapshotRetryTicks is how long a leader waits for a follower to confirm
	// a snapshot before sending it again.
	SnapshotRetryTicks int

	// Rand returns a number in [0, n). It is passed in so that a simulation
	// can make every "random" decision repeatable.
	Rand func(n int) int

	// Sabotage switches on known bugs. Only tests may set it.
	Sabotage Sabotage

	// State recovered from disk. Entries follow Snapshot, or start at index 1
	// if there is none.
	HardState HardState
	Snapshot  Snapshot
	Entries   []Entry
}

func (c *Config) validate() error {
	switch {
	case c.ID == None:
		return errors.New("raft: node ID must not be zero")
	case !slices.Contains(c.Peers, c.ID):
		return fmt.Errorf("raft: node %d is not in its own peer list", c.ID)
	case slices.Contains(c.Peers, None):
		return errors.New("raft: peer ID must not be zero")
	case c.HeartbeatTicks <= 0:
		return errors.New("raft: HeartbeatTicks must be positive")
	case c.ElectionTicks <= c.HeartbeatTicks:
		return errors.New("raft: ElectionTicks must be greater than HeartbeatTicks")
	case c.MaxEntriesPerMessage <= 0 || c.MaxBytesPerMessage <= 0 || c.MaxInflight <= 0 || c.MaxUncommitted <= 0 || c.SnapshotRetryTicks <= 0:
		return errors.New("raft: limits must be positive")
	case c.Rand == nil:
		return errors.New("raft: Rand is required")
	}
	return nil
}

// Raft is one node's consensus state. It is not safe for concurrent use.
type Raft struct {
	cfg   Config
	id    NodeID
	peers []NodeID // sorted, including this node

	role Role
	term uint64
	vote NodeID
	lead NodeID
	log  raftLog
	// snapshot is the latest one on disk, kept to bring lagging followers up
	// to date.
	snapshot Snapshot

	// elapsed counts ticks since the last majority check (leader) or the last
	// sign of a leader (everyone else).
	elapsed         int
	electionTimeout int
	votes           map[NodeID]bool // answers received in the current election

	// Leader only.
	progress       map[NodeID]*progress
	sinceHeartbeat int
	ticks          uint64 // since this node started
	commitMoved    bool   // followers have not been told the latest commit index
	firstOfTerm    uint64 // index of the no-op that opened this term
	reads          []pendingRead
	readRound      uint64   // latest heartbeat round
	scratch        []uint64 // reused when finding what a majority agrees on

	lostReads []uint64
	install   *Snapshot // received but not yet handed to the driver

	// persisted is the hard state last confirmed to be on disk.
	persisted HardState
	outbox    []Message
	// inHand is the Ready the driver is working on, or nil.
	inHand *Ready
}

// New creates a node as a follower with the state recovered from disk.
func New(cfg Config) (*Raft, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	if len(slices.Compact(slices.Clone(peers))) != len(peers) {
		return nil, errors.New("raft: duplicate peer ID")
	}
	r := &Raft{
		cfg:       cfg,
		id:        cfg.ID,
		peers:     peers,
		term:      cfg.HardState.Term,
		vote:      cfg.HardState.Vote,
		persisted: cfg.HardState,
		snapshot:  cfg.Snapshot,
	}
	if cfg.Snapshot.Term > r.term {
		return nil, fmt.Errorf("raft: recovered snapshot has impossible term %d", cfg.Snapshot.Term)
	}
	r.log.reset(cfg.Snapshot.Index, cfg.Snapshot.Term)
	for _, e := range cfg.Entries {
		if want := r.log.lastIndex() + 1; e.Index != want {
			return nil, fmt.Errorf("raft: recovered entry %d has index %d", want, e.Index)
		}
		if e.Term > r.term || e.Term < r.log.lastTerm() {
			return nil, fmt.Errorf("raft: recovered entry %d has impossible term %d", e.Index, e.Term)
		}
		r.log.append(e)
	}
	r.log.stable = r.log.lastIndex()
	r.resetElectionTimer()
	return r, nil
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

// HardState returns the current term and vote.
func (r *Raft) HardState() HardState { return HardState{Term: r.term, Vote: r.vote} }

// Ready returns the work the driver must do now. The caller must finish it and
// call Advance before it calls anything else.
func (r *Raft) Ready() Ready {
	r.mustBeIdle("Ready")
	r.flush()
	var reads []uint64
	if r.role == Leader {
		reads = r.confirmedReads()
	}
	rd := Ready{
		HardState:        r.HardState(),
		HardStateChanged: r.HardState() != r.persisted,
		Snapshot:         r.install,
		Entries:          r.log.unstable(),
		Messages:         r.outbox,
		Committed:        r.log.unapplied(),
		Reads:            reads,
		LostReads:        r.lostReads,
	}
	if rd.Empty() {
		return rd
	}
	r.outbox = nil
	r.lostReads = nil
	r.install = nil
	r.inHand = &rd
	return rd
}

// Advance confirms that the work from the last Ready is done.
func (r *Raft) Advance() {
	rd := r.inHand
	if rd == nil {
		return
	}
	r.inHand = nil
	r.persisted = rd.HardState
	if n := len(rd.Entries); n > 0 {
		r.log.stable = rd.Entries[n-1].Index
		if r.role == Leader {
			// The leader's own copy counts towards the majority only now that
			// it is on disk.
			r.progress[r.id].match = r.log.stable
			r.maybeCommit()
		}
	}
	if n := len(rd.Committed); n > 0 {
		r.log.applied = rd.Committed[n-1].Index
	}
}

// mustBeIdle catches drivers that change the node while its last Ready is
// still being worked on, which would break the persist-before-send rule.
func (r *Raft) mustBeIdle(what string) {
	if r.inHand != nil {
		panic("raft: " + what + " called between Ready and Advance")
	}
}

// Status is a snapshot of a node for display and metrics.
type Status struct {
	ID        NodeID
	Role      Role
	Term      uint64
	Vote      NodeID
	Leader    NodeID
	LastIndex uint64
	Committed uint64
	Applied   uint64
	Snapshot  uint64 // last index covered by this node's snapshot
}

// Status describes the node's current state.
func (r *Raft) Status() Status {
	return Status{
		ID:        r.id,
		Role:      r.role,
		Term:      r.term,
		Vote:      r.vote,
		Leader:    r.lead,
		LastIndex: r.log.lastIndex(),
		Committed: r.log.committed,
		Applied:   r.log.applied,
		Snapshot:  r.snapshot.Index,
	}
}
