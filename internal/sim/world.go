// Package sim runs a whole cluster inside one goroutine, with a simulated
// clock, network and disks.
//
// One number, the seed, decides everything that would be left to chance on
// real machines: which message arrives first, when a server crashes, what a
// power cut leaves on disk. The same seed always gives the same run. A bug
// found once can therefore be replayed, examined and tested against for ever.
//
// The servers in here are the real ones (package replica), down to the bytes
// they write to disk. Only the clock, network and disk are replaced.
package sim

import (
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/replica"
)

// Config describes a cluster and its surroundings.
type Config struct {
	Seed  uint64
	Nodes int

	// Tick is the length of one consensus tick.
	Tick           Time
	ElectionTicks  int
	HeartbeatTicks int

	MaxEntriesPerMessage int
	MaxInflight          int
	SnapshotEvery        int
	KeepEntries          int
	SegmentBytes         int64

	Network Network
	// DiskMin and DiskMax bound how long one write to disk takes.
	DiskMin, DiskMax Time

	// ClockDrift is how much faster or slower a server's clock may run, in
	// thousandths.
	ClockDrift int

	// Bug is a mistake to switch on, to prove that it is caught.
	Bug Bug

	// ClientsOnly switches off the rules that look inside the servers.
	ClientsOnly bool

	// KeepRecords keeps the full history for printing. The trace hash covers
	// it either way.
	KeepRecords bool
	// Watch, if set, is called with every record as it happens.
	Watch func(Record)
	// LastWords, if set, is called just before a server goes down, while its
	// state can still be seen.
	LastWords func(NodeView)
}

// DefaultConfig is a five-server cluster on a fast and healthy network.
func DefaultConfig(seed uint64) Config {
	return Config{
		Seed:                 seed,
		Nodes:                5,
		Tick:                 10 * Millisecond,
		ElectionTicks:        15,
		HeartbeatTicks:       3,
		MaxEntriesPerMessage: 64,
		MaxInflight:          16,
		SnapshotEvery:        200,
		KeepEntries:          20,
		SegmentBytes:         64 << 10,
		Network:              Network{MinDelay: 1 * Millisecond, MaxDelay: 5 * Millisecond},
		DiskMin:              200,
		DiskMax:              2 * Millisecond,
	}
}

// World is one simulated cluster and its clients.
type World struct {
	cfg    Config
	now    Time
	events queue
	seq    uint64

	nodes   []*node // nodes[i] has ID i+1
	net     Network
	cut     [][]bool // cut[from][to] by node index
	flights map[uint64]*Flight
	flight  uint64

	netRand, clientRand *Rand

	rules     *rules
	violation *Violation

	hash    hasher
	records []Record
	Stats   Stats

	// history is what the clients saw. stamp orders calls and returns.
	history   []check.Op
	stamp     int64
	requestID uint64
	clients   int

	// onCrash, if set, is told about every crash.
	onCrash func(id int)
	// onMoment, if set, is told about delicate moments.
	onMoment func(m moment, id int)
}

// Stats counts what happened in a run.
type Stats struct {
	Events, Messages, Dropped           int
	Elections, Crashes, TornWrites      int
	Partitions, Snapshots, DiskFailures int
	Operations, Unknown                 int
	// SlowestRecovery is the longest time it took after the last fault until
	// every client had succeeded again.
	SlowestRecovery Time
}

// Add sums two sets of counts.
func (s *Stats) Add(o Stats) {
	s.Events += o.Events
	s.Messages += o.Messages
	s.Dropped += o.Dropped
	s.Elections += o.Elections
	s.Crashes += o.Crashes
	s.TornWrites += o.TornWrites
	s.Partitions += o.Partitions
	s.Snapshots += o.Snapshots
	s.DiskFailures += o.DiskFailures
	s.Operations += o.Operations
	s.Unknown += o.Unknown
	s.SlowestRecovery = max(s.SlowestRecovery, o.SlowestRecovery)
}

// Violation is a broken promise.
type Violation struct {
	At   Time
	Rule string
	Text string
}

func (v *Violation) Error() string { return fmt.Sprintf("%s at %v: %s", v.Rule, v.At, v.Text) }

// New creates a cluster with every server running and empty disks.
func New(cfg Config) *World {
	root := NewRand(cfg.Seed)
	w := &World{
		cfg:        cfg,
		net:        cfg.Network,
		flights:    map[uint64]*Flight{},
		netRand:    root.Fork(),
		clientRand: root.Fork(),
		rules:      newRules(cfg.Nodes),
		hash:       newHash,
	}
	w.cut = make([][]bool, cfg.Nodes)
	for i := range w.cut {
		w.cut[i] = make([]bool, cfg.Nodes)
	}
	for i := range cfg.Nodes {
		w.nodes = append(w.nodes, newNode(w, i+1, root.Fork()))
	}
	for _, n := range w.nodes {
		n.start()
	}
	return w
}

// Now returns the simulated time.
func (w *World) Now() Time { return w.now }

// Hash identifies everything that has happened so far.
func (w *World) Hash() uint64 { return uint64(w.hash) }

// Records returns the history, if Config.KeepRecords is set.
func (w *World) Records() []Record { return w.records }

// History returns every client operation that has finished or may have taken
// effect.
func (w *World) History() []check.Op { return w.history }

// Violation returns the first broken promise, or nil.
func (w *World) Violation() *Violation { return w.violation }

func (w *World) notice(m moment, id int) {
	if w.onMoment != nil {
		w.onMoment(m, id)
	}
}

func (w *World) violate(rule, format string, args ...any) {
	if w.violation == nil {
		w.violation = &Violation{At: w.now, Rule: rule, Text: fmt.Sprintf(format, args...)}
	}
}

// broken reports a violation that only an observer inside the servers can see.
func (w *World) broken(rule, format string, args ...any) {
	if !w.cfg.ClientsOnly {
		w.violate(rule, format, args...)
	}
}

// after schedules something d from now.
func (w *World) after(d Time, do func()) {
	w.seq++
	w.events.push(event{at: w.now + d, seq: w.seq, do: do})
}

// After schedules something outside the cluster, such as the next request of a
// client, d from now.
func (w *World) After(d Time, do func()) { w.after(d, do) }

// NextEvent returns the time of the next event, if there is one.
func (w *World) NextEvent() (Time, bool) {
	if len(w.events) == 0 {
		return 0, false
	}
	return w.events[0].at, true
}

// Step runs the next event. It reports false once a rule is broken, because
// nothing after that point means anything.
func (w *World) Step() bool {
	if w.violation != nil || len(w.events) == 0 {
		return false
	}
	e := w.events.pop()
	w.now = e.at
	w.Stats.Events++
	e.do()
	return w.violation == nil
}

// RunUntil runs every event up to and including the given time. Running to a
// time in one call or in many small ones gives the same result.
func (w *World) RunUntil(t Time) bool {
	for len(w.events) > 0 && w.events[0].at <= t {
		if !w.Step() {
			return false
		}
	}
	w.now = max(w.now, t)
	return w.violation == nil
}

func (w *World) record(r Record) {
	r.At = w.now
	w.hash.word(uint64(r.At))
	w.hash.word(uint64(r.Kind)<<32 | uint64(r.Node)<<16 | uint64(r.Peer))
	w.hash.word(r.A)
	w.hash.word(r.B)
	if w.cfg.KeepRecords {
		w.records = append(w.records, r)
	}
	if w.cfg.Watch != nil {
		w.cfg.Watch(r)
	}
}

// wantText reports whether anyone will read the text of records. Describing
// every message would double the running time of a seed sweep.
func (w *World) wantText() bool { return w.cfg.KeepRecords || w.cfg.Watch != nil }

// NodeView is what an outside observer can see of one server.
type NodeView struct {
	ID     int
	Up     bool
	Paused bool
	Raft   raft.Status
	// Replica gives access to the log and the state. It is nil while the
	// server is down.
	Replica *replica.Replica
}

// Node describes the server with the given ID.
func (w *World) Node(id int) NodeView {
	n := w.nodes[id-1]
	v := NodeView{ID: id, Up: n.up, Paused: w.now < n.pausedUntil}
	if n.up {
		v.Raft = n.rep.Status()
		v.Replica = n.rep
	} else {
		v.Raft = n.lastSeen
	}
	return v
}

// Leader returns the ID of the server that leads the newest term and can reach
// a majority, or zero.
func (w *World) Leader() int {
	best, term := 0, uint64(0)
	for _, n := range w.nodes {
		if !n.up {
			continue
		}
		if s := n.rep.Status(); s.Role == raft.Leader && s.Term > term && w.reach(n) >= w.majority() {
			best, term = n.id, s.Term
		}
	}
	return best
}

// Peek returns the newest value of a key that the leader knows, without asking
// anyone. It is for choosing what to do next, not for checking.
func (w *World) Peek(key string) kv.Value {
	id := w.Leader()
	if id == 0 {
		return kv.Value{}
	}
	return w.nodes[id-1].rep.Machine().Get(key)
}

// Available reports whether some server and a majority can talk to each other.
func (w *World) Available() bool {
	for _, n := range w.nodes {
		if n.up && w.reach(n) >= w.majority() {
			return true
		}
	}
	return false
}

func (w *World) majority() int { return len(w.nodes)/2 + 1 }

// reach counts the running servers that n can exchange messages with,
// including itself.
func (w *World) reach(n *node) int {
	count := 0
	for _, p := range w.nodes {
		if p.up && !w.cut[n.id-1][p.id-1] && !w.cut[p.id-1][n.id-1] {
			count++
		}
	}
	return count
}
