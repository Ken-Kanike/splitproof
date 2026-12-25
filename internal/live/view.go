package live

import (
	"maps"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/sim"
)

const (
	shownEntries = 12
	shownKeys    = 24
)

// State is everything the page needs to draw one moment. Times are simulated
// milliseconds.
type State struct {
	Time       float64   `json:"time"`
	Seed       uint32    `json:"seed"`
	Bug        string    `json:"bug"`   // the bug on trial, or ""
	Fixed      bool      `json:"fixed"` // the trouble for that bug, with correct code
	Nodes      []Node    `json:"nodes"`
	Messages   []Message `json:"messages"`
	Side       []int     `json:"side"`
	Loss       int       `json:"loss"`
	Delay      int       `json:"delay"`
	Traffic    bool      `json:"traffic"`
	ChaosUntil float64   `json:"chaosUntil"`
	Available  bool      `json:"available"`
	Leader     int       `json:"leader"`
	Verdict    Verdict   `json:"verdict"`
	Events     []Event   `json:"events"`
	Ops        []*Op     `json:"ops"`
	Data       []Pair    `json:"data"`
	Replay     Replay    `json:"replay"`
	Confirmed  int       `json:"confirmed"`
}

// Node is one server.
type Node struct {
	ID       int     `json:"id"`
	Up       bool    `json:"up"`
	Role     string  `json:"role"`
	Term     uint64  `json:"term"`
	Leader   uint64  `json:"leader"`
	Last     uint64  `json:"last"`
	Commit   uint64  `json:"commit"`
	Snapshot uint64  `json:"snapshot"`
	Log      []Entry `json:"log"`
	Keys     int     `json:"keys"`
}

// Entry is one entry of a server's log.
type Entry struct {
	Index     uint64 `json:"i"`
	Term      uint64 `json:"t"`
	Kind      string `json:"k"`
	Text      string `json:"s"`
	Committed bool   `json:"c"`
}

// Message is a message on its way.
type Message struct {
	ID      uint64  `json:"id"`
	From    int     `json:"from"`
	To      int     `json:"to"`
	Type    string  `json:"type"`
	Sent    float64 `json:"sent"`
	Due     float64 `json:"due"`
	Entries int     `json:"n"`
	Lost    float64 `json:"lost"` // how far it gets, or zero if it arrives
	Refusal bool    `json:"no"`
}

// Event is something worth telling the visitor.
type Event struct {
	N    int     `json:"n"`
	Time float64 `json:"time"`
	Kind string  `json:"kind"`
	Text string  `json:"text"`
}

// Pair is a stored key and its value.
type Pair struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Replay says whether a shared run is playing back. Matched is set once it has
// ended with exactly the same history as the original.
type Replay struct {
	Active  bool    `json:"active"`
	End     float64 `json:"end"`
	Matched bool    `json:"matched"`
}

// Verdict is the opinion of the checkers.
type Verdict struct {
	Status  string `json:"status"`
	Ops     int    `json:"ops"`
	Unknown int    `json:"unknown"`
	Detail  string `json:"detail"`
}

func millis(t sim.Time) float64 { return float64(t) / float64(sim.Millisecond) }

// State describes the present moment. It does not change anything.
func (c *Cluster) State() State {
	w := c.world
	s := State{
		Time:      millis(w.Now()),
		Seed:      c.seed,
		Side:      append([]int{}, c.side...),
		Loss:      max(c.loss, c.chaos.loss),
		Delay:     c.delay,
		Traffic:   c.traffic.on,
		Available: w.Available(),
		Leader:    w.Leader(),
		Verdict:   c.verdict.shown(),
		Events:    append([]Event{}, c.events...),
		Ops:       append([]*Op{}, c.ops...),
		Messages:  []Message{},
		Data:      []Pair{},
		Replay:    Replay{Matched: c.matched},
		Confirmed: c.confirmed,
	}
	if c.trial.bug != sim.NoBug {
		s.Bug, s.Fixed = c.trial.bug.String(), c.trial.fixed
	}
	if c.chaos.until > 0 {
		s.ChaosUntil = millis(c.chaos.until)
	}
	if c.replay != nil {
		s.Replay = Replay{Active: true, End: millis(c.replay.end)}
	}
	var freshest *kv.Machine
	var applied uint64
	for id := 1; id <= Servers; id++ {
		v := w.Node(id)
		s.Nodes = append(s.Nodes, c.node(v))
		if v.Up && (freshest == nil || v.Raft.Applied > applied) {
			freshest, applied = v.Replica.Machine(), v.Raft.Applied
		}
	}
	if freshest != nil {
		for _, k := range freshest.Keys() {
			if len(s.Data) == shownKeys {
				break
			}
			s.Data = append(s.Data, Pair{k, freshest.Get(k).Data})
		}
	}
	for _, f := range w.Flights() {
		s.Messages = append(s.Messages, Message{ID: f.ID, From: f.From, To: f.To, Type: f.Type.String(),
			Sent: millis(f.Sent), Due: millis(f.Due), Entries: f.Entries, Lost: float64(f.Lost) / 1000, Refusal: f.Reject})
	}
	return s
}

func (c *Cluster) node(v sim.NodeView) Node {
	if v.Up {
		return describeNode(v)
	}
	n := c.views[v.ID-1]
	n.Up, n.Role, n.Leader = false, "follower", 0
	return n
}

func describeNode(v sim.NodeView) Node {
	r := v.Raft
	n := Node{ID: v.ID, Up: true, Role: r.Role.String(), Term: r.Term, Leader: uint64(r.Leader), Last: r.LastIndex,
		Commit: r.Committed, Snapshot: r.Snapshot, Keys: v.Replica.Machine().Len(), Log: []Entry{}}
	from := uint64(0)
	if r.LastIndex > shownEntries {
		from = r.LastIndex - shownEntries
	}
	// After a snapshot, fewer entries may be left than there is room for.
	for ; from < r.LastIndex && len(n.Log) == 0; from++ {
		for _, e := range v.Replica.Entries(from) {
			n.Log = append(n.Log, describeEntry(e, r.Committed))
		}
	}
	return n
}

func describeEntry(e raft.Entry, committed uint64) Entry {
	out := Entry{Index: e.Index, Term: e.Term, Kind: "noop", Committed: e.Index <= committed}
	if e.Type == raft.EntryNoop {
		return out
	}
	cmd, err := kv.DecodeCommand(e.Data)
	if err != nil {
		return out
	}
	out.Kind = cmd.Op.String()
	switch cmd.Op {
	case kv.OpPut, kv.OpCompareAndSwap:
		out.Text = cmd.Key + " = " + cmd.Value
	case kv.OpDelete:
		out.Text = "delete " + cmd.Key
	}
	return out
}

// verdict checks what the clients saw while the run goes on.
type verdict struct {
	keys    map[string][]check.Op // finished operations by key
	changed map[string]bool       // keys with operations not yet checked
	ops     int
	unknown int
	detail  string
	broken  bool
	// undecided is set when a check ran out of steps. Claiming consistency
	// would be wrong then.
	undecided bool
}

func newVerdict() verdict {
	return verdict{keys: map[string][]check.Op{}, changed: map[string]bool{}}
}

func (v *verdict) add(op check.Op) {
	v.keys[op.Key] = append(v.keys[op.Key], op)
	v.changed[op.Key] = true
	v.ops++
	if op.Unknown {
		v.unknown++
	}
}

// update checks every key that has new results. It only watches, so it has no
// influence on the run.
func (v *verdict) update(c *Cluster) {
	if v.broken {
		return
	}
	if bad := c.world.Violation(); bad != nil {
		v.broken, v.detail = true, bad.Error()+"."
		return
	}
	if len(v.changed) == 0 {
		return
	}
	// A write can be visible before its client has an answer.
	pending := map[string][]check.Op{}
	for _, cl := range slices.Concat(c.visitor, c.traffic.clients) {
		if op, ok := cl.Pending(); ok {
			pending[op.Key] = append(pending[op.Key], op)
		}
	}
	v.undecided = false
	for _, key := range slices.Sorted(maps.Keys(v.changed)) {
		r := check.CheckKey(slices.Concat(v.keys[key], pending[key]), 0)
		switch r.Verdict {
		case check.Violation:
			v.broken = true
			v.detail = "No order of the requests for key “" + key + "” explains every answer."
			return
		case check.Inconclusive:
			v.undecided = true // try again when the key changes
		}
	}
	clear(v.changed)
}

func (v *verdict) shown() Verdict {
	out := Verdict{Status: "consistent", Ops: v.ops, Unknown: v.unknown, Detail: v.detail}
	switch {
	case v.broken:
		out.Status = "violation"
	case v.undecided:
		out.Status = "checking"
	}
	return out
}
