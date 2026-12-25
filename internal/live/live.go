// Package live is the cluster behind the web page: a simulated cluster that a
// visitor can disturb while it runs.
//
// It adds three things to package sim. It turns what a visitor does into
// actions and records them, so that a run can be shared and replayed exactly.
// It sends requests, both the visitor's and automatic ones. And it describes
// the state in a form that is easy to draw.
//
// The package does not know that it runs in a browser. That keeps it testable
// with ordinary Go tests; cmd/wasm only connects it to JavaScript.
package live

import (
	"fmt"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/sim"
)

// Servers is the size of the cluster on the page.
const Servers = 5

const (
	defaultDelay  = 300 // milliseconds, one way
	chaosDuration = 30 * sim.Second

	keptEvents = 40
	keptOps    = 12
	// waitingLimit bounds how many of the visitor's requests may be open.
	waitingLimit = 8
)

// config slows everything down to a speed at which people can follow. The
// ratios are what matters to the algorithm: a heartbeat arrives several times
// before anyone loses patience.
func config(seed uint32) sim.Config {
	c := sim.DefaultConfig(uint64(seed))
	c.Nodes = Servers
	c.Tick = 50 * sim.Millisecond
	c.HeartbeatTicks = 16 // 0.8 s
	c.ElectionTicks = 50  // 2.5 s to 5 s
	c.MaxEntriesPerMessage = 8
	c.MaxInflight = 8
	c.SnapshotEvery = 100
	c.KeepEntries = 25
	c.DiskMin, c.DiskMax = 5*sim.Millisecond, 20*sim.Millisecond
	c.Network = network(defaultDelay, 0)
	return c
}

// network returns settings for an average one-way delay in milliseconds and a
// loss in percent.
func network(delay, loss int) sim.Network {
	d := sim.Time(delay) * sim.Millisecond
	return sim.Network{MinDelay: d * 7 / 10, MaxDelay: d * 13 / 10, Loss: loss * 10}
}

// Cluster is one run.
type Cluster struct {
	seed  uint32
	trial trial
	world *sim.World
	// remainder is the part of a microsecond that Advance was asked for and
	// could not yet give, because simulated time is a whole number.
	remainder float64

	record recording
	replay *recording // set while a shared run plays back
	// played is the number of replayed actions carried out so far, and
	// matched says whether a finished replay ended exactly like the original.
	played  int
	matched bool

	delay, loss int
	side        []int

	traffic *traffic
	chaos   *chaos
	visitor []*sim.Client

	verdict verdict
	views   [Servers]Node // what each server held when it last went down

	events    []Event
	lastEvent int
	ops       []*Op
	lastOp    int
	confirmed int
	stepText  string
}

// trial names a known bug and the trouble that goes with it. With fixed set,
// the trouble is the same and the code is correct, for comparison.
type trial struct {
	bug   sim.Bug
	fixed bool
}

// Breakable lists the bugs that show within a minute or two at the speed of
// the page. The other known bugs need thousands of runs, see package sim.
var Breakable = []sim.Bug{sim.IgnoreSessions, sim.ReadWithoutProof, sim.AnswerBeforeSync}

// New starts a fresh cluster.
func New(seed uint32) *Cluster { return newCluster(seed, trial{}) }

// NewTrial starts a cluster whose servers have a known bug, so that a visitor
// can watch the checkers find it. With fixed set the servers are correct, and
// everything that is done to them stays the same.
func NewTrial(seed uint32, bug string, fixed bool) (*Cluster, error) {
	b, err := sim.ParseBug(bug)
	if err != nil || !slices.Contains(Breakable, b) {
		return nil, refusef("There is no bug called %q here.", bug)
	}
	return newCluster(seed, trial{b, fixed}), nil
}

func newCluster(seed uint32, tr trial) *Cluster {
	c := &Cluster{seed: seed, delay: defaultDelay, trial: tr, record: recording{seed: seed, trial: tr}}
	cfg := config(seed)
	cfg.Watch = c.watch
	if !tr.fixed {
		cfg.Bug = tr.bug
	}
	if tr.bug == sim.AnswerBeforeSync {
		// A slow disk leaves more time between the answer and the sync.
		cfg.DiskMin, cfg.DiskMax = 1000*sim.Millisecond, 1300*sim.Millisecond
	}
	cfg.LastWords = func(v sim.NodeView) { c.views[v.ID-1] = describeNode(v) }
	c.world = sim.New(cfg)
	// These choices must not depend on how the servers use their randomness.
	rand := sim.NewRand(uint64(seed) ^ 0x6c697665)
	c.traffic = newTraffic(c, rand.Fork())
	c.chaos = &chaos{c: c, rand: rand.Fork()}
	c.verdict = newVerdict()
	return c
}

// Load starts a replay of a shared run. The recorded actions happen by
// themselves as time advances.
func Load(text string) (*Cluster, error) {
	r, err := decodeRecording(text)
	if err != nil {
		return nil, err
	}
	c := newCluster(r.seed, r.trial)
	c.replay = &r
	c.runReplay(0)
	return c, nil
}

// Advance moves simulated time forward by a number of milliseconds.
func (c *Cluster) Advance(ms float64) {
	if !(ms > 0) { // also catches NaN
		return
	}
	micros := min(ms, 1e8)*1000 + c.remainder
	whole := sim.Time(micros)
	c.remainder = micros - float64(whole)
	c.runUntil(c.world.Now() + whole)
}

func (c *Cluster) runUntil(t sim.Time) {
	if c.replay != nil {
		c.runReplay(t)
	}
	c.world.RunUntil(t)
	c.verdict.update(c)
}

// runReplay carries out every recorded action up to time t, each at the very
// moment it happened in the original run.
func (c *Cluster) runReplay(t sim.Time) {
	r := c.replay
	for c.played < len(r.actions) && r.actions[c.played].at <= t {
		a := r.actions[c.played]
		c.played++
		c.world.RunUntil(a.at)
		// An action that was possible then is possible now. If this version
		// disagrees, the hash at the end will tell.
		_ = c.perform(a.action)
	}
	if t >= r.end {
		c.world.RunUntil(r.end)
		c.matched = uint32(c.world.Hash()) == r.hash
		// From here on the visitor is in charge. What they add continues the
		// recording that was played.
		c.record.actions = r.actions[:len(r.actions):len(r.actions)]
		c.replay = nil
	}
}

// Step jumps to the next thing worth looking at and describes it.
func (c *Cluster) Step() string {
	c.stepText = ""
	for range 10_000 {
		if c.stepText != "" || c.world.Violation() != nil {
			break
		}
		at, ok := c.world.NextEvent()
		if !ok {
			break
		}
		// Everything that happens at the same instant belongs together. An
		// action in the middle of it could not be replayed.
		c.runUntil(at)
	}
	return c.stepText
}

// refusal is an error that the page shows as it is.
type refusal string

func (r refusal) Error() string { return string(r) }

func refusef(format string, args ...any) error { return refusal(fmt.Sprintf(format, args...)) }

// Action is something a visitor did.
type Action struct {
	Type    string `json:"type"`
	Node    int    `json:"node"`
	Side    []int  `json:"side"`
	Key     string `json:"key"`
	Value   string `json:"value"`
	On      bool   `json:"on"`
	Percent int    `json:"percent"`
	Ms      int    `json:"ms"`
}

// Act carries out an action now and records it.
func (c *Cluster) Act(a Action) error {
	if c.replay != nil {
		return refusal("A replay is running.")
	}
	if err := a.validate(); err != nil {
		return err
	}
	if err := c.perform(a); err != nil {
		return err
	}
	c.record.add(c.world.Now(), a)
	return nil
}

// Share returns the run so far as text for a link.
func (c *Cluster) Share() (string, error) {
	if c.replay != nil {
		return c.replay.encode(), nil
	}
	c.record.end = c.world.Now()
	c.record.hash = uint32(c.world.Hash())
	if err := c.record.check(); err != nil {
		return "", refusal("This run is too long for a link. Start a new cluster and share that one.")
	}
	return c.record.encode(), nil
}

func (a Action) validate() error {
	switch a.Type {
	case "crash", "restart":
		if a.Node < 1 || a.Node > Servers {
			return refusal("There is no such server.")
		}
	case "partition":
		seen := map[int]bool{}
		for _, id := range a.Side {
			if id < 1 || id > Servers || seen[id] {
				return refusal("There is no such server.")
			}
			seen[id] = true
		}
		if len(a.Side) == 0 || len(a.Side) == Servers {
			return refusal("Put at least one server on each side.")
		}
	case "put", "get", "delete":
		if a.Key == "" {
			return refusal("Type a key first.")
		}
		if len(a.Key) > maxText || len(a.Value) > maxText {
			return refusal("That is too long for this page.")
		}
	case "loss":
		if a.Percent < 0 || a.Percent > 50 {
			return refusal("The loss must be between 0% and 50%.")
		}
	case "delay":
		if a.Ms < 50 || a.Ms > 1000 {
			return refusal("The delay must be between 50 ms and 1000 ms.")
		}
	case "heal", "traffic", "chaos", "calm":
	default:
		return refusef("Unknown action %q.", a.Type)
	}
	return nil
}

func (c *Cluster) perform(a Action) error {
	w := c.world
	switch a.Type {
	case "crash":
		if !w.Node(a.Node).Up {
			return refusef("Server %d is down already.", a.Node)
		}
		w.Crash(a.Node)
	case "restart":
		if w.Node(a.Node).Up {
			return refusef("Server %d is running already.", a.Node)
		}
		w.Restart(a.Node)
	case "partition":
		c.partition(a.Side)
	case "heal":
		c.heal()
	case "loss":
		c.loss = a.Percent
		c.setNetwork()
	case "delay":
		c.delay = a.Ms
		c.setNetwork()
	case "traffic":
		c.traffic.set(a.On)
	case "chaos":
		c.chaos.start()
	case "calm":
		c.chaos.stop()
		c.repair()
	case "put", "get", "delete":
		return c.request(a)
	}
	return nil
}

func (c *Cluster) partition(side []int) {
	c.side = slices.Sorted(slices.Values(side))
	c.world.Partition(c.side)
}

func (c *Cluster) heal() {
	if len(c.side) > 0 {
		c.side = nil
		c.world.Heal()
	}
}

// repair brings everything back: every server runs and the network is whole.
func (c *Cluster) repair() {
	c.heal()
	for id := 1; id <= Servers; id++ {
		if !c.world.Node(id).Up {
			c.world.Restart(id)
		}
	}
}

func (c *Cluster) setNetwork() {
	c.world.SetNetwork(network(c.delay, max(c.loss, c.chaos.loss)))
	for _, cl := range slices.Concat(c.visitor, c.traffic.clients) {
		cl.Timeout, cl.GiveUp = c.patience()
	}
}

// patience is how long clients wait for one answer and for one operation. A
// write takes four trips over the network, so it has to grow with the delay.
func (c *Cluster) patience() (timeout, giveUp sim.Time) {
	timeout = 700*sim.Millisecond + 6*sim.Time(c.delay)*sim.Millisecond
	if c.trial.bug == sim.IgnoreSessions {
		// Stubborn clients outlive an election, and then they notice more.
		return timeout, 12 * timeout
	}
	return timeout, 5 * timeout
}

// request sends one of the visitor's own requests.
func (c *Cluster) request(a Action) error {
	var free *sim.Client
	for _, cl := range c.visitor {
		if !cl.Busy() {
			free = cl
			break
		}
	}
	if free == nil {
		if len(c.visitor) == waitingLimit {
			return refusal("Too many of your requests are still waiting for an answer.")
		}
		timeout, giveUp := c.patience()
		free = c.world.NewClient(true, timeout, giveUp)
		c.visitor = append(c.visitor, free)
	}
	op := check.Op{Key: a.Key, Arg: a.Value}
	switch a.Type {
	case "put":
		op.Kind = check.Put
	case "delete":
		op.Kind = check.Delete
	}
	c.send(free, op, "you", nil)
	return nil
}

// Op is a request as the page shows it.
type Op struct {
	N      int    `json:"n"`
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	Status string `json:"status"`
	Result string `json:"result"`
	By     string `json:"by"`
}

func (c *Cluster) send(cl *sim.Client, op check.Op, by string, done func()) {
	c.lastOp++
	shown := &Op{N: c.lastOp, Kind: kindName(op.Kind), Key: op.Key, Value: op.Arg, Status: "pending", By: by}
	c.ops = append(c.ops, shown)
	if len(c.ops) > keptOps {
		c.ops = c.ops[1:]
	}
	cl.Do(op, func(op check.Op, how sim.Outcome) {
		switch how {
		case sim.Done:
			shown.Status = "ok"
			if op.Kind == check.Put || op.Kind == check.Delete || op.Swapped {
				c.confirmed++
			}
		case sim.Refused:
			shown.Status = "refused"
		case sim.Unknown:
			shown.Status = "unknown"
		}
		if op.Out.Present {
			shown.Result = op.Out.Data
		}
		if op.Kind == check.CAS && how == sim.Done && !op.Swapped {
			shown.Result = "not changed, it held something else"
		}
		if how != sim.Refused {
			c.verdict.add(op)
		}
		if done != nil {
			done()
		}
	})
}

func kindName(k check.Kind) string {
	switch k {
	case check.Put:
		return "put"
	case check.Delete:
		return "delete"
	case check.CAS:
		return "cas"
	}
	return "get"
}

// watch turns records into the page's list of events.
func (c *Cluster) watch(r sim.Record) {
	switch r.Kind {
	case sim.BecameLeader:
		c.event("leader", "Server %d became leader for term %d", r.Node, r.A)
	case sim.BecameCandidate:
		c.event("election", "Server %d asks for votes in term %d", r.Node, r.A)
	case sim.SteppedDown:
		c.event("election", "Server %d is no longer the leader", r.Node)
	case sim.Crashed:
		c.event("crash", "Server %d crashed", r.Node)
	case sim.Restarted:
		c.event("restart", "Server %d is back, with %d entries on its disk", r.Node, r.A)
	case sim.Installed:
		c.event("info", "Server %d was too far behind and received a full copy up to entry %d", r.Node, r.A)
	case sim.Paused:
		c.event("crash", "Server %d freezes for %d seconds and does not notice", r.Node, sim.Time(r.A)/sim.Second)
	case sim.LinkCut:
		c.event("network", "The network was cut: servers %s on one side, %s on the other", names(c.side), names(others(c.side)))
	case sim.LinkHealed:
		c.event("network", "The network is whole again")
	case sim.Committed:
		if c.chaos.ambush {
			c.chaos.spring(r.A)
		}
		c.stepText = fmt.Sprintf("Entry %d is on a majority and therefore safe", r.A)
	case sim.Delivered:
		c.stepText = describeDelivery(r.Flight)
	case sim.Dropped:
		c.stepText = fmt.Sprintf("A message from server %d to server %d is lost", r.Node, r.Peer)
	}
}

func (c *Cluster) event(kind, format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	c.stepText = text
	c.lastEvent++
	c.events = append(c.events, Event{N: c.lastEvent, Time: millis(c.world.Now()), Kind: kind, Text: text})
	if len(c.events) > keptEvents {
		c.events = c.events[1:]
	}
}

func describeDelivery(f *sim.Flight) string {
	from, to := f.From, f.To
	switch f.Type {
	case raft.MsgPreVote:
		return fmt.Sprintf("Server %d asks server %d whether it could win an election", from, to)
	case raft.MsgPreVoteResp, raft.MsgVoteResp:
		answer := "yes"
		if f.Reject {
			answer = "no"
		}
		if f.Type == raft.MsgPreVoteResp {
			return fmt.Sprintf("Server %d hears from server %d: %s, you could win", to, from, answer)
		}
		return fmt.Sprintf("Server %d hears from server %d: %s to its request for a vote", to, from, answer)
	case raft.MsgVote:
		return fmt.Sprintf("Server %d asks server %d for its vote", from, to)
	case raft.MsgApp:
		switch f.Entries {
		case 0:
			return fmt.Sprintf("Server %d tells server %d what is confirmed by now", from, to)
		case 1:
			return fmt.Sprintf("Server %d receives an entry from server %d", to, from)
		}
		return fmt.Sprintf("Server %d receives %d entries from server %d", to, f.Entries, from)
	case raft.MsgAppResp:
		if f.Reject {
			return fmt.Sprintf("Server %d says that the entries from server %d do not fit its log", from, to)
		}
		return fmt.Sprintf("Server %d confirms to server %d what it has saved", from, to)
	case raft.MsgHeartbeat:
		return fmt.Sprintf("Server %d hears that leader %d is alive", to, from)
	case raft.MsgHeartbeatResp:
		return fmt.Sprintf("Server %d hears that server %d still follows it", to, from)
	case raft.MsgSnapshot:
		return fmt.Sprintf("Server %d receives a full copy of the data from server %d", to, from)
	}
	return ""
}

func others(side []int) []int {
	var rest []int
	for id := 1; id <= Servers; id++ {
		if !slices.Contains(side, id) {
			rest = append(rest, id)
		}
	}
	return rest
}

// names lists servers the way people write them: "1, 2 and 5".
func names(ids []int) string {
	s := ""
	for i, id := range ids {
		switch {
		case i == 0:
		case i == len(ids)-1:
			s += " and "
		default:
			s += ", "
		}
		s += fmt.Sprint(id)
	}
	return s
}
