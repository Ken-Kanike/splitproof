package sim

import (
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/replica"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
)

// node is one simulated machine: a disk that outlives crashes, and a server
// process that does not.
type node struct {
	w    *World
	id   int
	rand *Rand
	disk *simdisk.Disk

	up   bool
	rep  *replica.Replica
	life int // counts restarts, so that events from an earlier life are ignored

	// The process handles everything that arrived while it was busy in one
	// batch, like the real server does.
	inbox       []func()
	busy        bool
	tickDue     bool
	pausedUntil Time
	slowness    int // disk writes take this many times longer
	tickEvery   Time

	waiting  map[uint64]func(reply)
	lastSeen raft.Status
}

// reply is a server's answer to a client.
type reply struct {
	replica.Response
	leader int // the server's best guess, or zero
}

func newNode(w *World, id int, r *Rand) *node {
	n := &node{w: w, id: id, rand: r, slowness: 1}
	n.disk = simdisk.New(r.Fork().Intn)
	drift := 0
	if d := w.cfg.ClockDrift; d > 0 {
		drift = r.Intn(2*d+1) - d
	}
	n.tickEvery = w.cfg.Tick * Time(1000+drift) / 1000
	return n
}

// start boots the process from whatever is on the disk.
func (n *node) start() {
	n.life++
	n.up = true
	n.busy, n.tickDue, n.inbox = false, false, nil
	n.waiting = map[uint64]func(reply){}

	n.pausedUntil = 0

	peers := make([]raft.NodeID, n.w.cfg.Nodes)
	for i := range peers {
		peers[i] = raft.NodeID(i + 1)
	}
	id := n.id
	rep, err := replica.Open(replica.Config{
		Raft: raft.Config{
			ID:                   raft.NodeID(n.id),
			Peers:                peers,
			ElectionTicks:        n.w.cfg.ElectionTicks,
			HeartbeatTicks:       n.w.cfg.HeartbeatTicks,
			MaxEntriesPerMessage: n.w.cfg.MaxEntriesPerMessage,
			MaxBytesPerMessage:   1 << 20,
			MaxInflight:          n.w.cfg.MaxInflight,
			MaxUncommitted:       1000,
			SnapshotRetryTicks:   4 * n.w.cfg.ElectionTicks,
			Rand:                 n.rand.Intn,
			Sabotage: raft.Sabotage{
				CommitOldTerms:   n.w.cfg.Bug == CommitOldTerms,
				ReadWithoutProof: n.w.cfg.Bug == ReadWithoutProof,
			},
		},
		Sabotage: replica.Sabotage{
			ForgetVote:     n.w.cfg.Bug == ForgetVote,
			IgnoreSessions: n.w.cfg.Bug == IgnoreSessions,
		},
		FS:            n.disk,
		SnapshotEvery: n.w.cfg.SnapshotEvery,
		KeepEntries:   n.w.cfg.KeepEntries,
		SegmentBytes:  n.w.cfg.SegmentBytes,
		Hooks: replica.Hooks{
			Appended:  func(es []raft.Entry) { n.w.rules.appended(n.w, id, es) },
			Applied:   func(e raft.Entry) { n.w.rules.applied(n.w, id, e) },
			Installed: func(s raft.Snapshot) { n.w.rules.installed(n.w, id, s) },
			Snapshot:  func(s raft.Snapshot) { n.w.Stats.Snapshots++; n.w.rules.snapshot(n.w, id, s) },
		},
	})
	if err != nil {
		if n.disk.Crashed() {
			// The planned crash hit during recovery itself.
			n.up = false
			n.crashed("while starting")
			return
		}
		n.up = false
		n.w.violate("recovery", "server %d cannot start from its own disk: %v", n.id, err)
		return
	}
	n.rep = rep
	n.lastSeen = rep.Status()
	if rep.Recovery.TornBytes > 0 {
		n.w.Stats.TornWrites++
	}
	n.w.rules.recovered(n.w, n.id, rep)
	n.scheduleTick(n.rand.Between(0, n.tickEvery))
}

func (n *node) scheduleTick(d Time) {
	life := n.life
	n.w.after(d, func() {
		if n.life != life || !n.up {
			return
		}
		// A process that is busy or paused does not see every tick. Like a
		// real timer, at most one is waiting when it looks again.
		n.tickDue = true
		n.wake()
		n.scheduleTick(n.tickEvery)
	})
}

// receive queues something for the process to handle.
func (n *node) receive(do func()) {
	n.inbox = append(n.inbox, do)
	n.wake()
}

func (n *node) wake() {
	if n.busy || !n.up || n.w.now < n.pausedUntil || !n.tickDue && len(n.inbox) == 0 {
		return
	}
	n.work()
}

// work handles everything that is waiting, writes to disk, and then sends the
// results once the disk has had time to finish.
func (n *node) work() {
	defer func() {
		if p := recover(); p != nil {
			n.w.violate("internal check", "server %d stopped itself: %v", n.id, p)
		}
	}()
	// How much a process picks up at once depends on timing that nobody
	// controls, so it is left to chance.
	batch := min(len(n.inbox), 1+n.rand.Intn(16))
	inbox := n.inbox[:batch:batch]
	n.inbox = n.inbox[batch:]
	if n.tickDue {
		n.tickDue = false
		n.rep.Tick()
		n.observe()
	}
	for _, do := range inbox {
		do()
		n.observe()
	}
	before := n.disk.Operations()
	hasty := n.w.cfg.Bug == AnswerBeforeSync
	n.disk.IgnoreSync(hasty)
	out, err := n.rep.Flush()
	if err != nil {
		if !n.disk.Crashed() {
			n.w.violate("storage", "server %d: %v", n.id, err)
			return
		}
		n.w.Stats.DiskFailures++
		n.crash("in the middle of a write to disk")
		return
	}
	n.observe()

	n.busy = true
	life := n.life
	pause := Time(20) // a little time to think, even without disk writes
	if n.disk.Operations() > before {
		pause = n.rand.Between(n.w.cfg.DiskMin, n.w.cfg.DiskMax) * Time(n.slowness)
	}
	if hasty {
		n.release(out)
		out = replica.Output{}
	}
	n.w.after(pause, func() {
		if n.life == life && n.up {
			if hasty {
				n.disk.SyncAll()
			}
			n.busy = false
			n.release(out)
			n.wake()
		}
	})
}

// release lets messages and answers leave the machine.
func (n *node) release(out replica.Output) {
	for _, m := range out.Messages {
		n.w.send(m)
	}
	for _, r := range out.Responses {
		n.answer(r)
	}
}

func (n *node) answer(r replica.Response) {
	if done := n.waiting[r.ID]; done != nil {
		delete(n.waiting, r.ID)
		done(reply{Response: r, leader: int(n.rep.Status().Leader)})
	}
}

// observe compares the server's role with what it was before.
func (n *node) observe() {
	s := n.rep.Status()
	was := n.lastSeen
	n.lastSeen = s
	if s.Vote != was.Vote && s.Vote != raft.None && int(s.Vote) != n.id {
		n.w.notice(voted, n.id)
	}
	if s.Role == was.Role && s.Term == was.Term {
		return
	}
	switch {
	case s.Role == raft.Leader:
		n.w.Stats.Elections++
		n.w.record(Record{Kind: BecameLeader, Node: n.id, A: s.Term})
		n.w.rules.leader(n.w, n.id, s.Term)
		n.w.notice(tookOver, n.id)
	case s.Role == raft.Candidate:
		n.w.record(Record{Kind: BecameCandidate, Node: n.id, A: s.Term})
	case was.Role == raft.Leader:
		n.w.record(Record{Kind: SteppedDown, Node: n.id, A: s.Term})
	}
}

// crash cuts the power.
func (n *node) crash(how string) {
	if !n.up {
		return
	}
	if n.w.cfg.LastWords != nil {
		n.w.cfg.LastWords(n.w.Node(n.id))
	}
	n.up = false
	n.life++
	n.rep = nil
	if !n.disk.Crashed() {
		n.disk.Crash()
	}
	n.crashed(how)
}

func (n *node) crashed(how string) {
	n.w.Stats.Crashes++
	n.lastSeen.Role = raft.Follower
	n.lastSeen.Leader = raft.None
	n.w.record(Record{Kind: Crashed, Node: n.id, B: hashBytes(how), Text: how})
	if n.w.onCrash != nil {
		n.w.onCrash(n.id)
	}
}

// request hands a client's request to the server process.
func (n *node) request(req request, done func(reply)) {
	n.receive(func() {
		n.w.requestID++
		id := n.w.requestID
		var err error
		if req.read {
			err = n.rep.Read(id, req.key)
			done = n.w.rules.watchRead(n, done)
		} else {
			err = n.rep.Write(id, req.command)
		}
		n.waiting[id] = done
		if err != nil {
			n.answer(replica.Response{ID: id, Err: err})
		}
	})
}

// request is what a client asks of a server.
type request struct {
	read    bool
	key     string
	command kv.Command
}

// Crash cuts the power of a server. What was not synced to its disk may be
// lost or damaged.
func (w *World) Crash(id int) { w.nodes[id-1].crash("") }

// CrashDuringWrite makes a server crash in the middle of its disk work, after
// the given number of further disk operations.
func (w *World) CrashDuringWrite(id, operations int) {
	if n := w.nodes[id-1]; n.up {
		n.disk.CrashAfter(operations)
	}
}

// Restart boots a crashed server.
func (w *World) Restart(id int) {
	n := w.nodes[id-1]
	if n.up {
		return
	}
	n.disk.Restart()
	n.start()
	if n.up && n.rep != nil {
		s := n.rep.Status()
		w.record(Record{Kind: Restarted, Node: id, A: s.LastIndex, B: s.Term})
	}
}

// Pause freezes a server's process, as a long garbage collection or a busy
// virtual machine would. It does not notice that time has passed.
func (w *World) Pause(id int, d Time) {
	n := w.nodes[id-1]
	n.pausedUntil = max(n.pausedUntil, w.now+d)
	w.record(Record{Kind: Paused, Node: id, A: uint64(d)})
	w.after(d, n.wake)
}

// Resume ends a pause early.
func (w *World) Resume(id int) {
	n := w.nodes[id-1]
	n.pausedUntil = w.now
	n.wake()
}

// SlowDisk makes a server's disk slower by the given factor. One is normal.
func (w *World) SlowDisk(id, factor int) {
	w.nodes[id-1].slowness = factor
	w.record(Record{Kind: Slowed, Node: id, A: uint64(factor)})
}
