package live

import (
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/sim"
)

// traffic sends requests by itself, so that there is something to see and
// something to check.
type traffic struct {
	c       *Cluster
	rand    *sim.Rand
	on      bool
	clients []*sim.Client
	written int
	// round tells the clients of an earlier round that they were stopped.
	round int
}

const trafficClients = 4

var trafficKeys = []string{"x", "y", "z"}

func newTraffic(c *Cluster, rand *sim.Rand) *traffic {
	t := &traffic{c: c, rand: rand}
	timeout, giveUp := c.patience()
	clients := trafficClients
	if c.trial.bug != sim.NoBug {
		clients *= 2 // more requests at once, so that a mistake shows sooner
	}
	for range clients {
		t.clients = append(t.clients, c.world.NewClient(true, timeout, giveUp))
	}
	return t
}

func (t *traffic) set(on bool) {
	if on == t.on {
		return
	}
	t.on = on
	t.round++
	if on {
		for _, cl := range t.clients {
			t.next(cl, t.round, t.rand.Between(0, sim.Second))
		}
	}
}

func (t *traffic) next(cl *sim.Client, round int, wait sim.Time) {
	t.c.world.After(wait, func() {
		if t.round != round {
			return
		}
		pause := t.rand.Between(200*sim.Millisecond, 1500*sim.Millisecond)
		if t.c.trial.bug != sim.NoBug {
			pause /= 2
		}
		if cl.Busy() {
			// Traffic was switched off and on again while a request was open.
			t.next(cl, round, pause)
			return
		}
		t.c.send(cl, t.operation(), "auto", func() { t.next(cl, round, pause) })
	})
}

func (t *traffic) operation() check.Op {
	keys := trafficKeys
	if t.c.trial.bug != sim.NoBug {
		keys = keys[:1] // everybody at the same key
	}
	op := check.Op{Key: keys[t.rand.Intn(len(keys))]}
	switch n := t.rand.Intn(20); {
	case n < 7:
		return op
	case n < 9:
		op.Kind = check.Delete
		return op
	}
	t.written++
	op.Kind, op.Arg = check.Put, fmt.Sprint(t.written)
	if t.c.trial.bug == sim.IgnoreSessions {
		// "Replace what is there now" shows best that a write ran twice: the
		// second time, something else is there.
		op.Kind = check.CAS
		if v := t.c.world.Peek(op.Key); v.Exists {
			op.Expect = check.Value{Present: true, Data: v.Data}
		}
	}
	return op
}

// chaos causes random trouble for a limited time.
type chaos struct {
	c     *Cluster
	rand  *sim.Rand
	until sim.Time // zero when off
	round int
	loss  int // percent, on top of what the visitor chose
	// ambush asks for trouble right after the next confirmed entry.
	ambush bool
	// enough is the number of confirmed writes before the next power cut.
	enough int
}

func (x *chaos) start() {
	x.round++
	x.until = x.c.world.Now() + chaosDuration
	if x.c.trial.bug == sim.NoBug {
		x.c.event("chaos", "Chaos begins: 30 seconds of random crashes and network cuts")
	} else {
		x.c.event("chaos", "Trouble begins: the kind that this bug cannot stand")
	}
	x.end(x.round)
	x.next(x.round, 200*sim.Millisecond)
}

// end finishes chaos when its time is over.
func (x *chaos) end(round int) {
	x.c.world.After(chaosDuration, func() {
		if x.round != round {
			return
		}
		if x.c.trial.bug != sim.NoBug {
			// Some bugs need a rare moment, so keep going until somebody stops
			// it. Asking the checker would make the run depend on how often
			// the page looks, and then a replay could end differently.
			x.until = x.c.world.Now() + chaosDuration
			x.end(round)
			return
		}
		x.stop()
		x.c.repair()
		x.c.event("chaos", "Chaos is over. Everything is repaired")
	})
}

func (x *chaos) stop() {
	if x.until == 0 {
		return
	}
	x.round++
	x.until = 0
	x.ambush = false
	x.setLoss(0)
}

func (x *chaos) setLoss(percent int) {
	if x.loss != percent {
		x.loss = percent
		x.c.setNetwork()
	}
}

func (x *chaos) next(round int, wait sim.Time) {
	x.c.world.After(wait, func() {
		if x.round == round {
			if x.c.trial.bug != sim.NoBug {
				x.next(round, x.provoke(round))
				return
			}
			x.strike(round)
			x.next(round, x.rand.Between(1500*sim.Millisecond, 4*sim.Second))
		}
	})
}

// provoke arranges the one kind of trouble that a bug cannot stand, and returns
// how long to wait until the next time. Correct servers get through all of it.
func (x *chaos) provoke(round int) sim.Time {
	if x.c.trial.bug == sim.ReadWithoutProof {
		// The leader freezes and is cut off. When it wakes up, somebody else
		// leads, and it is the only one who does not know.
		if leader := x.c.world.Leader(); leader != 0 && len(x.c.side) == 0 {
			x.c.partition([]int{leader})
			x.c.world.Pause(leader, 9*sim.Second)
			x.later(round, 13*sim.Second, 13*sim.Second, x.c.heal)
		}
		return 18 * sim.Second
	}
	x.ambush = true
	if x.c.trial.bug == sim.AnswerBeforeSync {
		return 7 * sim.Second
	}
	return 9 * sim.Second
}

// spring carries out an ambush right after an entry was confirmed and before
// the client has heard about it.
func (x *chaos) spring(index uint64) {
	x.ambush = false
	round := x.round
	x.c.world.After(sim.Millisecond/100, func() {
		if x.round != round {
			return
		}
		leader := x.c.world.Leader()
		if leader == 0 {
			return
		}
		if !x.worthwhile(leader, index) {
			x.ambush = true // nobody would miss this entry, so wait for another
			return
		}
		if x.c.trial.bug == sim.AnswerBeforeSync {
			x.enough = x.c.confirmed + 2
			// The power fails everywhere. Whatever is not on a disk is gone.
			for id := 1; id <= Servers; id++ {
				x.c.world.Crash(id)
			}
			x.later(round, sim.Second, sim.Second, x.c.repair)
			return
		}
		// The answer dies with the leader, so the client has to ask again.
		x.c.world.Crash(leader)
		x.later(round, 6*sim.Second, 6*sim.Second, x.c.repair)
	})
}

// worthwhile reports whether an entry changed the data in a way that shows the
// bug on trial.
func (x *chaos) worthwhile(server int, index uint64) bool {
	entries := x.c.world.Node(server).Replica.Entries(index - 1)
	if len(entries) == 0 || entries[0].Type == raft.EntryNoop {
		return false
	}
	cmd, err := kv.DecodeCommand(entries[0].Data)
	if err != nil || cmd.Op == kv.OpOpenSession {
		return false
	}
	if x.c.trial.bug == sim.AnswerBeforeSync {
		// Let some answers through in between, or nothing would ever move.
		return x.c.confirmed >= x.enough
	}
	return cmd.Op == kv.OpCompareAndSwap && x.c.world.Peek(cmd.Key).Data == cmd.Value
}

// later does something unless chaos has ended by then.
func (x *chaos) later(round int, lo, hi sim.Time, do func()) {
	x.c.world.After(x.rand.Between(lo, hi), func() {
		if x.round == round {
			do()
		}
	})
}

func (x *chaos) strike(round int) {
	w := x.c.world
	switch n := x.rand.Intn(10); {
	case n < 5:
		id := x.rand.Intn(Servers) + 1
		if leader := w.Leader(); leader != 0 && x.rand.Chance(400) {
			id = leader
		}
		if !w.Node(id).Up {
			return
		}
		w.Crash(id)
		x.later(round, 3*sim.Second, 9*sim.Second, func() {
			if !w.Node(id).Up {
				w.Restart(id)
			}
		})
	case n < 8:
		var side []int
		for id := 1; id <= Servers; id++ {
			if x.rand.Chance(400) {
				side = append(side, id)
			}
		}
		if len(side) == 0 || len(side) == Servers {
			side = []int{x.rand.Intn(Servers) + 1}
		}
		x.c.partition(side)
		x.later(round, 3*sim.Second, 8*sim.Second, x.c.heal)
	default:
		x.setLoss(25)
		x.later(round, 2*sim.Second, 5*sim.Second, func() { x.setLoss(0) })
	}
}
