package live

import (
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/check"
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
	for range trafficClients {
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
		if cl.Busy() {
			// Traffic was switched off and on again while a request was open.
			t.next(cl, round, pause)
			return
		}
		t.c.send(cl, t.operation(), "auto", func() { t.next(cl, round, pause) })
	})
}

func (t *traffic) operation() check.Op {
	op := check.Op{Key: trafficKeys[t.rand.Intn(len(trafficKeys))]}
	switch n := t.rand.Intn(20); {
	case n < 7:
		return op
	case n < 9:
		op.Kind = check.Delete
		return op
	}
	t.written++
	op.Kind, op.Arg = check.Put, fmt.Sprint(t.written)
	return op
}

// chaos causes random trouble for a limited time.
type chaos struct {
	c     *Cluster
	rand  *sim.Rand
	until sim.Time // zero when off
	round int
	loss  int // percent, on top of what the visitor chose
}

func (x *chaos) start() {
	x.round++
	x.until = x.c.world.Now() + chaosDuration
	x.c.event("chaos", "Chaos begins: 30 seconds of random crashes and network cuts")
	round := x.round
	x.c.world.After(chaosDuration, func() {
		if x.round == round {
			x.stop()
			x.c.repair()
			x.c.event("chaos", "Chaos is over. Everything is repaired")
		}
	})
	x.next(round, 200*sim.Millisecond)
}

func (x *chaos) stop() {
	if x.until == 0 {
		return
	}
	x.round++
	x.until = 0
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
			x.strike(round)
			x.next(round, x.rand.Between(1500*sim.Millisecond, 4*sim.Second))
		}
	})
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
