package sim

import "fmt"

// scenario is everything a seed decides about a run besides the order of
// events. Each kind of trouble is switched on or off separately, because runs
// with every fault at once tend to all look alike and miss bugs that need a
// quieter setting.
type scenario struct {
	config  Config
	clients int
	keys    int
	// think is the longest pause between two operations of a client.
	think    Time
	sessions int // clients in a thousand that use sessions
	reads    int // operations in a thousand that only read
	readers  int // clients in a thousand that never write
	duration Time

	crash, crashInWrite, pause, slow, split, oneWay, storm bool
	// ambush is how often a server is struck right after it voted or became
	// leader, in thousandths. That leaves logs that end in different terms,
	// which is what most mistakes in Raft need before they show.
	ambush int
	// restart is the longest time a crashed server stays down.
	restart Time
	// aimAtLeader is how often a fault hits the leader, in thousandths.
	aimAtLeader int
	// gap is the longest time between two faults.
	gap Time
}

func pick[T any](r *Rand, options ...T) T { return options[r.Intn(len(options))] }

func newScenario(seed uint64) scenario {
	r := NewRand(seed ^ 0x5b1d5eed)
	c := DefaultConfig(seed)
	c.Nodes = pick(r, 3, 5, 5)
	c.ElectionTicks = pick(r, 10, 10, 15, 20, 40)
	c.HeartbeatTicks = 2 + r.Intn(3)
	c.MaxEntriesPerMessage = pick(r, 1, 1, 8, 64)
	c.MaxInflight = pick(r, 1, 4, 16)
	c.SnapshotEvery = pick(r, 5, 20, 100, 1000)
	c.KeepEntries = pick(r, 0, 5, 20)
	c.SegmentBytes = pick[int64](r, 512, 4<<10, 64<<10)
	c.Network = Network{
		MinDelay:  r.Between(100, 2*Millisecond),
		MaxDelay:  pick(r, 5*Millisecond, 10*Millisecond, 30*Millisecond),
		Loss:      pick(r, 0, 10, 50, 150),
		Duplicate: pick(r, 0, 20, 100),
		Late:      pick(r, 0, 20, 100),
		LateDelay: r.Between(50*Millisecond, 500*Millisecond),
	}
	c.DiskMin = r.Between(50, 500)
	c.DiskMax = r.Between(1*Millisecond, 10*Millisecond)
	c.ClockDrift = pick(r, 0, 100, 300)
	return scenario{
		config:       c,
		clients:      2 + r.Intn(5),
		keys:         1 + r.Intn(4),
		think:        pick(r, 5*Millisecond, 20*Millisecond, 100*Millisecond),
		sessions:     pick(r, 0, 700, 1000),
		reads:        pick(r, 200, 500, 800),
		readers:      pick(r, 0, 300),
		duration:     r.Between(2*Second, 6*Second),
		crash:        r.Chance(800),
		crashInWrite: r.Chance(500),
		pause:        r.Chance(400),
		slow:         r.Chance(300),
		split:        r.Chance(700),
		oneWay:       r.Chance(300),
		storm:        r.Chance(300),
		ambush:       pick(r, 0, 0, 300, 900),
		restart:      pick(r, 20*Millisecond, 300*Millisecond, 1500*Millisecond),
		aimAtLeader:  pick(r, 0, 300, 800),
		gap:          r.Between(40*Millisecond, 1*Second),
	}
}

func (s scenario) String() string {
	c := s.config
	out := fmt.Sprintf("%d servers, %d clients, %d keys, election %d ticks, heartbeat %d ticks, batch %d, window %d, snapshot every %d, disk %v to %v, clock drift %d\n",
		c.Nodes, s.clients, s.keys, c.ElectionTicks, c.HeartbeatTicks, c.MaxEntriesPerMessage, c.MaxInflight, c.SnapshotEvery, c.DiskMin, c.DiskMax, c.ClockDrift)
	out += fmt.Sprintf("network: delay %v to %v, loss %d, duplicates %d, late %d (per thousand)\nfaults for %v:",
		c.Network.MinDelay, c.Network.MaxDelay, c.Network.Loss, c.Network.Duplicate, c.Network.Late, s.duration)
	for _, f := range []struct {
		on   bool
		name string
	}{
		{s.crash, "crash"}, {s.crashInWrite, "crash during a disk write"}, {s.pause, "pause"}, {s.slow, "slow disk"},
		{s.split, "partition"}, {s.oneWay, "one-way cut"}, {s.storm, "message storm"},
	} {
		if f.on {
			out += " " + f.name + ","
		}
	}
	return out + fmt.Sprintf(" at most %v apart, leader hit %d and ambushes %d per thousand", s.gap, s.aimAtLeader, s.ambush)
}

// saboteur causes trouble until it is told to stop.
type saboteur struct {
	w       *World
	s       scenario
	rand    *Rand
	stopped bool
}

func (x *saboteur) start() {
	x.w.onCrash = func(id int) {
		wait := x.rand.Between(5*Millisecond, x.s.restart)
		if x.stopped {
			wait = Millisecond
		}
		x.w.after(wait, func() { x.w.Restart(id) })
	}
	x.w.onMoment = x.ambush
	x.next()
}

func (x *saboteur) next() {
	x.w.after(x.rand.Between(x.s.gap/10, x.s.gap), func() {
		if !x.stopped {
			x.strike()
			x.next()
		}
	})
}

// moment is a point at which a crash is most likely to expose a mistake.
type moment uint8

const (
	voted     moment = iota // a server has just promised its vote
	tookOver                // a server has just become leader
	committed               // an entry has just been committed
	inherited               // the same, by a leader that did not write the entry
)

// ambush may crash or isolate a server right after a delicate moment. Random
// crashes hit such moments far too rarely.
func (x *saboteur) ambush(m moment, id int) {
	chance := x.s.ambush
	if m == committed {
		chance /= 20 // there are many commits
	}
	if x.stopped || !x.rand.Chance(chance) {
		return
	}
	// Sometimes strike before the server's messages get out, sometimes while
	// they are under way, and sometimes after the first answers.
	c := x.s.config
	x.w.after(x.rand.Between(0, pick(x.rand, 0, c.DiskMax, c.Network.MaxDelay, 3*c.Network.MaxDelay)), func() {
		switch {
		case x.stopped:
		case x.s.split && m != voted && x.rand.Chance(300):
			x.w.Partition([]int{id})
			x.healLater()
		default:
			x.w.Crash(id)
		}
	})
}

// victim picks a server, often the leader: that is where most of the
// interesting state is.
func (x *saboteur) victim() int {
	if x.rand.Chance(x.s.aimAtLeader) {
		if id := x.w.Leader(); id != 0 {
			return id
		}
	}
	return x.rand.Intn(len(x.w.nodes)) + 1
}

func (x *saboteur) strike() {
	w, r := x.w, x.rand
	var options []func()
	add := func(on bool, do func()) {
		if on {
			options = append(options, do)
		}
	}
	add(x.s.crash, func() { w.Crash(x.victim()) })
	add(x.s.crashInWrite, func() { w.CrashDuringWrite(x.victim(), 1+r.Intn(12)) })
	add(x.s.pause, func() { w.Pause(x.victim(), r.Between(10*Millisecond, Second)) })
	add(x.s.slow, func() {
		id := x.victim()
		w.SlowDisk(id, 2+r.Intn(30))
		w.after(r.Between(100*Millisecond, Second), func() { w.SlowDisk(id, 1) })
	})
	add(x.s.split, func() {
		var side []int
		if r.Chance(400) {
			side = []int{x.victim()}
		} else {
			for id := 1; id <= len(w.nodes); id++ {
				if r.Chance(500) {
					side = append(side, id)
				}
			}
		}
		w.Partition(side)
		x.healLater()
	})
	add(x.s.oneWay, func() {
		from, to := x.victim(), x.victim()
		if from != to {
			w.CutLink(from, to)
			x.healLater()
		}
	})
	add(x.s.storm, func() {
		n := x.s.config.Network
		n.Loss, n.Duplicate, n.Late = 300, 200, 300
		w.SetNetwork(n)
		w.after(r.Between(50*Millisecond, 500*Millisecond), func() {
			if !x.stopped {
				w.SetNetwork(x.s.config.Network)
			}
		})
	})
	if len(options) > 0 {
		options[r.Intn(len(options))]()
	}
}

func (x *saboteur) healLater() {
	x.w.after(x.rand.Between(20*Millisecond, 1500*Millisecond), func() {
		if !x.stopped {
			x.w.Heal()
		}
	})
}

// stop ends all trouble: every server runs, and every message arrives.
func (x *saboteur) stop() {
	x.stopped = true
	w := x.w
	calm := x.s.config.Network
	calm.Loss, calm.Duplicate, calm.Late = 0, 0, 0
	w.SetNetwork(calm)
	w.Heal()
	for _, n := range w.nodes {
		n.disk.CrashAfter(0)
		n.slowness = 1
		if !n.up {
			w.Restart(n.id)
		}
		w.Resume(n.id)
	}
	w.record(Record{Kind: FaultsStopped})
}
