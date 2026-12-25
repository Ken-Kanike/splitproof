package sim

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/Ken-Kanike/splitproof/internal/check"
)

// Options changes how a seed is run without changing what happens in it.
type Options struct {
	// Bug is a mistake to switch on.
	Bug Bug
	// ClientsOnly ignores what the servers do and judges a run only by what
	// the clients saw.
	ClientsOnly bool
	// KeepRecords keeps the full history, for a timeline.
	KeepRecords bool
}

// Result is what came out of one run.
type Result struct {
	Seed      uint64
	Hash      uint64
	Violation *Violation
	// Inconclusive is set when the linearizability search ran out of steps.
	// That is not a failure, but it is not a pass either.
	Inconclusive bool
	Stats        Stats
	Records      []Record
	// Settings describes what the seed chose.
	Settings string
	// Explanation shows the operations that contradict each other.
	Explanation string
}

// recoveryLimit is how long the cluster may take to work normally again after
// the last fault. An election takes at most a few hundred milliseconds here.
// The rest leaves room for a few split votes and for clients to notice.
const recoveryLimit = 10 * Second

// Run plays one seed: a while of trouble, then a while of calm in which the
// cluster has to recover, then a check of everything the clients saw.
func Run(seed uint64, opts Options) Result {
	s := newScenario(seed)
	s.config.KeepRecords = opts.KeepRecords
	s.config.Bug = opts.Bug
	s.config.ClientsOnly = opts.ClientsOnly
	w := New(s.config)
	w.run(s)

	res := Result{Seed: seed, Hash: w.Hash(), Stats: w.Stats, Records: w.records, Settings: s.String()}
	if w.violation == nil {
		verdict := check.Check(w.history, 0)
		switch verdict.Verdict {
		case check.Violation:
			w.violate("linearizability", "no order of the operations on key %q explains what the clients saw", verdict.Key)
			res.Explanation = verdict.Explain()
		case check.Inconclusive:
			res.Inconclusive = true
		}
	}
	res.Violation = w.violation
	return res
}

func (w *World) run(s scenario) {
	trouble := &saboteur{w: w, s: s, rand: w.clientRand.Fork()}
	load := newWorkload(w, s)
	trouble.start()
	load.start()
	if !w.RunUntil(s.duration) {
		return
	}

	trouble.stop()
	calm := w.now
	done := w.waitFor(recoveryLimit, func() bool { return load.allSucceededSince(calm) })
	if w.violation != nil {
		return
	}
	if !done {
		w.violate("recovery", "%v after the last fault, some client still cannot finish an operation", recoveryLimit)
		return
	}
	w.Stats.SlowestRecovery = w.now - calm

	load.stop()
	done = w.waitFor(recoveryLimit, func() bool { return load.idle() && w.converged() })
	if w.violation != nil {
		return
	}
	if !done {
		w.violate("recovery", "%v after the last operation, the servers still have not caught up with each other", recoveryLimit)
		return
	}
	w.compareStates()
}

// waitFor runs until the condition holds, or for at most limit.
func (w *World) waitFor(limit Time, ok func() bool) bool {
	for end := w.now + limit; w.now < end; {
		if ok() {
			return true
		}
		if !w.RunUntil(w.now + 10*Millisecond) {
			return false
		}
	}
	return false
}

// converged reports whether every server has applied the whole history.
func (w *World) converged() bool {
	for _, n := range w.nodes {
		if !n.up || n.rep.Status().Applied != uint64(len(w.rules.committed)) {
			return false
		}
	}
	return true
}

// compareStates checks that every server ended with the state that the
// committed history leads to.
func (w *World) compareStates() {
	want := w.rules.replay().Snapshot()
	for _, n := range w.nodes {
		if !bytes.Equal(n.rep.Machine().Snapshot(), want) {
			w.broken("same state everywhere", "server %d ended with a state that does not match the committed history", n.id)
			return
		}
	}
}

// workload is a set of clients that keep a few keys busy.
type workload struct {
	w       *World
	s       scenario
	clients []*Client
	rand    []*Rand
	reader  []bool
	written int
	// began is when each client started its latest successful operation.
	began   []Time
	stopped bool
}

func newWorkload(w *World, s scenario) *workload {
	l := &workload{w: w, s: s, began: make([]Time, s.clients)}
	for i := range s.clients {
		r := w.clientRand.Fork()
		l.rand = append(l.rand, r)
		l.reader = append(l.reader, r.Chance(s.readers))
		l.clients = append(l.clients, w.NewClient(r.Chance(s.sessions), 200*Millisecond, 1500*Millisecond))
		l.began[i] = -1
	}
	return l
}

func (l *workload) start() {
	for i := range l.clients {
		l.next(i)
	}
}

func (l *workload) next(i int) {
	l.w.after(l.rand[i].Between(0, l.s.think), func() {
		if l.stopped {
			return
		}
		began := l.w.now
		l.clients[i].Do(l.operation(i), func(_ check.Op, o Outcome) {
			if o == Done {
				l.began[i] = began
			}
			l.next(i)
		})
	})
}

// keyLifetime is how long clients use a set of keys before moving on. Writes
// with an unknown outcome may take effect at any later time, so the checker has
// to consider every combination of them. Moving on keeps their number per key,
// and with it the search, small.
const keyLifetime = 500 * Millisecond

// operation picks something to do. Every written value is unique, so a read
// tells exactly which write it saw.
func (l *workload) operation(i int) check.Op {
	r := l.rand[i]
	generation := l.w.now / keyLifetime
	if generation > 0 && r.Chance(100) {
		generation-- // look back now and then
	}
	op := check.Op{Key: fmt.Sprintf("k%d.%d", r.Intn(l.s.keys)+1, generation)}
	if l.reader[i] || r.Chance(l.s.reads) {
		return op
	}
	l.written++
	value := fmt.Sprint("v", l.written)
	switch r.Intn(10) {
	case 0, 1:
		op.Kind = check.Delete
	case 2, 3, 4:
		// Guess a recent value. Some guesses are right.
		op.Kind, op.Arg = check.CAS, value
		if back := r.Intn(6); back > 0 && l.written > back {
			op.Expect = check.Value{Present: true, Data: fmt.Sprint("v", l.written-back)}
		}
	default:
		op.Kind, op.Arg = check.Put, value
	}
	return op
}

func (l *workload) stop() { l.stopped = true }

func (l *workload) idle() bool {
	for _, c := range l.clients {
		if c.Busy() {
			return false
		}
	}
	return true
}

// allSucceededSince reports whether every client has finished an operation
// that it started after t.
func (l *workload) allSucceededSince(t Time) bool {
	for _, began := range l.began {
		if began < t {
			return false
		}
	}
	return true
}

// Timeline formats records for reading. Heartbeats are left out unless all is
// set, because there are so many.
func Timeline(records []Record, all bool) string {
	var b strings.Builder
	for _, r := range records {
		if !all && strings.HasPrefix(r.Text, "Heartbeat") {
			continue
		}
		b.WriteString(r.String())
		b.WriteByte('\n')
	}
	return b.String()
}
