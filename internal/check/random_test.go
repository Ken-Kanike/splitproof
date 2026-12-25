package check

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/anishathalye/porcupine"
)

// workload describes the random histories to generate.
type workload struct {
	ops     int
	clients int
	values  int     // number of distinct values; 0 makes every written value unique
	lost    float64 // probability that a client never gets its answer
}

// simulate runs clients against a real register. Every operation takes effect
// at one random instant between its call and its return, so the resulting
// history is valid by construction.
func simulate(rng *rand.Rand, w workload) []Op {
	type request struct {
		index   int // in history
		applied bool
	}
	var (
		history []Op
		content Value
		now     int64
		known   = []Value{{}} // values that a swap may expect
		orphans []int         // operations nobody waits for, not applied yet
	)
	newValue := func() string {
		if w.values > 0 {
			return fmt.Sprint("v", rng.IntN(w.values))
		}
		return fmt.Sprint("v", len(history))
	}
	apply := func(op *Op) {
		switch op.Kind {
		case Get:
			op.Out = content
		case Put:
			content = val(op.Arg)
		case Delete:
			content = none
		case CAS:
			if op.Swapped = content == op.Expect; op.Swapped {
				content = val(op.Arg)
			}
		}
	}

	waiting := make([]*request, w.clients)
	for {
		now++
		// Now and then, an operation whose client gave up takes effect.
		if len(orphans) > 0 && rng.IntN(10) == 0 {
			i := rng.IntN(len(orphans))
			apply(&history[orphans[i]])
			orphans = slices.Delete(orphans, i, i+1)
		}
		c := rng.IntN(w.clients)
		r := waiting[c]
		switch {
		case r == nil && len(history) == w.ops:
			if !slices.ContainsFunc(waiting, func(r *request) bool { return r != nil }) {
				return history
			}
		case r == nil:
			op := Op{Client: c, Key: "x", Call: now, Kind: Get}
			switch p := rng.IntN(20); {
			case p < 6:
				op.Kind, op.Arg = Put, newValue()
			case p < 7:
				op.Kind = Delete
			case p < 12:
				// Expect something recent, so that swaps often succeed.
				op.Kind, op.Arg = CAS, newValue()
				op.Expect = known[max(0, len(known)-1-rng.IntN(3))]
			}
			if op.Kind == Put || op.Kind == CAS {
				known = append(known, val(op.Arg))
			}
			history = append(history, op)
			waiting[c] = &request{index: len(history) - 1}
		case rng.Float64() < w.lost:
			history[r.index].Unknown = true
			if !r.applied {
				orphans = append(orphans, r.index)
			}
			waiting[c] = nil
		case !r.applied:
			apply(&history[r.index])
			r.applied = true
		default:
			history[r.index].Return = now
			waiting[c] = nil
		}
	}
}

// corrupt changes one answer the way a broken database might. The result may
// still be valid by luck.
func corrupt(rng *rand.Rand, history []Op) []Op {
	history = slices.Clone(history)
	for _, i := range rng.Perm(len(history)) {
		op := &history[i]
		switch {
		case op.Unknown:
			continue
		case op.Kind == CAS:
			op.Swapped = !op.Swapped
		case op.Kind == Get:
			before := op.Out
			for range 10 {
				// Usually the answer of another read, and sometimes a value
				// from a write that may not have happened at all.
				other := history[rng.IntN(len(history))]
				if op.Out = other.Out; other.Kind != Get {
					op.Out = Value{Present: other.Arg != "", Data: other.Arg}
				}
				if op.Out != before {
					break
				}
			}
		default:
			continue
		}
		return history
	}
	return history
}

// registerModel is the specification that Porcupine checks against. It is
// written without looking at this package's own rules.
var registerModel = porcupine.Model{
	Init: func() any { return Value{} },
	Step: func(state, input, _ any) (bool, any) {
		content, op := state.(Value), input.(Op)
		switch op.Kind {
		case Get:
			return op.Unknown || op.Out == content, content
		case Put:
			return true, Value{Present: true, Data: op.Arg}
		case Delete:
			return true, Value{}
		}
		matches := content == op.Expect
		if matches {
			content = Value{Present: true, Data: op.Arg}
		}
		return op.Unknown || op.Swapped == matches, content
	},
}

// porcupineVerdict asks Porcupine. It knows nothing about lost answers, so
// those operations return at the very end, where they can do no harm.
func porcupineVerdict(history []Op) Verdict {
	var end int64
	for _, op := range history {
		end = max(end, op.Call, op.Return)
	}
	var ops []porcupine.Operation
	for _, op := range history {
		ret := op.Return
		if op.Unknown {
			end++
			ret = end
		}
		ops = append(ops, porcupine.Operation{ClientId: op.Client, Input: op, Call: op.Call, Return: ret})
	}
	if porcupine.CheckOperations(registerModel, ops) {
		return Consistent
	}
	return Violation
}

func TestAgreesWithPorcupine(t *testing.T) {
	tests := []struct {
		name string
		workload
		runs int
	}{
		{"tiny", workload{ops: 5, clients: 3, values: 2, lost: 0.2}, 2000},
		{"few values", workload{ops: 14, clients: 4, values: 2, lost: 0.1}, 1500},
		{"more values", workload{ops: 16, clients: 5, values: 4, lost: 0.15}, 1500},
		{"unique values", workload{ops: 16, clients: 5, lost: 0.15}, 1500},
		{"many lost answers", workload{ops: 12, clients: 4, values: 3, lost: 0.4}, 1500},
		{"all answers known", workload{ops: 40, clients: 6, values: 3}, 500},
		{"long", workload{ops: 150, clients: 4, lost: 0.01}, 60},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var count [3]int
			for run := range tt.runs {
				rng := rand.New(rand.NewPCG(uint64(i), uint64(run)))
				history := simulate(rng, tt.workload)
				if v := Check(history, 0).Verdict; v != Consistent {
					t.Fatalf("run %d: a valid history is reported as %v: %+v", run, v, history)
				}
				broken := corrupt(rng, history)
				got, want := Check(broken, 0), porcupineVerdict(broken)
				if got.Verdict != want {
					t.Fatalf("run %d: got %v, Porcupine says %v: %+v", run, got.Verdict, want, broken)
				}
				count[got.Verdict]++
				if run%4 != 0 {
					continue
				}

				if v := porcupineVerdict(history); v != Consistent {
					t.Fatalf("run %d: Porcupine reports a valid history as %v: %+v", run, v, history)
				}
				checkEvidence(t, got)
				if got.Verdict == Violation && porcupineVerdict(got.Ops) != Violation {
					t.Errorf("run %d: Porcupine accepts the failing prefix: %+v", run, got.Ops)
				}
				rng.Shuffle(len(broken), func(i, j int) { broken[i], broken[j] = broken[j], broken[i] })
				if again := Check(broken, 0); !reflect.DeepEqual(again, got) {
					t.Errorf("run %d: the result depends on the order of the input:\n%+v\n%+v", run, again, got)
				}
				if t.Failed() {
					t.FailNow()
				}
			}
			// The comparison proves little if nearly all cases go one way.
			t.Logf("%d consistent, %d violations", count[Consistent], count[Violation])
			if min(count[Consistent], count[Violation]) < tt.runs/20 {
				t.Errorf("verdicts are too one-sided")
			}
		})
	}
}

// A small budget may keep the search from reaching a verdict, but must never
// make it reach the wrong one.
func TestBudgetOnlyWithholdsVerdicts(t *testing.T) {
	var count [3]int
	for run := range uint64(100) {
		rng := rand.New(rand.NewPCG(7, run))
		history := corrupt(rng, simulate(rng, workload{ops: 14, clients: 4, values: 3, lost: 0.3}))
		want := Check(history, 0).Verdict
		for maxSteps := 1; maxSteps < 40; maxSteps++ {
			got := Check(history, maxSteps)
			count[got.Verdict]++
			if got.Verdict != Inconclusive && got.Verdict != want {
				t.Fatalf("run %d: got %v with %d steps, want %v: %+v", run, got.Verdict, maxSteps, want, history)
			}
			if got.Verdict == Violation && Check(got.Ops, 0).Verdict != Violation {
				t.Fatalf("run %d: the prefix found with %d steps does not fail: %+v", run, maxSteps, got.Ops)
			}
		}
	}
	if slices.Contains(count[:], 0) {
		t.Errorf("not every verdict occurred: %v", count)
	}
}

// breakAt replaces the answer of the first read from position i on by a value
// that was never written, and returns its return time.
func breakAt(history []Op, i int) int64 {
	for ; ; i++ {
		if op := &history[i]; op.Kind == Get && !op.Unknown {
			op.Out = val("never written")
			return op.Return
		}
	}
}

// Finding that there is no order means trying everything, and every lost write
// multiplies what there is to try. Make sure that the search still comes to a
// verdict for the kind of history that a long run with failures produces.
func TestLongHistories(t *testing.T) {
	tests := []struct {
		name string
		workload
	}{
		{"unique values", workload{ops: 5000, clients: 5, lost: 0.02}},
		{"few values", workload{ops: 1000, clients: 5, values: 5, lost: 0.01}},
		{"many clients", workload{ops: 2000, clients: 20}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			history := simulate(rand.New(rand.NewPCG(1, 2)), tt.workload)
			if r := Check(history, 0); r.Verdict != Consistent {
				t.Fatalf("valid history: got %v\n%s", r.Verdict, r.Explain())
			}
			end := breakAt(history, len(history)*3/4)
			r := Check(history, 0)
			if r.Verdict != Violation {
				t.Fatalf("broken history: got %v", r.Verdict)
			}
			var last int64
			for _, op := range r.Ops {
				last = max(last, op.Return)
			}
			if last != end {
				t.Errorf("history was cut at %d, but the bad answer arrived at %d", last, end)
			}
		})
	}
}

func BenchmarkCheckKey(b *testing.B) {
	const ops = 5000
	benchmarks := []struct {
		name string
		workload
	}{
		{"5 clients", workload{ops: ops, clients: 5}},
		{"5 clients, some lost answers", workload{ops: ops, clients: 5, lost: 0.02}},
		{"20 clients", workload{ops: ops, clients: 20}},
	}
	for _, bb := range benchmarks {
		rng := rand.New(rand.NewPCG(1, 2))
		valid := simulate(rng, bb.workload)
		invalid := slices.Clone(valid)
		breakAt(invalid, ops*3/4)
		for _, h := range []struct {
			name    string
			history []Op
			want    Verdict
		}{{"valid", valid, Consistent}, {"invalid", invalid, Violation}} {
			b.Run(bb.name+"/"+h.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if v := CheckKey(h.history, 0).Verdict; v != h.want {
						b.Fatalf("got %v, want %v", v, h.want)
					}
				}
			})
		}
	}
}
