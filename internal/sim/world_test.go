package sim

import (
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

func TestEventsRunInOrder(t *testing.T) {
	r := NewRand(1)
	var q queue
	for i := range 500 {
		q.push(event{at: Time(r.Intn(50)), seq: uint64(i)})
	}
	last := event{at: -1}
	for len(q) > 0 {
		e := q.pop()
		if e.before(last) {
			t.Fatalf("event at %v (number %d) came after the one at %v (number %d)", e.at, e.seq, last.at, last.seq)
		}
		last = e
	}
}

// TestRandIsFixed pins the generator down. If it ever changed, every seed that
// is written down anywhere would stop meaning the same run.
func TestRandIsFixed(t *testing.T) {
	r := NewRand(42)
	for i, want := range []uint64{0xbdd732262feb6e95, 0x28efe333b266f103, 0x47526757130f9f52} {
		if got := r.Uint64(); got != want {
			t.Errorf("number %d is %#x, want %#x", i, got, want)
		}
	}
}

func TestSameSeedSameRun(t *testing.T) {
	run := func(seed uint64) uint64 {
		w := New(DefaultConfig(seed))
		w.RunUntil(2 * Second)
		return w.Hash()
	}
	if a, b := run(1), run(1); a != b {
		t.Errorf("seed 1 gave %x and then %x", a, b)
	}
	if run(1) == run(2) {
		t.Error("seeds 1 and 2 gave the same run")
	}
}

func TestSizeOfTimeStepsDoesNotMatter(t *testing.T) {
	a, b := New(DefaultConfig(3)), New(DefaultConfig(3))
	a.RunUntil(2 * Second)
	for at := Time(0); at <= 2*Second; at += 1234 {
		b.RunUntil(at)
	}
	b.RunUntil(2 * Second)
	if a.Hash() != b.Hash() || a.Now() != b.Now() {
		t.Error("running in small steps gave a different result")
	}
}

func TestWatchingARunDoesNotChangeIt(t *testing.T) {
	cfg := DefaultConfig(4)
	a := New(cfg)
	cfg.KeepRecords = true
	seen := 0
	cfg.Watch = func(Record) { seen++ }
	b := New(cfg)
	a.RunUntil(Second)
	b.RunUntil(Second)
	if a.Hash() != b.Hash() {
		t.Error("keeping records changed the run")
	}
	if seen == 0 || seen != len(b.Records()) {
		t.Errorf("watched %d records, kept %d", seen, len(b.Records()))
	}
}

// elect runs until there is a leader that reaches a majority.
func elect(t *testing.T, w *World) int {
	t.Helper()
	for end := w.Now() + 5*Second; w.Now() < end; {
		w.RunUntil(w.Now() + 10*Millisecond)
		if id := w.Leader(); id != 0 {
			return id
		}
	}
	t.Fatal("no leader")
	return 0
}

func TestClusterElectsALeader(t *testing.T) {
	w := New(DefaultConfig(5))
	id := elect(t, w)
	w.RunUntil(w.Now() + Second)
	for n := 1; n <= 5; n++ {
		if got := w.Node(n).Raft.Leader; got != raft.NodeID(id) {
			t.Errorf("server %d follows %d, want %d", n, got, id)
		}
	}
	if !w.Available() {
		t.Error("a healthy cluster is not available")
	}
}
