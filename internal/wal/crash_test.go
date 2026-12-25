package wal_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// randomChange picks a change to a log in the given state. It returns the state
// that the log must have afterwards and a function that makes the change.
func randomChange(rng *rand.Rand, d *simdisk.Disk, st wal.State) (wal.State, func(*wal.WAL) error) {
	next := wal.State{HardState: st.HardState, Base: st.Base, Entries: slices.Clone(st.Entries)}
	last := st.Base.Index + uint64(len(st.Entries))
	termAt := func(index uint64) uint64 {
		if index == st.Base.Index {
			return st.Base.Term
		}
		return st.Entries[index-st.Base.Index-1].Term
	}

	if rng.IntN(3) == 0 {
		next.HardState.Term += uint64(rng.IntN(3))
		next.HardState.Vote = raft.NodeID(rng.IntN(4))
	}
	switch rng.IntN(8) {
	case 0: // compact the log up to some entry
		next.Base.Index += uint64(rng.IntN(len(st.Entries) + 1))
		next.Base.Term = termAt(next.Base.Index)
		next.Entries = next.Entries[next.Base.Index-st.Base.Index:]
		return next, func(w *wal.WAL) error { return w.Reset(next.Base, next.HardState, next.Entries) }
	case 1: // install a snapshot that is ahead of the log
		if rng.IntN(3) == 0 {
			next.Base = wal.Position{Index: last + 1 + uint64(rng.IntN(5)), Term: termAt(last) + uint64(rng.IntN(2))}
			next.Entries = nil
			return next, func(w *wal.WAL) error { return w.Reset(next.Base, next.HardState, nil) }
		}
	}

	var hs *raft.HardState
	if next.HardState != st.HardState {
		hs = &next.HardState
	}
	first := last + 1
	if len(st.Entries) > 0 && rng.IntN(4) == 0 {
		first = st.Base.Index + 1 + uint64(rng.IntN(len(st.Entries)))
	}
	term := termAt(first - 1)
	var entries []raft.Entry
	for range rng.IntN(4) {
		term += uint64(rng.IntN(5) / 4)
		e := raft.Entry{Index: first + uint64(len(entries)), Term: term, Type: raft.EntryType(rng.IntN(2))}
		switch rng.IntN(8) {
		case 0: // long enough to touch several sectors
			e.Data = make([]byte, rng.IntN(3000))
			for i := range e.Data {
				e.Data[i] = byte(rng.Uint32())
			}
		case 1: // a piece of the log itself
			names, _ := d.List()
			if len(names) > 0 {
				e.Data, _ = d.ReadFile(names[rng.IntN(len(names))])
				e.Data = e.Data[:min(len(e.Data), 2000)]
			}
		default:
			e.Data = make([]byte, rng.IntN(40))
		}
		entries = append(entries, e)
	}
	if len(entries) > 0 {
		next.Entries = append(next.Entries[:first-st.Base.Index-1], entries...)
	}
	return next, func(w *wal.WAL) error { return w.Save(hs, entries) }
}

// crashRun makes random changes to a log while the machine crashes: during
// operation crashAt, and after that at random. After each crash it opens the
// log again and compares it with what was confirmed. The error describes the
// first promise that was broken. crashes is how often the machine went down.
func crashRun(seed uint64, crashAt int, ignoreSync bool) (crashes int, err error) {
	changes := rand.New(rand.NewPCG(seed, 0))
	faults := rand.New(rand.NewPCG(seed, uint64(crashAt)))
	d := simdisk.New(faults.IntN)
	d.IgnoreSync(ignoreSync)
	d.CrashAfter(crashAt)
	opts := wal.Options{SegmentBytes: int64(1 + changes.IntN(1500))}

	// allowed holds every state in which the log may be found. There are two
	// when a crash interrupted a change: it may have been made or not. There
	// is one in all other cases.
	allowed := []wal.State{{}}
	var w *wal.WAL
	for step := 0; step < 14 || w == nil; {
		if w == nil {
			var st wal.State
			w, st, err = wal.Open(d, opts)
			if d.Crashed() {
				w = nil
				crashes++
				d.Restart()
				continue
			}
			if err != nil {
				return crashes, fmt.Errorf("Open: %w", err)
			}
			found := slices.IndexFunc(allowed, func(want wal.State) bool { return sameState(st, want) == nil })
			if found < 0 {
				return crashes, sameState(st, allowed[0])
			}
			// From here on this is a fact. A second crash must not turn it
			// into the other possibility.
			allowed = allowed[found : found+1]
			if crashes > 0 && faults.IntN(4) == 0 {
				d.Crash()
				crashes++
				d.Restart()
				w = nil
			} else if crashes > 0 && faults.IntN(2) == 0 {
				d.CrashAfter(1 + faults.IntN(20))
			}
			continue
		}

		step++
		next, change := randomChange(changes, d, allowed[0])
		err := change(w)
		if err == nil {
			allowed = []wal.State{next}
			continue
		}
		if !errors.Is(err, simdisk.ErrCrashed) {
			return crashes, fmt.Errorf("step %d: %w", step, err)
		}
		if again := w.Save(&raft.HardState{Term: 1 << 40}, nil); again != err {
			return crashes, fmt.Errorf("Save after a failure returned %v", again)
		}
		allowed = []wal.State{allowed[0], next}
		crashes++
		d.Restart()
		w = nil
		if faults.IntN(2) == 0 {
			d.CrashAfter(1 + faults.IntN(8))
		}
	}

	d.Crash()
	d.Restart()
	_, st, err := wal.Open(d, opts)
	if err != nil {
		return crashes, fmt.Errorf("last Open: %w", err)
	}
	return crashes, sameState(st, allowed[0])
}

// TestCrashAtEveryOperation is the central test of this package. It plays the
// same random history again and again and crashes one operation later each time,
// until the history finishes before the crash comes.
func TestCrashAtEveryOperation(t *testing.T) {
	seeds := uint64(100)
	if testing.Short() {
		seeds = 20
	}
	runs := 0
	for seed := range seeds {
		for crashAt := 1; ; crashAt++ {
			crashes, err := crashRun(seed, crashAt, false)
			if err != nil {
				t.Fatalf("seed %d, crash at operation %d: %v", seed, crashAt, err)
			}
			runs++
			if crashes == 0 {
				break
			}
		}
	}
	t.Logf("%d histories", runs)
}

// The test above is only worth something if it notices a missing sync.
func TestCrashTestNoticesMissingSync(t *testing.T) {
	caught := 0
	const runs = 200
	for seed := range uint64(runs) {
		if _, err := crashRun(seed, 20, true); err != nil {
			caught++
		}
	}
	if caught < runs/2 {
		t.Errorf("only %d of %d runs without syncs broke a promise", caught, runs)
	}
}
