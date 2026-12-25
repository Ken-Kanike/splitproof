package raft

import (
	"reflect"
	"testing"
)

// entriesOf builds a log whose entry i+1 has the i-th given term.
func entriesOf(terms ...uint64) []Entry {
	var es []Entry
	for i, t := range terms {
		es = append(es, Entry{Term: t, Index: uint64(i) + 1})
	}
	return es
}

func logOf(terms ...uint64) *raftLog {
	l := &raftLog{}
	l.append(entriesOf(terms...)...)
	return l
}

func (l *raftLog) terms() []uint64 {
	ts := []uint64{}
	for _, e := range l.entries {
		ts = append(ts, e.Term)
	}
	return ts
}

func TestLogTerm(t *testing.T) {
	l := &raftLog{offset: 5, offsetTerm: 2}
	l.append(Entry{Term: 3, Index: 6}, Entry{Term: 4, Index: 7})
	for _, tc := range []struct {
		index, term uint64
		ok          bool
	}{
		{4, 0, false}, {5, 2, true}, {6, 3, true}, {7, 4, true}, {8, 0, false},
	} {
		term, ok := l.term(tc.index)
		if term != tc.term || ok != tc.ok {
			t.Errorf("term(%d) = %d, %v; want %d, %v", tc.index, term, ok, tc.term, tc.ok)
		}
	}
}

func TestLogIsUpToDate(t *testing.T) {
	l := logOf(1, 1, 3)
	for _, tc := range []struct {
		name        string
		index, term uint64
		want        bool
	}{
		{"same log", 3, 3, true},
		{"longer, same term", 4, 3, true},
		{"shorter, same term", 2, 3, false},
		{"shorter, newer term", 1, 4, true},
		{"longer, older term", 9, 2, false},
	} {
		if got := l.isUpToDate(tc.index, tc.term); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestLogMerge(t *testing.T) {
	for _, tc := range []struct {
		name    string
		have    []uint64
		prev    uint64
		add     []uint64 // terms of the entries after prev
		want    []uint64
		wantRet uint64
	}{
		{"extend", []uint64{1, 1}, 2, []uint64{2, 2}, []uint64{1, 1, 2, 2}, 4},
		{"already present", []uint64{1, 1, 2}, 1, []uint64{1}, []uint64{1, 1, 2}, 2},
		{"overlap and extend", []uint64{1, 1, 2}, 1, []uint64{1, 2, 2}, []uint64{1, 1, 2, 2}, 4},
		{"replace conflicting suffix", []uint64{1, 1, 1, 1}, 1, []uint64{1, 3}, []uint64{1, 1, 3}, 3},
		{"heartbeat-like empty append", []uint64{1, 1}, 1, nil, []uint64{1, 1}, 1},
	} {
		l := logOf(tc.have...)
		var es []Entry
		for i, term := range tc.add {
			es = append(es, Entry{Term: term, Index: tc.prev + uint64(i) + 1})
		}
		if got := l.merge(tc.prev, es); got != tc.wantRet {
			t.Errorf("%s: returned %d, want %d", tc.name, got, tc.wantRet)
		}
		if got := l.terms(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: log is %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestReplacingASuffixMakesItUnstableAgain(t *testing.T) {
	l := logOf(1, 1, 1)
	l.stable = 3
	l.append(Entry{Term: 2, Index: 2})
	if l.stable != 1 {
		t.Fatalf("stable = %d, want 1", l.stable)
	}
	if got := l.unstable(); len(got) != 1 || got[0].Term != 2 {
		t.Fatalf("unstable = %v", got)
	}
}

func TestReplacingASuffixLeavesEarlierSlicesAlone(t *testing.T) {
	l := logOf(1, 1, 1)
	before := l.entries
	l.append(Entry{Term: 2, Index: 2})
	if before[1].Term != 1 {
		t.Fatal("append changed entries that were handed out earlier")
	}
}

func TestSliceLimits(t *testing.T) {
	l := &raftLog{}
	for i := uint64(1); i <= 5; i++ {
		l.append(Entry{Term: 1, Index: i, Data: make([]byte, 100)})
	}
	if got := len(l.slice(1, 3, maxInt)); got != 3 {
		t.Errorf("entry limit: got %d entries, want 3", got)
	}
	if got := len(l.slice(1, 10, 250)); got != 2 {
		t.Errorf("byte limit: got %d entries, want 2", got)
	}
	if got := len(l.slice(1, 10, 1)); got != 1 {
		t.Errorf("an oversized entry must still be sent: got %d entries, want 1", got)
	}
	if got := l.slice(6, 10, maxInt); got != nil {
		t.Errorf("past the end: got %v", got)
	}
}

func mustPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s did not panic", what)
		}
	}()
	f()
}

func TestLogRefusesToBreakItsOwnRules(t *testing.T) {
	l := logOf(1, 1, 1)
	l.commitTo(2)
	mustPanic(t, "overwriting a committed entry", func() { l.append(Entry{Term: 2, Index: 2}) })
	mustPanic(t, "leaving a gap", func() { l.append(Entry{Term: 2, Index: 5}) })
	mustPanic(t, "committing past the end", func() { l.commitTo(4) })
	l.commitTo(1)
	if l.committed != 2 {
		t.Errorf("commit index went backwards to %d", l.committed)
	}
}
