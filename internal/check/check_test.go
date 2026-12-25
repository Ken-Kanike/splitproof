package check

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

var none = Value{}

func val(s string) Value { return Value{Present: true, Data: s} }

func get(client int, call, ret int64, out Value) Op {
	return Op{Client: client, Kind: Get, Key: "x", Call: call, Return: ret, Out: out}
}

func put(client int, call, ret int64, arg string) Op {
	return Op{Client: client, Kind: Put, Key: "x", Call: call, Return: ret, Arg: arg}
}

func del(client int, call, ret int64) Op {
	return Op{Client: client, Kind: Delete, Key: "x", Call: call, Return: ret}
}

func cas(client int, call, ret int64, expect Value, arg string, swapped bool) Op {
	return Op{Client: client, Kind: CAS, Key: "x", Call: call, Return: ret, Expect: expect, Arg: arg, Swapped: swapped}
}

// lost returns op as its client sees it when no answer arrives. The leftovers
// in the result fields must not influence the verdict.
func lost(op Op) Op {
	op.Unknown = true
	op.Return, op.Out, op.Swapped = -7, val("junk"), true
	return op
}

func TestHistories(t *testing.T) {
	tests := []struct {
		name string
		ops  []Op
		want Verdict
	}{
		{"empty", nil, Consistent},

		// One client at a time.
		{"read of a new key", []Op{get(1, 1, 2, none)}, Consistent},
		{"read your own write", []Op{put(1, 1, 2, "a"), get(1, 3, 4, val("a"))}, Consistent},
		{"empty string is not absent", []Op{put(1, 1, 2, ""), get(1, 3, 4, none)}, Violation},
		{"absent ignores stray data", []Op{get(1, 1, 2, Value{Data: "a"})}, Consistent},
		{"stale read", []Op{
			put(1, 1, 2, "a"), put(1, 3, 4, "b"), get(2, 5, 6, val("a")),
		}, Violation},
		{"lost write", []Op{put(1, 1, 2, "a"), get(2, 3, 4, none)}, Violation},
		{"value never written", []Op{put(1, 1, 2, "a"), get(2, 3, 4, val("z"))}, Violation},
		{"value from the future", []Op{get(1, 1, 2, val("a")), put(2, 3, 4, "a")}, Violation},
		{"same value written again", []Op{
			put(1, 1, 2, "a"), put(1, 3, 4, "b"), put(1, 5, 6, "a"), get(1, 7, 8, val("a")),
		}, Consistent},

		// Delete.
		{"delete", []Op{put(1, 1, 2, "a"), del(1, 3, 4), get(1, 5, 6, none)}, Consistent},
		{"delete of a missing key", []Op{del(1, 1, 2), get(1, 3, 4, none)}, Consistent},
		{"read after delete", []Op{put(1, 1, 2, "a"), del(1, 3, 4), get(1, 5, 6, val("a"))}, Violation},

		// Compare-and-swap.
		{"swap", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("a"), "b", true), get(1, 5, 6, val("b")),
		}, Consistent},
		{"swap that had no effect", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("a"), "b", true), get(1, 5, 6, val("a")),
		}, Violation},
		{"swap of the wrong value", []Op{put(1, 1, 2, "a"), cas(1, 3, 4, val("b"), "c", true)}, Violation},
		{"refused swap", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("b"), "c", false), get(1, 5, 6, val("a")),
		}, Consistent},
		{"refused swap that should have worked", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("a"), "b", false),
		}, Violation},
		{"refused swap that took effect", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("b"), "c", false), get(1, 5, 6, val("c")),
		}, Violation},
		{"swap for the same value", []Op{
			put(1, 1, 2, "a"), cas(1, 3, 4, val("a"), "a", true), get(1, 5, 6, val("a")),
		}, Consistent},
		{"create if absent", []Op{cas(1, 1, 2, none, "a", true), get(1, 3, 4, val("a"))}, Consistent},
		{"create over an existing key", []Op{put(1, 1, 2, "a"), cas(1, 3, 4, none, "b", true)}, Violation},
		{"create refused on an existing key", []Op{put(1, 1, 2, "a"), cas(1, 3, 4, none, "b", false)}, Consistent},
		{"create refused on a missing key", []Op{cas(1, 1, 2, none, "a", false)}, Violation},
		{"create after delete", []Op{
			put(1, 1, 2, "a"), del(1, 3, 4), cas(1, 5, 6, none, "b", true),
		}, Consistent},
		{"create expects absent, not empty", []Op{
			put(1, 1, 2, ""), cas(1, 3, 4, none, "b", true),
		}, Violation},
		{"two clients win the same lock", []Op{
			cas(1, 1, 4, none, "one", true), cas(2, 2, 3, none, "two", true),
		}, Violation},
		{"one client wins the lock", []Op{
			cas(1, 1, 4, none, "one", false), cas(2, 2, 3, none, "two", true),
		}, Consistent},

		// Overlapping operations.
		{"overlapping read sees the old value", []Op{
			put(1, 1, 4, "a"), get(2, 2, 3, none),
		}, Consistent},
		{"overlapping read sees the new value", []Op{
			put(1, 1, 4, "a"), get(2, 2, 3, val("a")),
		}, Consistent},
		{"overlapping writes in either order", []Op{
			put(1, 1, 4, "a"), put(2, 2, 3, "b"), get(3, 5, 6, val("a")),
		}, Consistent},
		{"readers disagree on the order of writes", []Op{
			put(1, 1, 3, "a"), put(2, 2, 4, "b"), get(3, 5, 6, val("a")), get(4, 7, 8, val("b")),
		}, Violation},
		{"old value read after the new one", []Op{
			put(1, 1, 2, "a"), put(1, 3, 10, "b"),
			get(2, 4, 5, val("b")), get(3, 6, 7, val("a")),
		}, Violation},
		{"old value read alongside the new one", []Op{
			put(1, 1, 2, "a"), put(1, 3, 10, "b"),
			get(2, 4, 6, val("b")), get(3, 5, 7, val("a")),
		}, Consistent},
		{"touching times count as overlapping", []Op{
			put(1, 1, 3, "a"), get(2, 3, 4, none),
		}, Consistent},

		// Writes whose outcome the client never learned.
		{"lost write shows up", []Op{lost(put(1, 1, 0, "a")), get(2, 2, 3, val("a"))}, Consistent},
		{"lost write shows up late", []Op{
			lost(put(1, 1, 0, "a")), get(2, 2, 3, none), get(2, 4, 5, none), get(2, 6, 7, val("a")),
		}, Consistent},
		{"lost write never shows up", []Op{
			lost(put(1, 1, 0, "a")), get(2, 2, 3, none), get(2, 4, 5, none),
		}, Consistent},
		{"lost write seen and then gone", []Op{
			lost(put(1, 1, 0, "a")), get(2, 2, 3, val("a")), get(2, 4, 5, none),
		}, Violation},
		{"lost write seen before it was sent", []Op{
			get(2, 1, 2, val("a")), lost(put(1, 3, 0, "a")),
		}, Violation},
		{"lost write applied twice", []Op{
			lost(put(1, 1, 0, "a")), put(2, 2, 3, "b"),
			get(3, 4, 5, val("a")), put(2, 6, 7, "c"), get(3, 8, 9, val("a")),
		}, Violation},
		{"two lost writes of one value", []Op{
			lost(put(1, 1, 0, "a")), lost(put(4, 2, 0, "a")), put(2, 3, 4, "b"),
			get(3, 5, 6, val("a")), put(2, 7, 8, "c"), get(3, 9, 10, val("a")),
		}, Consistent},
		{"second lost write sent too late", []Op{
			lost(put(1, 1, 0, "a")), put(2, 3, 4, "b"),
			get(3, 5, 6, val("a")), put(2, 7, 8, "c"), get(3, 9, 10, val("a")), lost(put(4, 11, 0, "a")),
		}, Violation},
		{"lost delete explains a missing key", []Op{
			put(1, 1, 2, "a"), lost(del(2, 3, 0)), get(3, 4, 5, none),
		}, Consistent},
		{"lost swap takes effect", []Op{
			put(1, 1, 2, "a"), lost(cas(2, 3, 0, val("a"), "b", false)), get(3, 4, 5, val("b")),
		}, Consistent},
		{"lost swap cannot take effect", []Op{
			put(1, 1, 2, "a"), lost(cas(2, 3, 0, val("z"), "b", false)), get(3, 4, 5, val("b")),
		}, Violation},
		{"lost swap is harmless when it does not match", []Op{
			put(1, 1, 2, "a"), lost(cas(2, 3, 0, val("z"), "b", false)), get(3, 4, 5, val("a")),
		}, Consistent},
		{"chain of lost swaps", []Op{
			lost(cas(1, 1, 0, val("b"), "c", false)), lost(cas(2, 2, 0, val("a"), "b", false)),
			lost(cas(3, 3, 0, none, "a", false)), get(4, 4, 5, val("c")),
		}, Consistent},
		{"chain of lost swaps with a missing part", []Op{
			lost(cas(1, 1, 0, val("b"), "c", false)),
			lost(cas(3, 3, 0, none, "a", false)), get(4, 4, 5, val("c")),
		}, Violation},
		{"lost swaps in a circle", []Op{
			lost(cas(1, 1, 0, val("b"), "a", false)), lost(cas(2, 2, 0, val("a"), "b", false)),
			get(4, 4, 5, val("a")),
		}, Violation},
		{"lost write explains a refused swap", []Op{
			put(1, 1, 2, "a"), lost(put(2, 3, 0, "b")), cas(3, 4, 5, val("a"), "c", false),
		}, Consistent},
		{"lost write of the same value does not", []Op{
			put(1, 1, 2, "a"), lost(put(2, 3, 0, "a")), cas(3, 4, 5, val("a"), "c", false),
		}, Violation},
		{"lost swap for the same value does not", []Op{
			put(1, 1, 2, "a"), lost(cas(2, 3, 0, val("a"), "a", false)), cas(3, 4, 5, val("a"), "c", false),
		}, Violation},
		{"lost read says nothing", []Op{lost(get(1, 1, 0, val("z"))), get(2, 2, 3, none)}, Consistent},
		{"nothing but lost operations", []Op{lost(put(1, 1, 0, "a")), lost(get(2, 2, 0, none))}, Consistent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Check(tt.ops, 0)
			if r.Verdict != tt.want {
				t.Fatalf("got %v, want %v\n%s", r.Verdict, tt.want, r.Explain())
			}
			if got := CheckKey(tt.ops, 0); !reflect.DeepEqual(got, r) {
				t.Errorf("CheckKey and Check disagree:\n%+v\n%+v", got, r)
			}
			checkEvidence(t, r)
		})
	}
}

// Every lost write can be used only once, so it matters which one the search
// takes when several would do. In these histories only one choice works out.
func TestLostWritesAreScarce(t *testing.T) {
	refused := func(call int64, expect string) Op { return cas(1, call, call+1, val(expect), "new", false) }
	lostPut := func(arg string) Op { return lost(put(2, 0, 0, arg)) }
	lostSwap := func(from, to string) Op { return lost(cas(2, 0, 0, val(from), to, false)) }
	tests := []struct {
		name string
		lost []Op // all needed, or just there to mislead
		more []Op // never applicable
		ops  []Op
	}{
		{
			"value is read later",
			[]Op{lostPut("a"), lostPut("b")},
			[]Op{lostSwap("never", "a"), lostSwap("never", "b")},
			[]Op{put(1, 10, 11, "c"), refused(12, "c"), put(1, 14, 15, "c"), get(1, 16, 17, val("a"))},
		},
		{
			"value is refused later",
			[]Op{lostPut("a"), lostPut("b")},
			nil,
			[]Op{put(1, 10, 11, "c"), refused(12, "c"), put(1, 14, 15, "a"), refused(16, "a")},
		},
		{
			"value is needed by another lost swap",
			[]Op{lostPut("a"), lostPut("b"), lostSwap("a", "r")},
			nil,
			[]Op{put(1, 10, 11, "c"), refused(12, "c"), put(1, 14, 15, "c"), get(1, 16, 17, val("r"))},
		},
		{
			"swap works in one place only",
			[]Op{lostPut("a"), lostSwap("c", "b")},
			nil,
			[]Op{put(1, 10, 11, "c"), refused(12, "c"), put(1, 14, 15, "d"), refused(16, "d")},
		},
		{
			"swap would lead in a circle",
			[]Op{lostPut("a"), lostSwap("a", "b"), lostSwap("b", "r")},
			[]Op{lostSwap("b", "a")},
			[]Op{put(1, 10, 11, "c"), get(1, 12, 13, val("r"))},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			history := func(lost []Op) []Op {
				lost = slices.Clone(lost)
				for i := range lost {
					lost[i].Call = int64(i + 1)
				}
				return append(lost, tt.ops...)
			}
			for range 2 { // the search must not depend on which one it finds first
				if r := Check(history(slices.Concat(tt.lost, tt.more)), 0); r.Verdict != Consistent {
					t.Errorf("got %v\n%s", r.Verdict, r.Explain())
				}
				for i := range tt.lost {
					rest := slices.Delete(slices.Clone(tt.lost), i, i+1)
					if r := Check(history(slices.Concat(rest, tt.more)), 0); r.Verdict != Violation {
						t.Errorf("without %s: got %v", describe(tt.lost[i]), r.Verdict)
					}
				}
				slices.Reverse(tt.lost)
				slices.Reverse(tt.more)
			}
		})
	}
}

// checkEvidence verifies that a violating result is what it claims to be: a
// history that fails, but only because of its very last answer.
func checkEvidence(t *testing.T, r Result) {
	t.Helper()
	if r.Verdict != Violation {
		if r.Ops != nil {
			t.Errorf("%v result carries a history", r.Verdict)
		}
		return
	}
	if !slices.IsSortedFunc(r.Ops, func(a, b Op) int { return int(a.Call - b.Call) }) {
		t.Errorf("history is not sorted by Call: %+v", r.Ops)
	}
	if again := CheckKey(r.Ops, 0); !reflect.DeepEqual(again, r) {
		t.Errorf("the failing prefix does not fail in the same way:\n%+v\n%+v", again, r)
	}
	last := -1
	for i, op := range r.Ops {
		if !op.Unknown && (last < 0 || op.Return > r.Ops[last].Return) {
			last = i
		}
	}
	// Take the answer back rather than the whole operation: when a swap that
	// others saw the effect of is reported as refused, the answer is the
	// problem, and without the swap itself the reads would be impossible too.
	unanswered := slices.Clone(r.Ops)
	unanswered[last].Unknown = true
	if v := CheckKey(unanswered, 0).Verdict; v != Consistent {
		t.Errorf("still %v without the last answer:\n%s", v, r.Explain())
	}
}

func TestViolationIsReportedForTheFirstFailingKey(t *testing.T) {
	onKey := func(key string, ops ...Op) []Op {
		for i := range ops {
			ops[i].Key = key
		}
		return ops
	}
	good := func(key string) []Op { return onKey(key, put(1, 1, 2, "a"), get(1, 3, 4, val("a"))) }
	bad := func(key string) []Op { return onKey(key, put(1, 1, 2, "a"), get(1, 3, 4, val("b"))) }
	// Two steps are enough for the keys above, but not for this one.
	slow := func(key string) []Op {
		return onKey(key, put(1, 1, 2, "a"), put(1, 3, 4, "b"), put(1, 5, 6, "c"), put(1, 7, 8, "d"))
	}
	tests := []struct {
		name    string
		history [][]Op
		want    Verdict
		key     string
	}{
		{"all fine", [][]Op{good("a"), good("b")}, Consistent, ""},
		{"first of two", [][]Op{bad("d"), good("a"), bad("b"), good("c")}, Violation, "b"},
		{"keys are independent", [][]Op{onKey("a", put(1, 1, 2, "v")), onKey("b", get(1, 3, 4, none))}, Consistent, ""},
		{"out of steps", [][]Op{slow("c"), slow("b"), good("a")}, Inconclusive, "b"},
		{"violation beats out of steps", [][]Op{slow("a"), bad("b")}, Violation, "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Check(slices.Concat(tt.history...), 2)
			if r.Verdict != tt.want || r.Key != tt.key {
				t.Errorf("got %v on key %q, want %v on key %q", r.Verdict, r.Key, tt.want, tt.key)
			}
			for _, op := range r.Ops {
				if op.Key != r.Key {
					t.Errorf("history of key %q contains %+v", r.Key, op)
				}
			}
		})
	}
}

func TestPrefixIsCutAtTheFirstImpossibleAnswer(t *testing.T) {
	ops := []Op{
		put(1, 1, 2, "a"),
		put(1, 3, 20, "b"),      // still running when things go wrong
		get(2, 4, 21, val("b")), // same, and a read, so of no interest
		cas(3, 5, 22, none, "", false),
		get(4, 6, 7, val("a")),
		get(4, 8, 9, val("z")),
		put(4, 10, 11, "c"),
		get(4, 12, 13, val("y")), // a second problem, which comes too late
	}
	want := []Op{
		put(1, 1, 2, "a"),
		{Client: 1, Kind: Put, Key: "x", Arg: "b", Call: 3, Unknown: true},
		{Client: 3, Kind: CAS, Key: "x", Call: 5, Unknown: true},
		get(4, 6, 7, val("a")),
		get(4, 8, 9, val("z")),
	}
	slices.Reverse(ops)
	before := slices.Clone(ops)
	r := CheckKey(ops, 0)
	if r.Verdict != Violation || !reflect.DeepEqual(r.Ops, want) {
		t.Errorf("got %v:\n%+v\nwant:\n%+v", r.Verdict, r.Ops, want)
	}
	if !reflect.DeepEqual(ops, before) {
		t.Error("CheckKey changed its input")
	}
	checkEvidence(t, r)
}

func TestMalformedOperationsPanic(t *testing.T) {
	tests := []struct {
		name string
		op   Op
		want string
	}{
		{"returns before the call", put(3, 5, 4, "a"), "client 3: operation on key \"x\" was called at 5 but returned at 4"},
		{"returns at the call", get(3, 5, 5, none), "called at 5 but returned at 5"},
		{"unknown kind", Op{Client: 3, Kind: CAS + 1, Key: "x", Call: 1, Return: 2}, "unknown operation kind 4"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if msg, _ := recover().(string); !strings.Contains(msg, tt.want) {
					t.Errorf("panic message %q does not mention %q", msg, tt.want)
				}
			}()
			Check([]Op{put(1, 1, 2, "a"), tt.op}, 0)
		})
	}
}

func TestExplain(t *testing.T) {
	stale := Check([]Op{
		put(1, 1, 2, "a"),
		lost(del(3, 3, 0)),
		put(1, 4, 7, "b"),
		cas(2, 5, 6, none, "c", false),
		get(2, 8, 9, val("a")),
	}, 0)

	tests := []struct {
		name string
		r    Result
		want string
	}{
		{"consistent", Result{}, "every answer fits a valid order\n"},
		{"inconclusive", Result{Verdict: Inconclusive, Key: "x"},
			"key \"x\": gave up before finding a valid order or ruling one out\n"},
		{"stale read", stale, `
key "x": no order of these operations explains every answer

  client 1  1..2  []         put "a" -> ok
  client 3  3..?    [~~~~~~  delete -> no answer
  client 1  4..7     [==]    put "b" -> ok
  client 2  5..6      []     cas (absent) to "c" -> not swapped
  client 2  8..9         []  get -> "a"

No order is left once this answer arrives at time 9:
  client 2: get -> "a"
`},
		{"never written", Check([]Op{lost(put(1, 1, 0, "a")), get(2, 2, 3, val("z"))}, 0), `
key "x": no order of these operations explains every answer

  client 1  1..?  [~~  put "a" -> no answer
  client 2  2..3   []  get -> "z"

No order is left once this answer arrives at time 3:
  client 2: get -> "z"
Nothing in this history ever wrote "z".
`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.r.Explain(); got != strings.TrimPrefix(tt.want, "\n") {
				t.Errorf("got:\n%s\nwant:\n%s", got, tt.want)
			}
		})
	}
}

func TestExplainShortensLongHistories(t *testing.T) {
	ops := []Op{put(1, 1, 2, "first"), put(1, 3, 4, "old")}
	for i := int64(5); i < 100; i += 2 {
		ops = append(ops, put(1, i, i+1, strings.Repeat("\u00fc", 100)))
	}
	ops = append(ops, get(2, 101, 102, val("old")))
	text := Check(ops, 0).Explain()

	for _, want := range []string{
		"  (1 not shown)",  // "first"
		"  (29 not shown)", // between "old" and the end
		`put "old" -> ok`,  // the write that the answer refers to
		`put "` + strings.Repeat("\u00fc", 20) + `"... (200 bytes) -> ok`,
		`get -> "old"`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("%q is missing", want)
		}
	}
	if n := strings.Count(text, "\n"); n > 30 {
		t.Errorf("explanation has %d lines", n)
	}
	if t.Failed() {
		t.Log(text)
	}
}

func TestVerdictString(t *testing.T) {
	for v, want := range map[Verdict]string{
		Consistent: "consistent", Violation: "violation", Inconclusive: "inconclusive", 9: "Verdict(9)",
	} {
		if got := v.String(); got != want {
			t.Errorf("Verdict %d prints as %q, want %q", uint8(v), got, want)
		}
	}
}
