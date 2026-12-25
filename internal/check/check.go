package check

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sort"
)

// Kind says what an operation asked the database to do.
type Kind uint8

const (
	Get Kind = iota
	Put
	Delete
	CAS
)

// Value is a register's content; Present=false means the key does not exist.
type Value struct {
	Present bool
	Data    string
}

// Op is one client operation: what was asked, when, and what came back.
type Op struct {
	Client int
	Kind   Kind
	Key    string
	Arg    string // Put, CAS: the new value
	Expect Value  // CAS: the value required for the swap (Present=false: key must not exist)

	// Call and Return come from a single strictly increasing counter. An
	// operation A precedes B only if A.Return < B.Call.
	Call   int64
	Return int64

	// Unknown means the client never learned the outcome, for example because
	// of a timeout or a lost connection. The operation may take effect at any
	// time after Call, or never. Return and the result fields are ignored.
	Unknown bool

	Out     Value // Get: value read
	Swapped bool  // CAS: whether it swapped
}

// Verdict is the outcome of a check.
type Verdict uint8

const (
	Consistent   Verdict = iota // a valid order exists for every key
	Violation                   // some key has no valid order
	Inconclusive                // the step budget ran out first
)

func (v Verdict) String() string {
	switch v {
	case Consistent:
		return "consistent"
	case Violation:
		return "violation"
	case Inconclusive:
		return "inconclusive"
	}
	return fmt.Sprintf("Verdict(%d)", uint8(v))
}

// Result is a verdict together with the evidence for it.
type Result struct {
	Verdict Verdict

	// Key is the first key, in sorted order, that has no valid order. If there
	// is none, it is the first key whose search ran out of steps.
	Key string

	// Ops is set for a Violation. It holds the key's history up to and
	// including the earliest answer that leaves no valid order, sorted by Call.
	// Operations that were still running at that point are marked Unknown and
	// carry no result. Reads without an answer say nothing and are left out.
	Ops []Op
}

// defaultMaxSteps keeps a hopeless search to a second or two and about a
// hundred megabytes. Ordinary histories need about one step per operation.
const defaultMaxSteps = 1_000_000

// Check splits the history by key and searches each for a valid order.
//
// maxSteps bounds the work of a single search; 0 means a sensible default. A
// key that fails is searched a few more times, each time under the same bound,
// to find the smallest failing prefix. A violation of any key is reported in
// preference to a key that was merely inconclusive.
//
// Check panics if an operation is malformed, such as one that returned before
// it was called.
func Check(history []Op, maxSteps int) Result {
	byKey := make(map[string][]Op)
	for _, op := range history {
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	var result Result
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		r := CheckKey(byKey[key], maxSteps)
		if r.Verdict == Violation {
			return r
		}
		if result.Verdict == Consistent {
			result = r
		}
	}
	return result
}

// CheckKey is Check for the operations of a single key. The caller guarantees
// that all of them have the same Key.
func CheckKey(ops []Op, maxSteps int) Result {
	if maxSteps <= 0 {
		maxSteps = defaultMaxSteps
	}
	for _, op := range ops {
		validate(op)
	}

	ops = slices.Clone(ops)
	slices.SortStableFunc(ops, func(a, b Op) int {
		return cmp.Or(cmp.Compare(a.Call, b.Call), cmp.Compare(a.Client, b.Client))
	})
	switch v, frontier := search(ops, maxSteps); v {
	case Consistent:
		return Result{}
	case Violation:
		return Result{Verdict: v, Key: ops[0].Key, Ops: failingPrefix(ops, maxSteps, frontier)}
	default:
		return Result{Verdict: v, Key: ops[0].Key}
	}
}

func validate(op Op) {
	if op.Kind > CAS {
		panic(fmt.Sprintf("check: client %d: unknown operation kind %d on key %q", op.Client, op.Kind, op.Key))
	}
	if !op.Unknown && op.Return <= op.Call {
		panic(fmt.Sprintf("check: client %d: operation on key %q was called at %d but returned at %d",
			op.Client, op.Key, op.Call, op.Return))
	}
}

// failingPrefix returns the shortest prefix of a violating history that is
// still a violation.
//
// Once a prefix has no valid order, no longer prefix has one either: an order
// for the longer one could be cut short to serve the shorter one. That makes a
// binary search over the return times possible. A prefix whose search runs out
// of steps is treated as not failing, so the result is always a proven
// violation, though in that case perhaps not the shortest.
//
// Searching a prefix that fails takes much longer than one that does not. The
// frontier of the full search is usually the right answer or close to it, so
// starting there avoids most of the slow ones.
func failingPrefix(ops []Op, maxSteps int, frontier int64) []Op {
	var returns []int64
	for _, op := range ops {
		if !op.Unknown {
			returns = append(returns, op.Return)
		}
	}
	slices.Sort(returns)
	fails := func(i int) bool {
		v, _ := search(historyAt(ops, returns[i]), maxSteps)
		return v == Violation
	}

	// The prefix ending at returns[high] fails throughout.
	low, high := 0, len(returns)-1
	if i, _ := slices.BinarySearch(returns, frontier); i < high {
		if fails(i) {
			high = i
		} else {
			low = i + 1
		}
	}
	high = low + sort.Search(high-low, func(i int) bool { return fails(low + i) })
	return historyAt(ops, returns[high])
}

// historyAt returns what was known at the given time: operations called later
// are dropped, and those still running become Unknown.
func historyAt(ops []Op, time int64) []Op {
	var known []Op
	for _, op := range ops {
		if op.Call > time {
			break // ops are sorted by Call
		}
		if op.Unknown || op.Return > time {
			if op.Kind == Get {
				continue
			}
			op.Unknown = true
			op.Return, op.Out, op.Swapped = 0, Value{}, false
		}
		known = append(known, op)
	}
	return known
}
