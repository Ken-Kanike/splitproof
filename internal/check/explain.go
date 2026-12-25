package check

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"unicode/utf8"
)

const (
	maxShownOps   = 20 // operations in a timeline, not counting the write that is looked up
	maxShownBytes = 40 // bytes of a value
)

// Explain renders a violation as a readable timeline, one line per operation.
// A long history is cut down to its end, where the problem is, plus the write
// that the failing answer refers to. The same Result always gives the same
// text.
func (r Result) Explain() string {
	switch {
	case r.Verdict == Consistent:
		return "every answer fits a valid order\n"
	case r.Verdict == Inconclusive:
		return fmt.Sprintf("key %q: gave up before finding a valid order or ruling one out\n", r.Key)
	case len(r.Ops) == 0:
		return fmt.Sprintf("key %q: no valid order exists\n", r.Key)
	}

	// The history is the shortest one that fails, so the last answer in it is
	// the one that cannot be explained.
	culprit := 0
	for i, op := range r.Ops {
		if !op.Unknown && (r.Ops[culprit].Unknown || op.Return > r.Ops[culprit].Return) {
			culprit = i
		}
	}
	shown := r.pick(culprit)

	var b strings.Builder
	fmt.Fprintf(&b, "key %q: no order of these operations explains every answer\n\n", r.Key)
	r.timeline(&b, shown)
	op := r.Ops[culprit]
	fmt.Fprintf(&b, "\nNo order is left once this answer arrives at time %d:\n", op.Return)
	fmt.Fprintf(&b, "  client %d: %s\n", op.Client, describe(op))
	if v, ok := observed(op); ok && v.Present && lastWrite(r.Ops, len(r.Ops), v) < 0 {
		fmt.Fprintf(&b, "Nothing in this history ever wrote %s.\n", quote(v))
	}
	return b.String()
}

// pick returns the indexes of the operations worth showing, in order.
func (r Result) pick(culprit int) []int {
	start := max(0, len(r.Ops)-maxShownOps)
	var shown []int
	for i := start; i < len(r.Ops); i++ {
		shown = append(shown, i)
	}
	if v, ok := observed(r.Ops[culprit]); ok {
		if w := lastWrite(r.Ops, start, v); w >= 0 {
			shown = append(shown, w)
		}
	}
	shown = append(shown, culprit)
	slices.Sort(shown)
	return slices.Compact(shown)
}

// observed returns the value that the answer of op says was there. A failed
// swap only says what was not there.
func observed(op Op) (Value, bool) {
	switch {
	case op.Kind == Get:
		return op.Out, true
	case op.Kind == CAS && op.Swapped:
		return op.Expect, true
	}
	return Value{}, false
}

// lastWrite returns the index of the last operation among the first n that
// may have left v behind, or -1.
func lastWrite(ops []Op, n int, v Value) int {
	for i := n - 1; i >= 0; i-- {
		op := ops[i]
		switch op.Kind {
		case Put:
			if v.Present && op.Arg == v.Data {
				return i
			}
		case CAS:
			if v.Present && op.Arg == v.Data && (op.Swapped || op.Unknown) {
				return i
			}
		case Delete:
			if !v.Present {
				return i
			}
		}
	}
	return -1
}

// timeline draws the operations with the given indexes. Only the order of
// calls and returns matters, so each of them gets one column and the gaps
// between them are not drawn to scale.
func (r Result) timeline(b *strings.Builder, shown []int) {
	var times []int64
	for _, i := range shown {
		times = append(times, r.Ops[i].Call)
		if !r.Ops[i].Unknown {
			times = append(times, r.Ops[i].Return)
		}
	}
	slices.Sort(times)
	times = slices.Compact(times)
	column := func(t int64) int {
		c, _ := slices.BinarySearch(times, t)
		return c
	}

	w := tabwriter.NewWriter(b, 0, 0, 2, ' ', 0)
	next := 0
	for _, i := range shown {
		if i > next {
			fmt.Fprintf(w, "  ...\t\t\t(%d not shown)\n", i-next)
		}
		next = i + 1

		op := r.Ops[i]
		from, to, end, fill, stop := column(op.Call), len(times), "?", "~", ""
		if !op.Unknown {
			to, end, fill, stop = column(op.Return), strconv.FormatInt(op.Return, 10), "=", "]"
		}
		bar := strings.Repeat(" ", from) + "[" + strings.Repeat(fill, max(0, to-from-1)) + stop
		fmt.Fprintf(w, "  client %d\t%d..%s\t%s\t%s\n", op.Client, op.Call, end, bar, describe(op))
	}
	w.Flush() // a strings.Builder never fails
}

// describe says in one line what was asked and what came back.
func describe(op Op) string {
	var asked, answer string
	switch op.Kind {
	case Get:
		asked, answer = "get", quote(op.Out)
	case Put:
		asked, answer = "put "+quote(Value{Present: true, Data: op.Arg}), "ok"
	case Delete:
		asked, answer = "delete", "ok"
	case CAS:
		asked = fmt.Sprintf("cas %s to %s", quote(op.Expect), quote(Value{Present: true, Data: op.Arg}))
		answer = "not swapped"
		if op.Swapped {
			answer = "swapped"
		}
	}
	if op.Unknown {
		answer = "no answer"
	}
	return asked + " -> " + answer
}

// quote makes a value safe to print on one line and keeps it short.
func quote(v Value) string {
	if !v.Present {
		return "(absent)"
	}
	if len(v.Data) <= maxShownBytes {
		return strconv.Quote(v.Data)
	}
	cut := maxShownBytes
	for cut > 0 && !utf8.RuneStart(v.Data[cut]) {
		cut--
	}
	return fmt.Sprintf("%q... (%d bytes)", v.Data[:cut], len(v.Data))
}
