package api

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/metrics"
)

// outcome is a kind of request and the code that it was answered with. Both
// come from short fixed lists, so the number of combinations is small.
type outcome struct{ op, code string }

type counters struct {
	mu       sync.Mutex
	requests map[outcome]uint64

	reads, writes *metrics.Histogram
}

func newCounters() counters {
	return counters{requests: map[outcome]uint64{}, reads: new(metrics.Histogram), writes: new(metrics.Histogram)}
}

func (c *counters) count(op, code string, took time.Duration) {
	c.mu.Lock()
	c.requests[outcome{op, code}]++
	c.mu.Unlock()
	switch {
	// Refusals are quick and would hide how long the real work takes.
	case code != "ok" && code != "not_found":
	case op == "get":
		c.reads.Observe(took)
	default:
		c.writes.Observe(took)
	}
}

func (c *counters) write(w *metrics.Writer) {
	c.mu.Lock()
	requests := maps.Clone(c.requests)
	c.mu.Unlock()
	w.Counter("splitproof_requests_total", "Client requests by operation and outcome.")
	for _, o := range slices.SortedFunc(maps.Keys(requests), func(a, b outcome) int {
		return cmp.Or(cmp.Compare(a.op, b.op), cmp.Compare(a.code, b.code))
	}) {
		w.Value(requests[o], "op", o.op, "outcome", o.code)
	}
	w.Histogram("splitproof_request_duration_seconds", "Time to answer the requests that were carried out.").
		Durations(c.reads, "kind", "read").
		Durations(c.writes, "kind", "write")
}
