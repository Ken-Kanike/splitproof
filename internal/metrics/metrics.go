// Package metrics counts things and writes the counts in the Prometheus text
// format. It covers only what a server needs, which is far less than the
// official client library does.
package metrics

import (
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Counter is a number that only goes up. The zero value is ready to use, and
// any goroutine may use it at any time.
type Counter struct{ n atomic.Uint64 }

// Inc adds one.
func (c *Counter) Inc() { c.n.Add(1) }

// Add adds n.
func (c *Counter) Add(n int) { c.n.Add(uint64(n)) }

// Value returns the count so far.
func (c *Counter) Value() uint64 { return c.n.Load() }

// bounds are the upper limits of the histogram buckets. They reach from a sync
// on a fast disk to a request that waits for an election.
var bounds = [...]time.Duration{
	100 * time.Microsecond, 250 * time.Microsecond, 500 * time.Microsecond,
	1 * time.Millisecond, 2500 * time.Microsecond, 5 * time.Millisecond,
	10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	1 * time.Second, 2500 * time.Millisecond, 5 * time.Second, 10 * time.Second,
}

// Histogram counts how long things took. The zero value is ready to use, and
// any goroutine may use it at any time.
type Histogram struct {
	buckets [len(bounds) + 1]atomic.Uint64 // the last one has no upper limit
	sum     atomic.Int64                   // nanoseconds
}

// Observe records one duration.
func (h *Histogram) Observe(d time.Duration) {
	i := 0
	for i < len(bounds) && d > bounds[i] {
		i++
	}
	h.buckets[i].Add(1)
	h.sum.Add(int64(d))
}

// Count returns how many durations were recorded.
func (h *Histogram) Count() uint64 {
	var n uint64
	for i := range h.buckets {
		n += h.buckets[i].Load()
	}
	return n
}

// Writer builds a page of metrics. Every metric begins with a call of Counter,
// Gauge or Histogram, followed by the lines that belong to it. Labels are given
// as name, value, name, value.
type Writer struct {
	b    strings.Builder
	name string
}

// Counter begins a metric that only goes up. Its name should end in _total.
func (w *Writer) Counter(name, help string) *Writer { return w.begin(name, help, "counter") }

// Gauge begins a metric that goes up and down.
func (w *Writer) Gauge(name, help string) *Writer { return w.begin(name, help, "gauge") }

// Histogram begins a metric that counts durations. Its name should end in
// _seconds.
func (w *Writer) Histogram(name, help string) *Writer { return w.begin(name, help, "histogram") }

func (w *Writer) begin(name, help, kind string) *Writer {
	w.name = name
	w.b.WriteString("# HELP " + name + " " + helpEscaper.Replace(help) + "\n")
	w.b.WriteString("# TYPE " + name + " " + kind + "\n")
	return w
}

// Value writes one line of a counter or gauge.
func (w *Writer) Value(v uint64, labels ...string) *Writer {
	w.line("", labels, strconv.FormatUint(v, 10))
	return w
}

// Seconds writes one line of a gauge that measures time.
func (w *Writer) Seconds(d time.Duration, labels ...string) *Writer {
	w.line("", labels, seconds(d))
	return w
}

// Durations writes the lines of one histogram.
func (w *Writer) Durations(h *Histogram, labels ...string) *Writer {
	// The total is added up from the same readings as the buckets. A separate
	// counter could disagree with them while requests are running, and
	// Prometheus requires that the two match.
	var total uint64
	for i := range h.buckets {
		total += h.buckets[i].Load()
		limit := math.Inf(1)
		if i < len(bounds) {
			limit = bounds[i].Seconds()
		}
		w.line("_bucket", append(labels[:len(labels):len(labels)], "le", number(limit)), strconv.FormatUint(total, 10))
	}
	w.line("_sum", labels, seconds(time.Duration(h.sum.Load())))
	w.line("_count", labels, strconv.FormatUint(total, 10))
	return w
}

func (w *Writer) line(suffix string, labels []string, value string) {
	w.b.WriteString(w.name + suffix)
	for i := 0; i+1 < len(labels); i += 2 {
		if i == 0 {
			w.b.WriteByte('{')
		} else {
			w.b.WriteByte(',')
		}
		w.b.WriteString(labels[i] + `="` + labelEscaper.Replace(labels[i+1]) + `"`)
	}
	if len(labels) > 1 {
		w.b.WriteByte('}')
	}
	w.b.WriteString(" " + value + "\n")
}

// String returns the page.
func (w *Writer) String() string { return w.b.String() }

func seconds(d time.Duration) string { return number(d.Seconds()) }

func number(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

var (
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
	labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
)
