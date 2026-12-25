package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/client"
)

// load is a set of clients that keep a cluster busy.
type load struct {
	timeout  time.Duration
	duration time.Duration
	keys     int
	mix      string
	value    string
	workers  []*client.Client
}

func (c *command) bench(ctx context.Context, args []string) int {
	l := &load{}
	c.flags.DurationVar(&l.duration, "duration", 10*time.Second, "how long to measure")
	clients := c.flags.Int("clients", 16, "`number` of clients that send one request after the other")
	valueBytes := c.flags.Int("value-bytes", 100, "`size` of each value")
	c.flags.IntVar(&l.keys, "keys", 1000, "`number` of keys to use; they are called bench/0, bench/1 and so on, and stay there afterwards")
	c.flags.StringVar(&l.mix, "mix", "write", "write, read or mixed, which is half of each")
	failover := c.flags.Bool("failover", false, "measure how long writes stop when the leader dies; kill it yourself once \"writing\" appears")
	if _, code, ok := c.parse(args); !ok {
		return code
	}
	switch {
	case l.duration <= 0:
		return c.wrong("-duration must be positive")
	case *clients <= 0 || l.keys <= 0 || *valueBytes < 0:
		return c.wrong("-clients and -keys must be positive, and -value-bytes must not be negative")
	case l.mix != "write" && l.mix != "read" && l.mix != "mixed":
		return c.wrong("-mix must be write, read or mixed")
	case *failover && l.mix != "write":
		return c.wrong("-failover measures only writes")
	}
	l.timeout, l.value = c.timeout, strings.Repeat("x", *valueBytes)
	transport := client.NewTransport(*clients)
	defer transport.CloseIdleConnections()
	for range *clients {
		w, err := client.New(client.Config{Servers: strings.Split(c.servers, ","), Transport: transport})
		if err != nil {
			return c.wrong(strings.TrimPrefix(err.Error(), "client: "))
		}
		l.workers = append(l.workers, w)
	}
	if err := l.prepare(ctx); err != nil {
		return c.result(err)
	}
	if *failover {
		fmt.Fprintln(c.stdout, "writing")
	}
	r := l.run(ctx)
	fmt.Fprintf(c.stdout, "%s, %d clients, %d-byte values, %d keys, %v\n%v",
		map[string]string{"write": "only writes", "read": "only reads", "mixed": "half reads, half writes"}[l.mix],
		*clients, *valueBytes, l.keys, r.took.Round(time.Millisecond), r)
	if *failover {
		gap, at := r.longestGap()
		fmt.Fprintf(c.stdout, "longest gap  %v between two successful writes, %.1fs after the start\n", gap.Round(time.Millisecond), at.Seconds())
	}
	if len(r.latencies) == 0 {
		fmt.Fprintln(c.stderr, "splitctl: not a single operation succeeded")
		return exitRefused
	}
	return exitOK
}

func benchKey(n int) string { return fmt.Sprint("bench/", n) }

// each runs do for every client at the same time and returns the errors.
func (l *load) each(do func(i int, c *client.Client) error) error {
	errs := make([]error, len(l.workers))
	var wg sync.WaitGroup
	for i, c := range l.workers {
		wg.Go(func() { errs[i] = do(i, c) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// prepare lets every client find the leader and open its session, so that this
// is not part of the measurement. If there will be reads, it writes all keys.
func (l *load) prepare(ctx context.Context) error {
	return l.each(func(i int, c *client.Client) error {
		for n := i; n == i || n < l.keys && l.mix != "write"; n += len(l.workers) {
			op, cancel := context.WithTimeout(ctx, l.timeout)
			err := c.Put(op, benchKey(n%l.keys), l.value)
			cancel()
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// benchResult is what a run led to. Only successful operations have a latency.
type benchResult struct {
	took             time.Duration
	latencies        []time.Duration // sorted
	ends             []time.Duration // when each of them succeeded, sorted
	refused, unknown int
}

func (l *load) run(ctx context.Context) benchResult {
	started := time.Now()
	ctx, cancel := context.WithDeadline(ctx, started.Add(l.duration))
	defer cancel()
	results := make([]benchResult, len(l.workers))
	_ = l.each(func(i int, c *client.Client) error {
		r := &results[i]
		for ctx.Err() == nil {
			key := benchKey(rand.IntN(l.keys))
			op, cancel := context.WithTimeout(ctx, l.timeout)
			began := time.Now()
			var err error
			if l.mix == "read" || l.mix == "mixed" && rand.IntN(2) == 0 {
				_, _, err = c.Get(op, key)
			} else {
				err = c.Put(op, key, l.value)
			}
			cancel()
			ended := time.Now()
			switch {
			case err == nil:
				r.latencies = append(r.latencies, ended.Sub(began))
				r.ends = append(r.ends, ended.Sub(started))
			case ctx.Err() != nil: // cut off by the end of the measurement
			case errors.Is(err, client.ErrUnknown):
				r.unknown++
			default:
				r.refused++
			}
		}
		return nil
	})
	total := benchResult{took: time.Since(started)}
	for _, r := range results {
		total.latencies = append(total.latencies, r.latencies...)
		total.ends = append(total.ends, r.ends...)
		total.refused += r.refused
		total.unknown += r.unknown
	}
	slices.Sort(total.latencies)
	slices.Sort(total.ends)
	return total
}

// percentile returns the latency that the given share of the operations did not
// exceed.
func (r benchResult) percentile(share float64) time.Duration {
	if len(r.latencies) == 0 {
		return 0
	}
	d := r.latencies[min(int(share*float64(len(r.latencies))), len(r.latencies)-1)]
	return d.Round(10 * time.Microsecond)
}

func (r benchResult) String() string {
	return fmt.Sprintf("throughput   %.0f operations per second (%d in total)\nlatency      p50 %v, p95 %v, p99 %v, max %v\nfailed       %d refused, %d with an unknown outcome\n",
		float64(len(r.latencies))/r.took.Seconds(), len(r.latencies),
		r.percentile(0.50), r.percentile(0.95), r.percentile(0.99), r.percentile(1), r.refused, r.unknown)
}

// longestGap returns the longest time without any success, and when it began.
func (r benchResult) longestGap() (gap, at time.Duration) {
	last := time.Duration(0)
	for _, end := range append(r.ends[:len(r.ends):len(r.ends)], r.took) {
		if end-last > gap {
			gap, at = end-last, last
		}
		last = end
	}
	return gap, at
}
