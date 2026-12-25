// Splitsim runs simulated clusters under faults and checks that they keep
// their promises.
//
//	splitsim -seed 42            run one seed and print a summary
//	splitsim -seed 42 -v         also print everything that happened
//	splitsim -from 1 -count 1000 run a range of seeds
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/sim"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("splitsim", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var (
		seed    = flags.Uint64("seed", 0, "run this one seed")
		from    = flags.Uint64("from", 1, "first seed of a sweep")
		count   = flags.Uint64("count", 0, "number of seeds to sweep")
		workers = flags.Int("workers", runtime.NumCPU(), "simulations to run at the same time")
		verbose = flags.Bool("v", false, "with -seed: print the full timeline")
		all     = flags.Bool("heartbeats", false, "with -v: include heartbeats")
		hashes  = flags.Bool("hashes", false, "with -count: print the trace hash of every seed")
		bugName = flags.String("bug", "none", "switch on a known bug, to see it being caught")
		dir     = flags.String("failures", "", "with -count: write a timeline of every failing seed to this directory")
	)
	if err := flags.Parse(args); err != nil {
		return 2
	}
	bug, err := sim.ParseBug(*bugName)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	switch {
	case flags.NArg() > 0:
		fmt.Fprintf(stderr, "unexpected argument %q\n", flags.Arg(0))
		return 2
	case *count > 0:
		return sweep(*from, *count, max(1, *workers), bug, *hashes, *dir, stdout, stderr)
	}
	return one(*seed, bug, *verbose, *all, stdout)
}

// one runs a single seed.
func one(seed uint64, bug sim.Bug, verbose, all bool, out io.Writer) int {
	res := sim.Run(seed, sim.Options{Bug: bug, KeepRecords: verbose})
	if verbose {
		fmt.Fprint(out, sim.Timeline(res.Records, all), "\n")
	}
	fmt.Fprintf(out, "seed %d: %s\n\n%s\n", seed, res.Settings, summary(res.Stats))
	fmt.Fprintf(out, "trace hash %016x\n", res.Hash)
	switch {
	case res.Violation != nil:
		fmt.Fprint(out, "\n", failure(res, bug))
		return 1
	case res.Inconclusive:
		fmt.Fprintln(out, "\nINCONCLUSIVE: the linearizability check ran out of steps")
		return 1
	}
	fmt.Fprintln(out, "\nno violations")
	return 0
}

// sweep runs many seeds. Results are reported in seed order, whatever order
// they finish in, so the output is the same every time.
func sweep(from, count uint64, workers int, bug sim.Bug, hashes bool, dir string, stdout, stderr io.Writer) int {
	started := time.Now()
	seeds := make(chan uint64)
	results := make(chan sim.Result, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for seed := range seeds {
				results <- sim.Run(seed, sim.Options{Bug: bug})
			}
		})
	}
	go func() {
		for i := range count {
			seeds <- from + i
		}
		close(seeds)
		wg.Wait()
		close(results)
	}()

	var (
		total                sim.Stats
		failed, inconclusive int
		early                = map[uint64]sim.Result{}
		next                 = from
		lastNote             = started
	)
	for res := range results {
		early[res.Seed] = res
		for {
			res, ok := early[next]
			if !ok {
				break
			}
			delete(early, next)
			next++
			total.Add(res.Stats)
			if hashes {
				fmt.Fprintf(stdout, "%d %016x\n", res.Seed, res.Hash)
			}
			if res.Inconclusive {
				inconclusive++
				fmt.Fprintf(stdout, "seed %d: inconclusive\n", res.Seed)
			}
			if res.Violation != nil {
				failed++
				fmt.Fprint(stdout, failure(res, bug), "\n")
				if dir != "" {
					if err := save(dir, res.Seed, bug); err != nil {
						fmt.Fprintln(stderr, "cannot save the timeline:", err)
					}
				}
			}
		}
		if time.Since(lastNote) > 10*time.Second {
			lastNote = time.Now()
			fmt.Fprintf(stderr, "%d of %d seeds, %d failed\n", next-from, count, failed)
		}
	}
	if !hashes {
		took := time.Since(started)
		fmt.Fprintf(stdout, "%d seeds from %d: %d violations, %d inconclusive (%.0f seeds per second, %v)\n\n%s\n",
			count, from, failed, inconclusive, float64(count)/took.Seconds(), took.Round(time.Second), summary(total))
	}
	if failed+inconclusive > 0 {
		return 1
	}
	return 0
}

// save runs a failing seed again, this time keeping its history. That works
// because the same seed always gives the same run.
func save(dir string, seed uint64, bug sim.Bug) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, fmt.Sprintf("seed-%d.txt", seed)))
	if err != nil {
		return err
	}
	one(seed, bug, true, false, f)
	return f.Close()
}

func failure(res sim.Result, bug sim.Bug) string {
	s := fmt.Sprintf("seed %d: VIOLATION of %q\n  at %v: %s\n", res.Seed, res.Violation.Rule, res.Violation.At, res.Violation.Text)
	if res.Explanation != "" {
		s += "\n" + res.Explanation + "\n"
	}
	s += fmt.Sprintf("  replay: go run ./cmd/splitsim -seed %d -v", res.Seed)
	if bug != sim.NoBug {
		s += fmt.Sprintf(" -bug %v", bug)
	}
	return s + "\n"
}

func summary(s sim.Stats) string {
	return fmt.Sprintf(`  client operations   %d (%d with unknown outcome)
  messages            %d (%d lost)
  elections won       %d
  crashes             %d (%d in the middle of a disk write)
  torn writes found   %d
  network cuts        %d
  snapshots taken     %d
  simulated events    %d
  slowest recovery    %v after the last fault
`, s.Operations, s.Unknown, s.Messages, s.Dropped, s.Elections, s.Crashes, s.DiskFailures, s.TornWrites, s.Partitions, s.Snapshots, s.Events, s.SlowestRecovery)
}
