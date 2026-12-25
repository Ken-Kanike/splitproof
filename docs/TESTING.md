# Testing

Consensus code can look right for months and then lose a write on the one day
when a server crashes between two particular messages. Ordinary tests rarely
hit that moment. This document explains how Splitproof looks for it, how to
replay what it finds, and what the tests do not cover.

Nothing here proves that the code is correct. The claim is narrower: the tests
below found no violations in the runs that are listed, and they do find the bugs
that we put in on purpose.

## The simulator

`internal/sim` runs a whole cluster, its clients, its network and its disks in
one goroutine with a simulated clock. The servers inside are the real ones, down
to the bytes that they write to disk. Only the clock, the network and the disk
are replaced.

One number, the **seed**, decides everything that would be left to chance on real
machines. The same seed gives the same run every time, on every machine. The
simulator has its own random generator, uses no floating point, and never relies
on the order of a Go map.

```console
$ go run ./cmd/splitsim -seed 42
$ go run ./cmd/splitsim -seed 42 -v            # print everything that happened
$ go run ./cmd/splitsim -from 1 -count 10000   # run many seeds
```

Every run ends with a **trace hash** over all events. Equal hashes mean that two
runs took the same course. `scripts/compare-wasm.sh` compares the hashes of
native Go and WebAssembly, and CI does so on every push.

### What goes wrong in a run

Each seed picks a cluster size, timeouts, batch sizes and network delays, and
switches each kind of trouble on or off separately.

| Where | What |
|---|---|
| Network | Messages are lost, delayed, duplicated and overtaken by later ones. Links are cut in both directions or only in one |
| Servers | They crash at any time, crash in the middle of a disk write, freeze for up to a second, and restart |
| Disks | A power cut loses what was not synced. It may leave half a write, sectors full of zeros or garbage, or only some of the file operations. Some disks are up to 30 times slower than others |
| Clocks | They run up to 30% faster or slower than they should |

Random crashes hardly ever hit the interesting moments, so some are aimed: right
after a server has voted, right after it became leader, and right after an entry
was committed.

### What is checked

These rules are checked at every step, from outside the servers:

- A term has at most one leader.
- Two logs that hold the same entry are identical up to that entry.
- A new leader has every entry that was committed before its term.
- Every server applies the same entry at each position, in order.
- Servers with the same history have the same state, byte for byte.
- A write that a client was told about is in the committed history.
- A read reflects everything that was committed before it arrived.
- A server can always restart from its own disk, and finds what it had written.

After a few simulated seconds the trouble stops. Then every client has to
succeed again within 10 simulated seconds, and all servers have to end with the
state that the committed history leads to.

`TestRulesNoticeBrokenPromises` breaks each of the first seven rules on purpose.
A rule that never fires would make every run look good.

## The linearizability checker

The rules above need to know how the servers work. `internal/check` does not. It
sees only what clients saw: what each one asked, when, and what came back. Then
it looks for an order of the operations that a single, ordinary database could
have carried out and that explains every answer. If there is none, something is
wrong, whatever the servers say.

An operation with an unknown outcome may have happened at any time after it was
sent, or never, and the checker allows for both.

The search follows Wing and Gong, and remembers situations that it has already
ruled out, as Lowe proposed. Finding an order can take very long in the worst
case, so the search has a step budget. If it runs out, the result is
"inconclusive", and a sweep counts that as a failure.

The checker itself is tested against
[Porcupine](https://github.com/anishathalye/porcupine), an established checker.
Every test run compares the two on about 8,500 random histories, valid and
broken.

## Do the tests notice bugs?

Five well-known mistakes can be switched on, one at a time. The ordinary sweep
has to find each of them, and `TestInjectedBugsAreCaught` makes sure of that on
every push.

| Mistake | How it is caught | First seed that catches it | Seeds that catch it, of 10,000 |
|---|---|---|---|
| `commit-old-terms`: count copies of an entry from an earlier term | A new leader lacks a committed entry | 8 | 23 |
| `answer-before-sync`: answer before the disk has finished | A server lost what it had confirmed, or two servers lead one term | 8 | 1,012 |
| `read-without-proof`: answer reads without asking a majority | A read misses a write that was committed before it | 17 | 654 |
| `forget-vote`: lose the vote in a restart | Two servers lead one term | 901 | 18 |
| `ignore-sessions`: apply a retried write again | The state differs from the committed history | 3 | 6,286 |

Command: `go run ./cmd/splitsim -count 10000 -bug commit-old-terms`, and the same
with each of the other names.

To see one being caught:

```console
$ go run ./cmd/splitsim -count 1000 -bug read-without-proof
```

An early version of the simulator missed two of the five: `commit-old-terms` and
`read-without-proof`. Both needed trouble at one particular moment. That is why
some crashes are aimed now, and why reads have a rule of their own.

## Replaying a failure

A failing seed prints the rule it broke, the operations that contradict each
other, and the command that replays it:

```text
$ go run ./cmd/splitsim -seed 17 -bug read-without-proof
...
seed 17: VIOLATION of "reads are current"
  at 3.120683s: server 1 answered a read from its state after entry 64, but entry 115 was committed before the read arrived
  replay: go run ./cmd/splitsim -seed 17 -v -bug read-without-proof
```

`-v` prints the full timeline: every message, crash, election and client request.
The nightly workflow keeps the timelines of failing seeds as artifacts.

## The other tests

| Test | What it does |
|---|---|
| `internal/raft` | Checks the algorithm rule by rule, including Figures 7 and 8 of the Raft paper |
| `internal/wal`, `internal/snapshot` | Cut the power at every single disk operation and check that everything confirmed is still there |
| Fuzz tests | Feed random bytes to everything that reads bytes: messages, log files, snapshots and shared links |
| `cmd/splitproof` end-to-end test | Starts three real processes, kills the leader with SIGKILL again and again while clients write, and checks every confirmed write afterwards |
| `docker` job in CI | Builds the image, starts three containers, kills one and reads a value back |
| `scripts/check_page.py` | Uses the live page like a visitor, at the size of a laptop and of a phone |
| `scripts/test-examples.sh` | Runs the examples against three real servers and kills their leader. CI repeats it with PostgreSQL |

```console
$ go test ./...
$ go test -race ./...
$ go test -fuzz=FuzzOpen ./internal/wal
```

## What the tests do not cover

- **Real disks and kernels.** The simulated disk is our understanding of what a
  power cut can do. A disk that reports a sync before it happened would break the
  real server, and no test here would show it.
- **The code around the core.** The simulator does not run `internal/node`,
  `internal/transport` and `internal/api`. Unit tests and the end-to-end test
  cover them, with far fewer schedules.
- **Large data.** Simulated runs last a few seconds and hold a handful of keys.
- **Malicious servers.** Raft assumes that servers may fail but do not lie.
- **What nobody thought of.** A simulator finds bugs only in the situations that
  it creates.
