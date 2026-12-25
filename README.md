# Splitproof

A fault-tolerant, replicated key-value database written from scratch in Go.
Five servers hold the same data and agree on every change. With two of them
dead, the other three keep serving and lose no confirmed write.

**[Live demo](https://ken-kanike.github.io/splitproof/)**: kill servers and cut
the network in your browser. The page runs the real database code, compiled to
WebAssembly, in one tab. Every election, write and check really happens; only
the network, the disks and the clock are simulated. You can also break the code
there on purpose and watch the checker notice.

**[Use it in your own product](https://ken-kanike.github.io/splitproof/use.html)**:
install it, run it as a service, connect from Go, Python or Node, and use it
beside the database you already have.

![The live page after the network was cut: three servers carry on, two refuse writes](docs/images/live-page.png)

With a known mistake switched on, the checker catches it and the page says what
went wrong:

![A frozen leader answered with old data, and the page reports the violation](docs/images/broken-code.png)

## What it survives

| Trouble | What happens |
|---|---|
| Two of five servers die | The rest elect a new leader if needed and carry on |
| The network splits 3 to 2 | The three carry on. The two refuse writes until the network is whole |
| Three of five servers die | Everything stops on purpose. Refusing is safer than losing data |
| Power fails in the middle of a disk write | The unfinished write is dropped. Everything confirmed is still there |
| A client gets no answer and sends its write again | With a session, the write is applied once |
| A server returns after a long time | It copies what it missed, or the whole state if it missed too much |

## Try it

You need Go 1.27 or later.

```console
$ git clone https://github.com/Ken-Kanike/splitproof && cd splitproof
$ go test ./...                                     # about a minute
$ go run ./cmd/splitsim -seed 42 -v                 # one simulated cluster under faults, step by step
$ go run ./cmd/splitsim -from 1 -count 1000         # a thousand of them
$ scripts/build-web.sh && python3 -m http.server -d web 8000   # the live page, on http://localhost:8000
```

Run three real servers on your machine (no Docker needed):

```console
$ scripts/cluster.sh start
$ bin/splitctl put city Mumbai
$ scripts/cluster.sh kill-leader
$ bin/splitctl get city
$ scripts/cluster.sh stop
```

## Use it in a program

```go
db, err := client.New(client.Config{Servers: []string{"http://127.0.0.1:8001", "http://127.0.0.1:8002", "http://127.0.0.1:8003"}})
err = db.Put(ctx, "city", "Mumbai")
value, found, err := db.Get(ctx, "city")
swapped, current, err := db.CompareAndSwap(ctx, "city", &value, "Pune")
```

The Go package is `github.com/Ken-Kanike/splitproof/client`. For Python and Node,
copy one file. Everything in [examples/](examples) is tested against three real
servers on every push, while their leader is killed:

| Example | What it shows |
|---|---|
| [python/splitproof.py](examples/python/splitproof.py), [node/splitproof.mjs](examples/node/splitproof.mjs) | Clients without dependencies, for copying |
| [python/nightly_report.py](examples/python/nightly_report.py) | Many workers, one at a time, beside a PostgreSQL or SQLite database that refuses a worker whose turn is over |
| [node/flags.mjs](examples/node/flags.mjs) | Feature flags shared by all copies of a web service |
| [go/main.go](examples/go/main.go) | Numbers without duplicates, handed out on many machines |

[![The page about using it beside an existing database](docs/images/use-it.png)](https://ken-kanike.github.io/splitproof/use.html)

## How it works

Every change goes into a numbered list, the log. One server, the leader, adds
to it and copies each entry to the others. An entry counts once a majority has
it on disk, and only then does the client hear that its write succeeded. When
the leader falls silent, the others elect a new one. This is the
[Raft](https://raft.github.io/) algorithm, implemented here from the paper.

```mermaid
flowchart LR
  client["client"] --> leader["leader"]
  leader -- "new entries" --> f1["follower"] & f2["follower"] & f3["follower"] & f4["follower"]
  f1 & f2 -- "saved on disk" --> leader
  leader -- "confirmed by 3 of 5" --> client
```

The consensus core has no clock, no network, no disk and no goroutines. It is a
state machine that a driver pushes forward. The simulator, the browser page and
the server all drive the same code, so the simulator tests what actually runs.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) follows a write from the client to
the disk, and gives the reasons behind the main decisions.

## Evidence

Consensus code can look right for months and then lose a write on the one day
when a server crashes at the wrong moment. So most of the work here went into
looking for such moments.

**A deterministic simulator** runs whole clusters with a simulated clock, network
and disk. One number, the seed, decides which messages are lost, when servers
crash, and what a power cut leaves on disk. The same seed always gives the same
run, natively and as WebAssembly. Eight safety rules are checked at every step.

**A linearizability checker** looks only at what clients saw, and decides whether
a single, correct database could have given those answers. It is tested against
an established checker, Porcupine, on thousands of random histories.

```console
$ go run ./cmd/splitsim -count 30000
30000 seeds from 1: 0 violations, 0 inconclusive (151 seeds per second, 3m18s)

  client operations   3737836 (126819 with unknown outcome)
  messages            58286811 (7540112 lost)
  elections won       145359
  crashes             375098 (40827 in the middle of a disk write)
  torn writes found   18662
  network cuts        213633
  snapshots taken     334641
  simulated events    247444712
  slowest recovery    1.830000s after the last fault
```

These runs found no violations. That is evidence, not proof;
[docs/TESTING.md](docs/TESTING.md) says what the tests do not cover.

### Do the tests notice bugs?

Five well-known mistakes can be switched on, one at a time. The simulator has to
catch each of them, and CI checks that it still does on every push.

| Mistake | How it is caught | First seed that catches it | Seeds that catch it, of 10,000 |
|---|---|---|---|
| `commit-old-terms`: count copies of an entry from an earlier term | A new leader lacks a committed entry | 8 | 23 |
| `answer-before-sync`: answer before the disk has finished | A server lost what it had confirmed, or two servers lead one term | 8 | 1,012 |
| `read-without-proof`: answer reads without asking a majority | A read misses a write that was committed before it | 17 | 654 |
| `forget-vote`: lose the vote in a restart | Two servers lead one term | 901 | 18 |
| `ignore-sessions`: apply a retried write again | The state differs from the committed history | 3 | 6,286 |

Command: `go run ./cmd/splitsim -count 10000 -bug commit-old-terms`, and the same
with each of the other names.

## Measured speed

Three real servers and the load on one small machine: 2 cores of an Intel Xeon at
2.60 GHz, 8 GiB of memory, ext4, Ubuntu 24.04, Go 1.27.5. Values have 100 bytes,
and every write is synced to disk on a majority before it is confirmed.

| Load | Operations per second | p50 | p99 |
|---|---|---|---|
| Writes, 1 client | 725 | 1.1ms | 5.77ms |
| Writes, 16 clients | 2,019 | 7.56ms | 16.26ms |
| Writes, 64 clients | 3,043 | 20.32ms | 44.44ms |
| Reads, 16 clients | 11,009 | 1.17ms | 5.49ms |
| Half and half, 16 clients | 2,601 | 5.58ms | 14.96ms |

When the leader is killed with `kill -9`, writes stop until there is a new one. In
five tries the longest gap between two successful writes was 0.55 to 1.16 seconds.

Command: `scripts/bench.sh`. It prints the full report for your machine.

## Limitations

- **No authentication and no encryption.** Do not expose it to the internet.
- The set of servers is fixed. Members cannot be added or removed while it runs.
- One group of servers holds all data. There is no sharding.
- Operations touch one key. There are no transactions over several keys.
- All data has to fit in memory, and a server pauses while it writes a snapshot.
- There is no hosted cluster to connect to. The live page runs in your browser only.

## Documentation

- [Architecture](docs/ARCHITECTURE.md): how it works, and why it is built this way
- [Testing](docs/TESTING.md): the simulator, the checker, and how to replay a failure
- [Operations](docs/OPERATIONS.md): running a cluster, flags, API, metrics and recovery

## References

- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), 2014
- Diego Ongaro, [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation), 2014. Pre-vote, sessions and ReadIndex are described here
- Jeannette Wing and Chun Gong, Testing and Verifying Concurrent Objects, 1993
- Gavin Lowe, Testing for Linearizability, 2017
- [Porcupine](https://github.com/anishathalye/porcupine), used to cross-check the checker

## Licence

MIT, © Junaid Shaikh
