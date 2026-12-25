# Architecture

This document explains how Splitproof works and why it is built this way. It
assumes that you know Go, and nothing about consensus algorithms.

## The problem

One server that holds your data can fail, and then the data is gone or out of
reach. So you keep five copies. Now you have a new problem: the copies must
agree, although servers crash, messages get lost, and no server can tell a dead
colleague from a slow network.

Splitproof solves this with the Raft algorithm. The idea in five sentences:

1. Every change goes into a **log**, a numbered list of commands. Servers that
   apply the same list in the same order hold the same data.
2. One server at a time is the **leader**. It alone adds to the log, and it
   copies every new entry to the others, the **followers**.
3. An entry is **committed** once a majority has it on disk. Only then is the
   client told that its write succeeded.
4. If the followers stop hearing from the leader, they hold an **election**. A
   server needs votes from a majority to win, and nobody votes for a server
   whose log is behind their own.
5. Any two majorities share at least one server. So whoever wins has voters who
   know every committed entry, and therefore has every committed entry itself.

Each election starts a new **term**, a number that only grows. It tells
everyone which leader is current. A leader that returns after a network failure
sees a higher term and steps down.

## The pieces

```mermaid
flowchart TB
  subgraph pure["Pure code: no clock, network, disk or goroutines"]
    raft["raft<br/>elections and replication"]
    kv["kv<br/>keys, values, client sessions"]
    wal["wal and snapshot<br/>what goes on disk, and how"]
    replica["replica<br/>one server: write, send, apply, answer"]
    replica --> raft
    replica --> kv
    replica --> wal
  end
  node["node, transport, api<br/>goroutines, HTTP, a real disk"] --> replica
  sim["sim<br/>simulated clock, network and disks"] --> replica
  live["live<br/>recording, traffic, chaos"] --> sim
  server["cmd/splitproof"] --> node
  splitsim["cmd/splitsim"] --> sim
  wasm["cmd/wasm: the live page"] --> live
```

| Package | What it does |
|---|---|
| `internal/raft` | The consensus algorithm as a state machine |
| `internal/kv` | The key-value state and client sessions |
| `internal/wal` | The write-ahead log |
| `internal/snapshot` | Copies of the whole state |
| `internal/replica` | Joins the four above into one server |
| `internal/node`, `transport`, `api`, `osfs`, `metrics` | Run a replica on a real machine |
| `internal/client` | A Go client that retries safely; `splitctl` uses it |
| `internal/sim`, `simdisk` | Run whole clusters in a simulation |
| `internal/check` | Decides whether clients saw a correct database |
| `internal/live` | The interactive cluster behind the web page |

### Why the core does no I/O

`internal/raft` never reads a clock, opens a socket or touches a disk. It is a
state machine that you push forward:

```go
r.Tick()             // time has passed
r.Step(message)      // a message has arrived
r.Propose(command)   // a client wants a change

work := r.Ready()    // what has to happen now?
// ... write work.Entries to disk, send work.Messages, apply work.Committed ...
r.Advance()          // done
```

Even the random election timeouts come from a generator that the caller passes
in. That has one large benefit: the real server, the simulator and the browser
page all run the same code. A test that runs ten thousand clusters through
crashes and network cuts tests the thing that you deploy, not a model of it.

`internal/replica` goes one step further and puts the disk writes under the same
roof. The order in which a server writes, sends and answers is where databases
lose data, so the simulator has to test that order too.

## How a write travels

A client sends `PUT /v1/kv/city` with the value `Mumbai`.

1. **The leader takes it.** A follower would answer with the leader's address
   instead. The leader appends the command to its log in memory as, say, entry
   41 of term 3.
2. **The leader writes entry 41 to its disk** and waits for `fsync`. Other
   writes that arrived in the meantime go into the same disk write.
3. **The leader sends the entry** to all followers, together with the position
   and term of the entry before it.
4. **Each follower checks that its log matches** at the previous entry. If so,
   it appends entry 41, waits for `fsync`, and answers. If not, it says where
   the logs part, and the leader sends older entries first.
5. **The leader counts.** With its own copy and two answers, three of five
   servers have entry 41. It is committed.
6. **The leader applies it** to its key-value state and answers the client.
7. **The followers learn** with the next message that entry 41 is committed, and
   apply it too.

If the leader dies between steps 5 and 6, the write is safe but the client gets
no answer. Splitproof never turns that into "failed". It says "outcome
unknown", and a client with a session can send the write again without the risk
of doing it twice.

## The ordering rule

> Term, vote and log entries must be on disk before any message that depends on
> them leaves the server.

A message is a promise. "I voted for you" promises not to vote for anyone else
in this term. "I have entry 41" lets the leader count this copy towards the
majority. If a power cut can erase what stands behind the promise, a server can
vote twice, two leaders can be elected in one term, or a confirmed write can
exist nowhere.

`Replica.Flush` is the only place where anything leaves a server, and it writes
and syncs first. If a disk operation fails, it returns an error and no messages,
and the server stops. It does not retry the `fsync`: after a failed one, an
operating system may forget the unsaved data and report success the next time.

The test-only bug `answer-before-sync` breaks this rule. The simulator catches
it; see [TESTING.md](TESTING.md).

## Details of the consensus core

**Random election timeouts.** Each follower waits between one and two times the
base timeout. If all waited equally long, all would stand at once and split the
vote again and again.

**PreVote.** Before it starts an election, a server asks whether it could win
one. Without this step, a server that was cut off would return with a high term
and depose a healthy leader.

**CheckQuorum.** A leader that has not heard from a majority for one election
timeout steps down. Its clients then look for the real leader instead of waiting
for commits that cannot happen.

**Old terms are not counted.** A leader counts copies only for entries of its own
term. An entry from an older term can sit on a majority and still be
overwritten; this is Figure 8 of the Raft paper. Once an entry of the leader's
own term is committed, everything before it is safe as well. To get there
quickly, a new leader writes an empty entry at once.

**Fast repair.** When a follower's log does not match, it reports the
conflicting term and where that term starts. The leader skips the whole term
instead of going back one entry per round trip.

**Reads without log entries (ReadIndex).** A leader cannot answer a read from
memory right away: it may have been replaced without knowing it. So it notes the
commit index, asks a majority "am I still your leader?", and answers once they
agree and it has applied that far. All reads that arrive together share one
question.

The usual shortcut is a *lease*: a leader assumes that nobody can replace it for
some milliseconds. That is faster, but it relies on clocks running at the same
speed. A paused virtual machine breaks that assumption, so Splitproof does not
use leases.

**Limits.** The number of unanswered messages, the size of a batch and the
number of uncommitted entries are all bounded, so a slow follower cannot exhaust
the leader's memory.

## Writes that are applied exactly once

A client that gets no answer has to send its write again. The log may then hold
it twice. For `put x=1` that is often harmless. For "change x from 1 to 2" it is
not, and neither is a `put` that arrives again after someone else has changed
the key.

A client can open a **session** and number its writes. Every server remembers
the last number and answer of each session. When the same number comes again,
the server returns the old answer and changes nothing.

- The session table is part of the replicated state and of every snapshot.
  Otherwise a restart or a snapshot would bring the duplicates back.
- The number of sessions is limited. The least recently used one is dropped, in
  log order, so all servers drop the same one at the same moment.
- If a session is gone, the server says so. It cannot know whether the write
  happened before, and it does not guess.

## Storage

All files of a server live in one directory, which is locked so that a second
process cannot use it.

### The write-ahead log

The log is a series of segment files, `wal-<sequence>.log`. Each starts with a
36-byte header, followed by records:

| Field | Size | Meaning |
|---|---|---|
| length | 4 bytes | size of the payload |
| type | 1 byte | batch or checkpoint |
| payload | variable | term and vote if they changed, then log entries |
| checksum | 4 bytes | CRC-32C |

One call writes one record and syncs once. So at any moment at most one record
can be unfinished, and it is the last one.

The checksum also covers the segment number and the record's offset, although
neither is stored with the record. A record is valid only in the place it was
written to. Without this, a user could store a value that contains a valid
record and confuse the recovery.

**After a crash**, the server has to tell two cases apart:

- The last record is bad and no good record follows it. That is a *torn write*:
  the power went out in the middle. The record was never confirmed to anyone,
  so it is dropped.
- A bad record is followed by a good one. The bad one was once complete, because
  the next was only written after it was synced. That is damage, and the server
  refuses to start. Forgetting something it once promised would be worse.

One case cannot be decided: a bit that flips in the very last record looks
exactly like a torn write.

### Snapshots

A log that only grows would fill the disk. Every so often a server saves its
whole state in `snap-<index>-<term>.snap` and starts a new log after it. The
file is written under a temporary name, synced, renamed, and then the directory
is synced. Only after that may the old log go.

A follower that needs entries which the leader has already dropped receives the
snapshot instead.

The new log is written the same way: complete under a temporary name first, and
then renamed. A half-written replacement could otherwise cut off entries that
were already safe in the old one.

## Decisions and their price

| Decision | Why | Price |
|---|---|---|
| Consensus core without I/O | The simulator tests the real code | The caller has to follow a strict order |
| One goroutine owns a replica | No locks around the algorithm, and writes are batched naturally | One core limits the write rate |
| Write to disk, then send | Simple, and the ordering rule holds without exceptions | The leader's `fsync` and the followers' happen one after the other. Raft allows the leader to do its own in parallel |
| ReadIndex, not leases | Correct whatever clocks do | One round trip per batch of reads |
| Snapshots of the whole state, held in memory while written | Simple and easy to verify | The server pauses while it writes one, so the data has to fit in memory with room to spare |
| HTTP between servers | Standard library only, easy to inspect | More overhead than a custom protocol |
| "Outcome unknown" instead of an error | It is the truth | Clients have to deal with it; sessions make that easy |
