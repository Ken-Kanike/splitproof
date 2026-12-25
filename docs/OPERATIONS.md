# Operations

**There is no authentication and no encryption.** Keep both ports of every
server away from networks that you do not trust, above all the internet.

## Running a cluster

### On one machine

```console
$ scripts/cluster.sh start          # three servers; "start 5" for five
$ scripts/cluster.sh status
$ scripts/cluster.sh kill-leader    # kill -9, as in a crash
$ scripts/cluster.sh kill 2
$ scripts/cluster.sh restart 2
$ scripts/cluster.sh logs 2
$ scripts/cluster.sh stop
$ scripts/cluster.sh clean          # deletes ./data, after asking
```

Clients reach server N at `http://127.0.0.1:800N`.

### With Docker

```console
$ docker compose up --build --detach
$ docker compose exec node1 /bin/splitctl status -servers http://node1:8000,http://node2:8000,http://node3:8000
$ docker compose kill node1
$ docker compose down               # the data stays in named volumes
```

### On several machines

Run one server per machine. All get the same `-peers` and `-clients`:

```console
$ splitproof -id 1 -data /var/lib/splitproof \
    -listen-client 10.0.0.1:8001 -listen-peer 10.0.0.1:7001 \
    -peers   1=http://10.0.0.1:7001,2=http://10.0.0.2:7001,3=http://10.0.0.3:7001 \
    -clients 1=http://10.0.0.1:8001,2=http://10.0.0.2:8001,3=http://10.0.0.3:8001
```

[deploy/splitproof.service](../deploy/splitproof.service) does this with systemd,
and says at its top how to install it. It starts a server again after a crash,
but not after one that stopped itself because of its disk.

Use three or five servers. Three survive the loss of one, and five the loss of
two. A fourth server adds no safety over three. The set of servers cannot change
later.

## Flags of `splitproof`

| Flag | Default | Meaning |
|---|---|---|
| `-id` | `1` | ID of this server, at least 1 |
| `-data` | `data/<id>` | Directory for the log and snapshots |
| `-listen-client` | `127.0.0.1:8001` | Address for clients |
| `-listen-peer` | `127.0.0.1:7001` | Address for the other servers |
| `-peers` | only itself | All servers and the URLs they use among themselves |
| `-clients` | none | All servers and the URLs that clients use, for hints to the leader |
| `-tick` | `20ms` | Unit of time for the next two |
| `-election-ticks` | `25` | Ticks without a leader before an election. The real wait is one to two times as long |
| `-heartbeat-ticks` | `3` | Ticks between two signs of life from the leader |
| `-snapshot-every` | `10000` | Entries between two snapshots. Large values make them more frequent |
| `-request-timeout` | `5s` | How long a client's request may wait for the cluster |
| `-log-format` | `text` | `text` or `json` |
| `-log-level` | `info` | `debug`, `info`, `warn` or `error` |
| `-healthcheck` | none | Ask the server at this URL whether it is healthy, then exit |
| `-version` | | Print the version and exit |

Exit codes: 0 after a normal stop, 1 if the server could not start or stopped
itself, 2 for wrong flags.

## `splitctl`

```console
$ splitctl put city Mumbai
$ splitctl get city
$ splitctl cas -expect Mumbai city Pune
$ splitctl cas -expect-missing city Delhi
$ splitctl delete city
$ splitctl status
$ splitctl bench -duration 10s -clients 16 -mix mixed
```

`-servers` takes a list of URLs, and `-timeout` says how long to keep trying.

| Exit code | Meaning |
|---|---|
| 0 | Done |
| 1 | Refused: nothing was changed |
| 2 | Wrong usage |
| 3 | The key does not exist |
| 4 | Outcome unknown: the write may have happened, or may still happen |
| 5 | The key did not hold what `cas` expected |

## HTTP API

| Request | Body | Success |
|---|---|---|
| `GET /v1/kv/{key}` | | `{"key":"city","value":"Mumbai"}` |
| `PUT /v1/kv/{key}` | `{"value":"Mumbai"}` | `{"ok":true,"index":41}` |
| `DELETE /v1/kv/{key}` | | `{"ok":true,"index":42}` |
| `POST /v1/cas/{key}` | `{"expect":"Mumbai","value":"Pune"}` | `{"swapped":true}`, or 409 with `{"swapped":false,"current":"..."}` |
| `POST /v1/session` | | `{"session":7}` |
| `GET /v1/status` | | Role, term, leader and log positions |
| `GET /healthz` | | 200 if the process and its disk work |
| `GET /metrics` | | Prometheus text format |

In `cas`, `"expect": null` means that the key must not exist. Keys may contain
slashes and have at most 1,024 bytes. Values have at most 1 MiB.

`/healthz` does not say whether there is a majority. Restarting a healthy server
because others are down would only make things worse. Its field `ready` says
whether the server knows a leader.

### Errors

Every error has a stable code in `error` and a sentence in `message`. For writes,
`applied` says `no` or `unknown`.

| Status | Code | Meaning |
|---|---|---|
| 400 | `bad_key`, `bad_body`, `bad_session` | The request makes no sense |
| 403 | `cross_origin` | A web page of another origin tried to write |
| 404 | `not_found` | The key does not exist |
| 404, 405 | `unknown_path`, `method_not_allowed` | There is no such operation |
| 409 | `superseded` | The session has moved on to a later write |
| 410 | `session_expired` | The servers do not know this session |
| 413 | `too_large` | The value is too large |
| 421 | `not_leader` | Ask the server in `leader.url`, also in the header `Splitproof-Leader` |
| 503 | `no_leader`, `busy`, `retry`, `stopping` | Nothing happened. Try again soon |
| 503 | `failed` | This server has stopped itself |
| 504 | `outcome_unknown` | The write may have been applied, or may still be |
| 504 | `timeout` | A read was not confirmed in time |

### Writes that are safe to repeat

Open a session with `POST /v1/session`. Send each write with the headers
`Splitproof-Session` and `Splitproof-Seq`, numbered 1, 2, 3 and so on. To repeat
a write, send the same number again. It is applied at most once. Finish one
write before you start the next.

## Metrics

All names start with `splitproof_`.

| Metric | Meaning |
|---|---|
| `is_leader`, `leader_id`, `role`, `term` | Who leads, as this server sees it |
| `commit_index`, `applied_index`, `last_index`, `snapshot_index` | Positions in the log |
| `elections_total`, `leader_changes_total` | Unrest in the cluster |
| `requests_total`, `request_duration_seconds` | Client requests by operation and outcome |
| `flush_duration_seconds`, `fsyncs_total` | Work of the disk |
| `raft_messages_sent_total`, `_received_total`, `_dropped_total`, `raft_send_failures_total` | Traffic with each peer |
| `inbox_dropped_total` | Messages dropped because this server could not keep up |
| `keys`, `uptime_seconds`, `build_info` | General facts |

Worth an alert: no server with `is_leader` 1, a growing `leader_changes_total`, or
a server whose `applied_index` stays behind the others.

## When something goes wrong

**A server crashed.** Start it again with the same flags and directory. It
recovers by itself and copies what it missed.

**A majority is down.** Reads and writes stop. Bring servers back until a majority
runs. Nothing else is needed.

**A server stops with a disk error.** It stops on purpose after a failed write or
sync. Check the disk, and reboot the machine before starting the server again:
after a failed sync the system may show data that is not on the disk.

**A server refuses to start because its log is corrupt.** Data that it once
confirmed is damaged. Do not edit or delete single files. Keep the directory,
check the disk, and restore a full copy of this server's directory if it was
taken after the damaged write. An older copy is not safe, see below.

**The directory of a server is lost.** Do not start that server with an empty
directory. It would have forgotten its votes and the entries it confirmed, and
others count on both. Adding a fresh server needs membership changes, which
Splitproof does not have. While a majority of the others runs, the cluster works
without it. To get back to full strength, read the data out through the API and
load it into a new cluster.

**Elections keep happening.** The disk or the network is slower than the timeouts
allow. Look at `flush_duration_seconds`, and raise `-election-ticks` on all
servers.
