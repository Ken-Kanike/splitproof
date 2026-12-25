#!/usr/bin/env bash
# Measures a fresh cluster of three servers on this machine and prints a report
# in Markdown. All servers and the load share one machine and one disk, so the
# numbers say little about a real cluster.
#
# DURATION is the length of each measurement (default 10s), and FAILOVERS how
# often the leader is killed (default 5). The data goes to a new directory
# inside the one that TMPDIR names. If that is in memory, choose another one:
# syncing to memory costs nothing, and the results would be too good.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
DURATION=${DURATION:-10s}
FAILOVERS=${FAILOVERS:-5}
work=$(mktemp -d "${TMPDIR:-/tmp}/splitproof-bench.XXXXXX")
export BIN=$work/bin DATA=$work/data CLIENT_PORT=${CLIENT_PORT:-18000} PEER_PORT=${PEER_PORT:-17000}
cluster=$root/scripts/cluster.sh

finish() {
    "$cluster" stop >/dev/null 2>&1 || true
    rm -rf "${work:?}"
}
trap finish EXIT

"$cluster" start 3 >/dev/null
servers=http://127.0.0.1:$((CLIENT_PORT + 1)),http://127.0.0.1:$((CLIENT_PORT + 2)),http://127.0.0.1:$((CLIENT_PORT + 3))

if [ "$(uname)" = Darwin ]; then
    cpu=$(sysctl -n machdep.cpu.brand_string)
    cores=$(sysctl -n hw.ncpu)
    memory=$(($(sysctl -n hw.memsize) / 1073741824))
    os="macOS $(sw_vers -productVersion)"
    fs=apfs
else
    cpu=$(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -n 1)
    cores=$(nproc)
    memory=$(awk '/^MemTotal/ {printf "%.0f", $2 / 1048576}' /proc/meminfo)
    os=$(sed -n 's/^PRETTY_NAME=//p' /etc/os-release | tr -d '"')
    fs=$(df -T "$work" | awk 'NR == 2 {print $2}')
fi
cat <<EOF
## Benchmark

| | |
|---|---|
| CPU | ${cpu:-unknown}, $cores cores |
| Memory | $memory GiB |
| System | $os, kernel $(uname -r) |
| Filesystem | $fs |
| Go | $(go env GOVERSION) |
| Commit | $(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown) |

Three servers and the load on one machine. Every write is synced to disk on a
majority of the servers before it is confirmed.
EOF

measure() {
    printf '\n```\n$ splitctl bench'
    printf ' %s' "$@"
    printf '\n'
    "$BIN/splitctl" bench -servers "$servers" "$@"
    printf '```\n'
}

measure -duration "$DURATION" -clients 1 -mix write
measure -duration "$DURATION" -clients 16 -mix write
measure -duration "$DURATION" -clients 64 -mix write
measure -duration "$DURATION" -clients 16 -mix read
measure -duration "$DURATION" -clients 16 -mix mixed

cat <<'EOF'

### Failover

The leader is killed with `kill -9` under load. This is the longest time between
two successful writes, as the clients saw it.

```
$ splitctl bench -failover -duration 5s -clients 8
EOF
for ((i = 1; i <= FAILOVERS; i++)); do
    "$BIN/splitctl" bench -servers "$servers" -failover -duration 5s -clients 8 >"$work/failover" &
    load=$!
    until grep -q writing "$work/failover"; do
        kill -0 "$load" 2>/dev/null || break
        sleep 0.1
    done
    sleep 1
    killed=$("$cluster" kill-leader | awk '{print $2}')
    wait "$load"
    printf 'server %s killed: %s\n' "$killed" "$(grep 'longest gap' "$work/failover")"
    "$cluster" restart "$killed" >/dev/null
    sleep 1
done
echo '```'
