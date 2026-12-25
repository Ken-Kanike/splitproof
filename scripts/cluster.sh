#!/usr/bin/env bash
# Runs a cluster on this machine, without Docker. It works with the old bash
# that macOS ships.
#
# These variables change the defaults, so that a second cluster can run beside
# the first: BIN (binaries), DATA (data, logs and process IDs), CLIENT_PORT and
# PEER_PORT (server N uses the given port plus N).
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
BIN=${BIN:-$root/bin}
DATA=${DATA:-$root/data}
CLIENT_PORT=${CLIENT_PORT:-8000}
PEER_PORT=${PEER_PORT:-7000}

usage() {
    cat <<EOF
Usage: scripts/cluster.sh <command>

  start [n]      build the program and start n servers (default 3)
  stop           stop all servers
  status         show all servers
  kill <id>      kill a server without warning, as a crash would
  kill-leader    kill the leader
  restart <id>   start a server again, after stopping it if it runs
  logs <id>      show the end of a server's log
  clean [-y]     delete all data (-y: without asking)
EOF
}

die() {
    echo "cluster.sh: $*" >&2
    exit 1
}

size() { cat "$DATA/size" 2>/dev/null || die "there is no cluster in $DATA; run: scripts/cluster.sh start"; }

# list prints the addresses of all servers. The first argument is the port that
# comes before that of server 1. With "ids", each address has its ID in front.
list() {
    local out="" n total
    total=$(size)
    for ((n = 1; n <= total; n++)); do
        out="$out${out:+,}"
        if [ "${2:-}" = ids ]; then out="$out$n="; fi
        out="${out}http://127.0.0.1:$(($1 + n))"
    done
    echo "$out"
}

ctl() {
    local command=$1
    shift
    "$BIN/splitctl" "$command" -servers "$(list "$CLIENT_PORT")" "$@"
}

check_id() {
    case ${1:-} in
    '' | *[!0-9]*) die "give the ID of a server, such as 1" ;;
    esac
    if [ "$1" -lt 1 ] || [ "$1" -gt "$(size)" ]; then die "there is no server $1"; fi
}

# pid_of prints the process ID of a server if it runs. A process ID in a file
# can be out of date and belong to another program by now, so this looks at what
# the process really is before anything gets to kill it.
pid_of() {
    local pid command
    pid=$(cat "$DATA/$1.pid" 2>/dev/null) || return 1
    command=$(ps -ww -p "$pid" -o args= 2>/dev/null) || return 1
    case $command in
    "$BIN/splitproof -id $1 -data $DATA/$1 "*) echo "$pid" ;;
    *) return 1 ;;
    esac
}

launch() {
    local id=$1
    if pid_of "$id" >/dev/null; then
        echo "server $id is running already"
        return
    fi
    nohup "$BIN/splitproof" -id "$id" -data "$DATA/$id" \
        -listen-client "127.0.0.1:$((CLIENT_PORT + id))" -listen-peer "127.0.0.1:$((PEER_PORT + id))" \
        -peers "$(list "$PEER_PORT" ids)" -clients "$(list "$CLIENT_PORT" ids)" \
        >>"$DATA/$id.log" 2>&1 </dev/null &
    echo $! >"$DATA/$id.pid"
    echo "server $id: http://127.0.0.1:$((CLIENT_PORT + id))"
}

wait_for_leader() {
    local tries=0 id
    until id=$(ctl status -leader 2>/dev/null); do
        tries=$((tries + 1))
        if [ "$tries" -ge 100 ]; then die "no leader after 10 seconds; look at: scripts/cluster.sh logs 1"; fi
        sleep 0.1
    done
    echo "server $id is the leader"
}

# end sends a signal to a server and waits until it is gone.
end() {
    local id=$1 signal=$2 pid tries=0
    if ! pid=$(pid_of "$id"); then
        echo "server $id is not running"
        return
    fi
    kill "-$signal" "$pid"
    while pid_of "$id" >/dev/null; do
        tries=$((tries + 1))
        if [ "$tries" -ge 200 ]; then die "server $id (process $pid) does not end"; fi
        sleep 0.1
    done
    echo "server $id has ended"
}

start() {
    local n=${1:-3} id
    case $n in
    '' | *[!0-9]* | 0) die "the number of servers must be at least 1" ;;
    esac
    if [ -f "$DATA/size" ] && [ "$(size)" != "$n" ]; then
        die "the data in $DATA belongs to a cluster of $(size) servers; start that many, or run: scripts/cluster.sh clean"
    fi
    mkdir -p "$BIN" "$DATA"
    (cd "$root" && go build -o "$BIN/" ./cmd/splitproof ./cmd/splitctl)
    echo "$n" >"$DATA/size"
    for ((id = 1; id <= n; id++)); do launch "$id"; done
    wait_for_leader
}

stop() {
    local id total
    total=$(size)
    for ((id = 1; id <= total; id++)); do end "$id" TERM; done
}

clean() {
    local id total answer
    if [ ! -d "$DATA" ]; then
        echo "there is nothing to delete"
        return
    fi
    # The file with the size shows that this script made the directory. Without
    # it, size ends the script here and nothing is deleted.
    total=$(size)
    for ((id = 1; id <= total; id++)); do
        if pid_of "$id" >/dev/null; then die "server $id is running; run: scripts/cluster.sh stop"; fi
    done
    if [ "${1:-}" != -y ]; then
        printf 'Delete the data of all %s servers in %s? [y/N] ' "$total" "$DATA"
        read -r answer
        if [ "$answer" != y ]; then die "nothing was deleted"; fi
    fi
    # Only what this script created goes, one server at a time.
    for ((id = 1; id <= total; id++)); do
        rm -rf "${DATA:?}/${id:?}" "${DATA:?}/${id:?}.log" "${DATA:?}/${id:?}.pid"
    done
    rm -f "${DATA:?}/size"
    rmdir "$DATA" 2>/dev/null || echo "$DATA holds other files, which were left alone"
}

command=${1:-}
if [ $# -gt 0 ]; then shift; fi
case $command in
start) start "$@" ;;
stop) stop ;;
status) ctl status ;;
kill)
    check_id "${1:-}"
    end "$1" KILL
    ;;
kill-leader)
    id=$(ctl status -leader) || die "there is no leader to kill"
    end "$id" KILL
    ;;
restart)
    check_id "${1:-}"
    if pid_of "$1" >/dev/null; then end "$1" TERM; fi
    launch "$1"
    wait_for_leader
    ;;
logs)
    check_id "${1:-}"
    tail -n 50 "$DATA/$1.log"
    ;;
clean) clean "$@" ;;
'' | help | -h | --help) usage ;;
*)
    usage >&2
    exit 2
    ;;
esac
