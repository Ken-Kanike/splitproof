#!/usr/bin/env bash
# Starts a cluster of three real servers beside any other and runs the tests of
# all examples against it. With POSTGRES set to a connection string, the worker
# writes to PostgreSQL instead of SQLite, which needs the package psycopg.
set -euo pipefail
cd "$(dirname "$0")/.."

folder=$(mktemp -d)
export BIN=$folder/bin DATA=$folder/data CLIENT_PORT=${CLIENT_PORT:-18000} PEER_PORT=${PEER_PORT:-17000}
export SPLITPROOF=http://127.0.0.1:$((CLIENT_PORT + 1)),http://127.0.0.1:$((CLIENT_PORT + 2)),http://127.0.0.1:$((CLIENT_PORT + 3))
trap 'scripts/cluster.sh stop; rm -rf "${folder:?}"' EXIT
scripts/cluster.sh start

echo "--- Go"
go build -o "$folder/sequence" ./examples/go
for _ in $(seq 20); do "$folder/sequence" -servers "$SPLITPROOF" invoice & done | sort -n | uniq >"$folder/numbers"
diff <(seq 20) "$folder/numbers" # twenty programs at once, twenty different numbers

echo "--- Python"
python3 -B examples/python/test_examples.py

echo "--- Node"
node --test examples/node/test.mjs
