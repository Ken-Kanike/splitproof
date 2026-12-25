#!/usr/bin/env bash
# Runs the same seeds as a native program and as WebAssembly, and compares the
# hash of everything that happened. Equal hashes mean that a seed found on one
# machine can be replayed on any other, and that the page runs the same thing
# that the tests run. Needs Node.js.
set -euo pipefail
cd "$(dirname "$0")/.."

count=${1:-50}
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

go run ./cmd/splitsim -count "$count" -hashes > "$dir/native"
GOOS=js GOARCH=wasm go build -o "$dir/splitsim.wasm" ./cmd/splitsim
# Go gives a WebAssembly program only 8 KiB for its environment, so pass a small one.
env -i PATH="$PATH" "$(go env GOROOT)/lib/wasm/go_js_wasm_exec" "$dir/splitsim.wasm" -count "$count" -hashes > "$dir/wasm"

if ! diff "$dir/native" "$dir/wasm"; then
  echo "native Go and WebAssembly disagree" >&2
  exit 1
fi
echo "$count seeds: native Go and WebAssembly gave the same trace hashes"
