#!/usr/bin/env bash
# Builds the simulation for the live page. The result is the folder web/, which
# can be served as it is by any static web server.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p web
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o web/splitproof.wasm ./cmd/wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/wasm_exec.js

size=$(wc -c < web/splitproof.wasm)
packed=$(gzip -9 -c web/splitproof.wasm | wc -c)
echo "web/splitproof.wasm: $((size / 1024)) KiB, $((packed / 1024)) KiB when compressed for download"
