.PHONY: build test vet web cluster bench

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

# Builds the simulation for the live page into web/.
web:
	scripts/build-web.sh

# Three servers on this machine, at http://127.0.0.1:8001 to 8003.
cluster:
	scripts/cluster.sh start

bench:
	scripts/bench.sh
