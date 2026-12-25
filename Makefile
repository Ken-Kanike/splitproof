.PHONY: build test vet web

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

# Builds the simulation for the live page into web/.
web:
	scripts/build-web.sh
