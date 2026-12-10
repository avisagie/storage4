.PHONY: check fmt vet staticcheck test build version

check: fmt vet staticcheck test

fmt:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	go vet ./...
	go vet -tags e2e ./cmd/store

staticcheck:
	staticcheck ./...

test:
	go test -race ./...

VERSION := $(shell scripts/version.sh)

build:
	CGO_ENABLED=0 go build -ldflags "-X main.version=$(VERSION)" -o bin/store ./cmd/store

version:
	@scripts/version.sh

.PHONY: sim-sweep
# Many more seeds than `make check` runs: make sim-sweep SEEDS=2000 START=1000
SEEDS ?= 1000
START ?= 1
sim-sweep:
	SIM_SEEDS=$(SEEDS) SIM_START=$(START) go test -run TestSeeds -timeout 30m ./sim

.PHONY: pg-start pg-stop
pg-start:
	scripts/pg-start.sh
pg-stop:
	scripts/pg-stop.sh

.PHONY: e2e
# L4 drills: real binaries, throwaway PostgreSQL clusters of their own.
e2e:
	go test -tags e2e -run E2E -count=1 -timeout 20m -v ./cmd/store
