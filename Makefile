.PHONY: test vet race build build-linux build-darwin build-release build-all docker-build verify tidy

GO ?= go
BINARY ?= stream-miner-siphon
DIST_DIR ?= dist
VERSION ?= 0.1.0-dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.version=$(VERSION)+$(COMMIT)

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

race:
	CGO_ENABLED=1 $(GO) test -race ./...

build:
	mkdir -p bin
	CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/stream-miner-siphon

build-linux:
	mkdir -p "$(DIST_DIR)"
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o "$(DIST_DIR)/$(BINARY)-linux-amd64" ./cmd/stream-miner-siphon
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o "$(DIST_DIR)/$(BINARY)-linux-arm64" ./cmd/stream-miner-siphon

build-darwin:
	mkdir -p "$(DIST_DIR)"
	GOOS=darwin GOARCH=amd64 CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o "$(DIST_DIR)/$(BINARY)-darwin-amd64" ./cmd/stream-miner-siphon
	GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o "$(DIST_DIR)/$(BINARY)-darwin-arm64" ./cmd/stream-miner-siphon

build-release: build-linux build-darwin

build-all: build-release
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o "$(DIST_DIR)/$(BINARY)-windows-amd64.exe" ./cmd/stream-miner-siphon

docker-build:
	docker build --build-arg VERSION="$(VERSION)" --build-arg COMMIT="$(COMMIT)" -t stream-miner-siphon:$(VERSION) .

verify: test vet race build

tidy:
	$(GO) mod tidy
