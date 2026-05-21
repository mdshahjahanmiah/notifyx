BINARY := notify

# Auto-detect CLI directory
CLI_DIR := $(shell if [ -d cmd/notify ]; then echo cmd/notify; elif [ -d cmd/client ]; then echo cmd/client; else echo ""; fi)

SERVER_DIR := cmd/server

.PHONY: build server run test race clean check

## Check required folders
check:
	@if [ -z "$(CLI_DIR)" ]; then \
		echo "Error: neither cmd/notify nor cmd/client exists"; \
		exit 1; \
	fi

## Build CLI
build: check
	go build -o $(BINARY) ./$(CLI_DIR)

## Run server
server:
	go run ./$(SERVER_DIR)

## Run demo (requires server running)
run: build
	printf "hello\nrefurbed\n" | ./$(BINARY) --url=http://localhost:8080/notify --interval=1s

## Run tests
test:
	go test ./...

## Run tests with race detector
race:
	go test -race ./...

## Clean binary
clean:
	rm -f $(BINARY)