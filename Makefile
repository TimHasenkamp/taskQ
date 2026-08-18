.PHONY: build test test-integration lint run-example run-dashboard clean

# Windows builds need the .exe suffix so the binary is runnable.
ifeq ($(OS),Windows_NT)
BINEXT := .exe
endif

build: ## build the taskq binary and all packages
	go build ./...
	go build -trimpath -o bin/taskq$(BINEXT) ./cmd/taskq

test: ## unit + in-process integration tests (miniredis, no docker needed)
	go test -race ./...

test-integration: ## tests against a real Valkey (docker compose)
	docker compose up -d --wait valkey
	TASKQ_TEST_URL=redis://127.0.0.1:6379/15 go test -race -count=1 ./...

lint: ## golangci-lint (https://golangci-lint.run)
	golangci-lint run

run-example: ## start valkey, enqueue demo tasks, run the example worker (Ctrl+C to stop)
	docker compose up -d --wait valkey
	go run ./examples/producer
	go run ./examples/worker

run-dashboard: ## start the web dashboard on :8420
	go run ./cmd/taskq dashboard -addr :8420

clean:
	rm -rf bin