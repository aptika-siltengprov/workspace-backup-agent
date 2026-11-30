APP := meeatwork-worspace-agent-golang
CMD := ./cmd/$(APP)
BIN := bin/$(APP)

.PHONY: help serve run build fmt fmt-check vet test check docker-build clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

serve: ## Run the agent in serve mode (loads ./.env automatically)
	go run $(CMD) serve

run: ## Run a single backup job immediately (loads ./.env automatically)
	go run $(CMD) run

build: ## Build binary to bin/$(APP)
	@mkdir -p bin
	go build -o $(BIN) $(CMD)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Check formatting without modifying files
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "Unformatted files:"; echo "$$out"; exit 1; fi

vet: ## Run go vet
	go vet ./...

test: ## Run all tests with race detector
	go test -race ./...

check: fmt-check vet test ## Run format check, vet, and race tests

docker-build: ## Build Docker image
	docker build -t $(APP) .

clean: ## Remove build artifacts
	rm -rf bin
