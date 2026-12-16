.DEFAULT_GOAL := help
.PHONY: help install-hooks test lint fmt vet tidy vulncheck build golangci-lint check clean

GOLANGCI_LINT_VERSION ?= v2.14.0

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

install-hooks: ## Install pre-commit hooks
	pip install pre-commit
	pre-commit install
	pre-commit install --hook-type pre-push

test: ## Run tests with race detector
	go test -race -coverprofile=coverage.txt -covermode=atomic -coverpkg=./... ./...

lint: ## Run pre-commit on all files
	pre-commit run --all-files

fmt: ## Format Go code
	gofmt -w .
	goimports -w . 2>/dev/null || true

vet: ## Run go vet
	go vet ./...

tidy: ## Tidy Go modules
	go mod tidy

vulncheck: ## Check for known vulnerabilities
	GOTOOLCHAIN=$$(go env GOVERSION)+auto go install golang.org/x/vuln/cmd/govulncheck@latest
	$$(go env GOPATH)/bin/govulncheck ./...

build: ## Build all packages
	go build ./...

golangci-lint: ## Run the pinned golangci-lint (not covered by make lint)
	GOTOOLCHAIN=$$(go env GOVERSION)+auto go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run

check: lint test build golangci-lint ## Pre-PR gate

clean: ## Remove build artifacts and caches
	rm -f coverage.txt
	go clean -testcache
