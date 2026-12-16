# llm-turnstile

A small proxy that sits in front of [LM Studio](https://lmstudio.ai) and lets
several apps share one GPU that holds one large model at a time.

**Status: early development.** The proxy and its scheduler are not implemented
yet; the server only answers `/health`.

## Why

When a request asks for a model that is not loaded, LM Studio swaps models right
away, without waiting for requests that are still running. Those fail with
`400 {"error":"Model unloaded."}`. Two apps that use different models can keep
breaking each other's requests this way.

## Planned behaviour

- Requests for the loaded model run in parallel, up to a limit.
- A request for another model waits until the running ones are done. Only then is
  the model swapped, with explicit unload and load calls.
- A waiting model gets its turn after a configurable time, so a busy app cannot
  starve the others.
- Embedding requests run alongside the loaded model.
- Each app has its own API key and priority.
- A status page shows the loaded model, the queue and what is running.

Out of scope for now: several GPU machines, hosted models, a database and an
admin UI.

## Quick Start

### 1. Installation

```sh
make install-hooks   # set up pre-commit + pre-push hooks
```

### 2. Development

```sh
make build           # compile all packages
make test            # run tests with race detection
```

### 3. Run the server

```sh
cp config.example.yaml config.yaml
go run ./cmd/server -config ./config.yaml
```

The server listens on the address from `config.yaml` (default `:8080`) and
exposes a `/health` endpoint.

## Commands

| Command | Does |
|---------|------|
| `make install-hooks` | Install pre-commit + pre-push hooks. |
| `make test` | Run Go tests with race detection and coverage. |
| `make lint` | Run pre-commit on all files (not golangci-lint). |
| `make fmt` | Format Go code. |
| `make vet` | Run go vet. |
| `make tidy` | Run go mod tidy. |
| `make vulncheck` | Check for known vulnerabilities. |
| `make build` | Build all packages. |
| `make golangci-lint` | Run the pinned golangci-lint. |
| `make check` | Pre-PR gate: lint, test, build and golangci-lint. |
| `make clean` | Remove build artifacts and caches. |

## Security

- This project follows the [s3ntin3l8 Global Security Policy](https://github.com/s3ntin3l8/.github/blob/main/SECURITY.md).
- Security scans (CodeQL) and dependency reviews are automated in the CI pipeline.
- `detect-secrets` runs in pre-commit and CI against `.secrets.baseline`.

## Releases

Releases are automated via [Release Please](https://github.com/googleapis/release-please).
Use [Conventional Commits](https://www.conventionalcommits.org/) to trigger version bumps.

## License

Copyright (C) 2026 Björn Hansen

This program is free software: you can redistribute it and/or modify it under
the terms of the GNU Affero General Public License as published by the Free
Software Foundation, either version 3 of the License, or (at your option) any
later version. See [LICENSE](LICENSE).
