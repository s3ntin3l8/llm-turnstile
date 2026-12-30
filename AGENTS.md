# AGENTS.md — llm-turnstile

A queueing proxy in front of LM Studio, so that several apps can share one GPU
without model swaps killing each other's requests. Go standard library first,
single instance, state in memory. See `README.md` for what it does. CI/CD
comes from the centralized workflows in
[`s3ntin3l8/.github`](https://github.com/s3ntin3l8/.github).

The repo is public: keep real hostnames, LAN addresses and API keys out of code,
tests, docs, issues and pull requests.

## File size

No source or test file may pass 1200 code lines (blank and comment-only lines excluded; tests count). Files already over the limit are recorded in `.filelength-baseline.json` and may only shrink: put new code in a sibling file and never raise a baseline entry. After splitting a baselined file, run `filelength -update` (install a [release](https://github.com/s3ntin3l8/filelength/releases), or `go run github.com/s3ntin3l8/filelength/cmd/filelength@v0.4.0 -update`). The check runs as the `filelength` pre-commit hook and as the `file-length` CI job, which also refuses an added or raised baseline entry. A new project starts with an empty baseline; keep it that way.

## Commands (Makefile)

| Command | Does |
|---------|------|
| `make install-hooks` | Install pre-commit + pre-push hooks. |
| `make test` | Run Go tests with race detection and coverage. |
| `make lint` | Run pre-commit on all files (gofmt, go vet, go mod tidy, detect-secrets and file checks). Does **not** run golangci-lint, which is a pre-push hook. |
| `make fmt` | Format Go code with gofmt (and goimports if available). |
| `make vet` | Run go vet. |
| `make tidy` | Run go mod tidy. |
| `make vulncheck` | Run govulncheck for known vulnerabilities. |
| `make build` | Build all packages. |
| `make golangci-lint` | Run the golangci-lint version pinned by `GOLANGCI_LINT_VERSION`. |
| `make check` | Pre-PR gate: `lint`, `test`, `build`, `golangci-lint`. Run `make vulncheck` separately. |
| `make clean` | Remove build artifacts and test caches. |

## Layout

| Path | Responsibility |
|---|---|
| `cmd/server/main.go` | Entrypoint: flag parsing, config loading, `signal.NotifyContext` |
| `cmd/server/serve.go` | Wires client, scheduler, proxy and HTTP server, and owns the shutdown order |
| `cmd/server/health.go` | The `-healthcheck` self-probe used by the Dockerfile's `HEALTHCHECK` (normalizes a wildcard listen address like `0.0.0.0:8080` to a loopback URL before probing) |
| `cmd/server/*_test.go` | End-to-end tests through the real wiring. `fake_test.go` is a stand-in LM Studio that fails the test when it is used badly |
| `internal/config/` | YAML config loader and validation, with `${VAR}` environment expansion (no `:-default` support — see `config.example.yaml`'s comment) |
| `internal/httpapi/` | `net/http` server setup: route mux, security headers, panic recovery, request logging (`AddLogAttrs`), `/health` |
| `internal/proxy/` | The `/v1` API: API keys, model check, lease, `httputil.ReverseProxy`, OpenAI-style errors |
| `internal/status/` | The operator's page: `/status`, `/status.json`, `/status.css`, behind its own password. `html/template` and CSS embedded in the binary. `routes` in `serve.go` mounts it only when enabled |
| `internal/lmstudio/` | LM Studio's management API; the scheduler's `Backend` |
| `internal/scheduler/` | Decides which request may use the model server, and is the only thing that loads or unloads models. One goroutine owns the state (`loop.go`); backend calls run in a helper goroutine. Talks to the server through the `Backend` interface; no `net/http` |
| `config.example.yaml` | Reference config with `${VAR}` placeholders |
| `.golangci.yml` | golangci-lint linters and formatters |
| `Dockerfile` | Multi-stage build → distroless non-root runtime with `HEALTHCHECK`, version stamped via `-ldflags -X main.version=...` |
| `.github/workflows/` | Thin callers of the reusable workflows in `s3ntin3l8/.github` |
| `.dockerignore` | Keeps VCS, agent, local config and build output out of the image build context |
| `.github/pull_request_template.md`, `.github/ISSUE_TEMPLATE/` | PR checklist and issue blueprint |
| `.editorconfig` | Shared editor settings (LF, UTF-8, final newline; tabs for Go) |
| `.claude/` | `settings.json` + `hooks/session-start.sh`: a SessionStart hook that installs Go deps and tooling (pre-commit, golangci-lint, govulncheck) so [Claude Code on the web](https://code.claude.com/docs/en/claude-code-on-the-web) sessions can build, test, and lint. Runs only in the remote env |

## Key invariants

Rules a change to this repo should not silently break, with the reasoning behind each — add to
this list as the codebase grows:

- **`config.example.yaml`'s values must be literal, not `${VAR:-default}`.** `expandEnv`
  (`internal/config/config.go`) captures everything between `${` and `}` as one literal
  environment-variable name; it does not parse a `:-default` separator. A value like
  `"${LISTEN_ADDR:-:8080}"` therefore becomes the *literal string* `"${LISTEN_ADDR:-:8080}"`
  whenever `LISTEN_ADDR` is unset, not the intended default — this was a real bug in this file
  once. Use `${VAR}` only for values genuinely meant to be environment-driven, and match
  `defaultConfig()`'s Go-side defaults for the example's literal values.
- **A failed listen exits non-zero.** A server that cannot bind its address must not look like a
  clean shutdown to its supervisor.
- **Recovery middleware re-panics `http.ErrAbortHandler`.** Swallowing it would turn an aborted
  stream into one that looks complete.
- **Response-writer wrappers must implement `Unwrap`.** `http.ResponseController` needs it to
  reach the underlying writer for flushing, deadlines and streaming.
- **Unknown config keys are an error.** A typo must not silently fall back to a default.
  The config file is a single YAML document: a second document is an error too, not
  silently ignored (an empty trailing document sets nothing and is allowed).
- **Services that stream long responses must override the default 15 s write timeout**, or the
  server cuts the response off.
- **Only the scheduler loads or unloads, and a load or unload runs alone.** A request for a model
  that is not loaded makes LM Studio swap at once, and a competing request cancels a load. So
  nothing is granted unless the loaded state is confirmed, nothing is granted during a backend
  load or unload, and neither starts while any lease is out (embedding model loads included).
- **Every lease must be released.** One that is not blocks all further loads and unloads. The
  scheduler has no run-time limit of its own: the proxy enforces it by cancelling the upstream
  call and releasing.
- **The scheduler loop never blocks on a backend call**, and backend calls use the scheduler's own
  contexts, so no client can cancel a load.
- **A free slot goes by priority, then to the app with the fewest requests running on that
  model, then to the app whose last request on it ended longest ago (one that had none first),
  then by arrival**, chosen anew for every grant, since each grant changes the counts. Without the third rule the counts
  are all zero whenever a one-slot model is free, and one backlog holds up every other app.
  Slots are work-conserving: one stays empty only if nobody may use it (swap under way,
  admissions stopped, or the app's `maxParallel`).
- **An overdue waiter for a loaded model goes first only if its app has had nothing running on
  that model for `FairnessWait`.** All of a backlog becomes overdue, which would undo priority
  and sharing. "Nothing running now" is not enough: with one slot that is true at every grant.
  For choosing the next model, overdue waiters come first, longest waiting first.
- **A high request for a chat model that is not loaded is urgent:** it stops admissions once the
  loaded model's `MinTurn` is over, unless a high request that could be served (not held back
  by `maxParallel`) waits for the loaded model. This is asked again before every grant.
- **A finished load grants before anything else is decided.** Otherwise an overdue waiter for
  another model swaps back before anything has run, and the two swap forever.
- **A freshly loaded chat model gets a minimum turn** (`Config.MinTurn`). Until it ends, overdue
  and urgent waiters do not stop its admissions, so an overdue request waits for the fairness time or the
  rest of the turn, whichever is longer, plus the drain. The turn never keeps an idle model
  loaded, and ends early if the model is lost or a chat switch fails.
- **Every model request holds a lease while it is upstream**, and releases it only when that
  exchange has ended. Nothing else is forwarded to a model: the proxy serves a fixed list of
  endpoints and never LM Studio's `/api/...`.
- **The proxy and LM Studio must read the same `model` from a body.** The key is matched
  exactly and a duplicate is rejected, because `encoding/json` would match `Model` to a struct
  field. The body is forwarded byte for byte.
- **Only listed request headers go upstream** (`rewrite` in `internal/proxy/forward.go`), so
  an app's key, cookies and address cannot.
- **The server's read and write timeouts must not reach queued or running requests.** The
  handler gives the body its own read deadline, clears it, and sets a write deadline once it
  has a lease. Never arm a read deadline on a request without a body: `net/http` is then
  already reading the connection, and the deadline cancels the request.
- **Room for a request body is reserved before it is read and given back when the handler
  returns** (`limits.maxBufferedMiB`), panics included. Queued requests hold their bodies, so
  without it the queue could use up the memory. A request that does not fit is refused at
  once: waiting with a connection open would not free anything.
- **Scheduler errors are tested before context errors**, since a load that timed out matches
  both.
- **Errors sent to apps never carry the backend's text**, which names the upstream host. No log
  line or config error may contain a key, a prompt or a response.
- **The status page shows metadata only:** app and model names, priorities, times, counts.
  Never a prompt, response, key, upstream URL or backend error. It gets a `Snapshot` function,
  the models and the buffered bytes, nothing that could reach those.
- **The status page makes no backend call** and changes nothing: it has no client for the model
  server, and `Snapshot` leaves idle and probe state alone.
- **The status page is off unless enabled, and then needs its own password**, which must not
  equal an app's or the upstream key.
- **The status page works under `default-src 'self'`:** no inline style or script.
- **The scheduler closes as soon as shutdown begins** (`RegisterOnShutdown`), or queued
  requests would wait out the shutdown timeout.
- **LM Studio is never asked to load a model that has an instance**, which could create a
  second one.
- **A switch to a chat model first unloads every other loaded configured chat model, whatever
  type the server reports, and every other loaded unconfigured model of type `llm`.** LM Studio's
  explicit `POST /api/v1/models/load` evicts nothing, so a model the config does not name (loaded
  by hand) would otherwise share the GPU. The list is read inside the switch operation, not taken
  from older state. Configured embedding models and unconfigured models of other types are left
  alone, and loading an embedding model unloads nothing.
  There is no option to turn this off.
- **An idle unload is an ordinary backend operation.** It starts only when nothing runs and
  nothing waits, one at a time, and a failed one fails nobody. `scheduler.idleUnloadSecs` (0 =
  never, so `New` must not turn it into a default) counts per configured model from its last
  request arriving or ending, or from the start of the process. Every try resets the clock, so a
  model that stays loaded is tried again only after another period. Unconfigured models are never
  unloaded for being idle.
- **Only the model list is retried**, on a 5xx answer, because LM Studio answers 5xx for a few
  seconds while a model loads. A load or unload is never repeated, and 4xx, malformed answers and
  connection errors are not retried. The error that is returned is the last answer, not the bare
  deadline.

## CI/CD — uses centralized reusable workflows

Workflows here are **callers** of `s3ntin3l8/.github/.github/workflows/*.yml@main`:
`ci-cd.yml` (ci-go + docker-publish, plus a local `golangci-lint` job), `codeql.yml`, `dependency-review.yml`,
`release-please.yml`, `ghcr-cleanup.yml`, `hermes.yml` (bot reviews, on a self-hosted runner). `build-docker` needs both `test-go` and `golangci-lint`.

**The #1 thing to get right:** a caller job that invokes a reusable workflow needing
write scopes **must declare a `permissions:` block** — the default `GITHUB_TOKEN`
is read-only and the run otherwise fails at startup with zero jobs. The caller's
grant must cover **every** scope the reusable workflow's jobs declare, or the run
fails at startup. `build-docker` needs `contents: read` + `packages: write` +
`id-token: write` (the last for keyless image signing); `codeql` needs
`security-events: write`;
`release-please` needs `contents: write` + `pull-requests: write`. See the
`s3ntin3l8/.github` README for the full table.

`ci-go` reads the Go version from `go.mod`, runs gofmt, go vet, go build, go test
-race with coverage, and govulncheck. The `pre-build-commands` input is available
for project-specific setup (most commonly stubbing `//go:embed` assets); the
`golangci-lint` job needs the same setup step if you add one.

The golangci-lint version is pinned in four places that must move together: the
`Makefile`, `.pre-commit-config.yaml`, `ci-cd.yml` and
`.claude/hooks/session-start.sh`. `govulncheck` and golangci-lint are built with
`GOTOOLCHAIN="$(go env GOVERSION)+auto"`, so the tool is never built with an
older Go than the module's.

> **Codecov TODO:** coverage upload requires a `CODECOV_TOKEN` repo secret and the
> repo onboarded on [codecov.io](https://about.codecov.io/) before results/badges
> show. The workflow runs the upload unconditionally; it just no-ops without the token.

## Conventions

- **Go 1.27+, stdlib-first.** `net/http` router, no framework dependency. The exact patch is the `go` line in `go.mod`;
  bump it when `govulncheck` reports stdlib vulnerabilities.
- **Conventional Commits** — Release Please cuts versions/changelogs from them.
- **Linting enforced** by golangci-lint (`.golangci.yml`) and the pre-commit hooks
  (`.pre-commit-config.yaml`); run `make check` before pushing (the pre-push hooks
  also run govulncheck).
- **Secrets:** never commit real credentials; `detect-secrets` runs in pre-commit
  and CI against `.secrets.baseline` (regenerate with
  `detect-secrets scan --baseline .secrets.baseline` after vetting new detections).

## Documentation map

- `CLAUDE.md` — only imports this file, so Claude Code reads it.
- `README.md` — what the proxy does, setup and usage.
- `AGENTS.md` (this file) — the live contract for how the repo is wired: layout, invariants,
  CI/CD conventions. Keep it in sync with the code, not with what the code used to do.

Add real docs here as the project grows past what these files can hold on their own (e.g. an
API contract, an architecture decision log, an operational runbook) — this section exists so
that pattern has an obvious place to start rather than being invented under time pressure later.
