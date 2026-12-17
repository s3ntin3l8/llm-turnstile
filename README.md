# llm-turnstile

A small proxy that sits in front of [LM Studio](https://lmstudio.ai) and lets
several apps share one GPU that holds one large model at a time.

**Status: early development.** The proxy and its scheduler work and are tested
against a stand-in for LM Studio.

## Why

When a request asks for a model that is not loaded, LM Studio swaps models right
away, without waiting for requests that are still running. Those fail with
`400 {"error":"Model unloaded."}`. Two apps that use different models can keep
breaking each other's requests this way.

## How it works

Apps talk to the proxy instead of LM Studio. Every model request waits until its
model is loaded and has room, and only the proxy loads and unloads models.

- Requests for the loaded model run in parallel, up to the model's limit.
- A request for another model waits until the running ones are done. Only then is
  the model swapped, with explicit unload and load calls.
- One large model is loaded at a time, because LM Studio's explicit load does not
  evict anything. A swap to a chat model therefore unloads **every other
  configured chat model that is loaded, whatever type LM Studio reports for it,
  and every other loaded model of type `llm` that is not in `config.yaml`, such
  as one you loaded by hand.** Configured embedding models, and unconfigured
  models of other types, are left alone.
- A configured model that has had nothing running or waiting for
  `idleUnloadSecs` (an hour by default) is unloaded, so that it does not keep the
  GPU. Models that are not in `config.yaml` are never unloaded for being idle.
- A waiting model gets its turn after `fairnessWaitSecs`, or sooner for a
  [high priority](#priority-and-sharing) request. A freshly loaded model is
  served for at least `minTurnSecs` as long as it has work.
- Apps [share the slots](#priority-and-sharing) of a model.
- Embedding requests run alongside the loaded model.
- Each app has its own API key.

Out of scope for now: several GPU machines, hosted models, a database and an
admin UI. The [status page](#status-page) only shows.

## Quick Start

```sh
cp config.example.yaml config.yaml   # then set the upstream URL, models and apps
export APP_ONE_API_KEY="$(openssl rand -hex 32)"
export APP_TWO_API_KEY="$(openssl rand -hex 32)"
go run ./cmd/server -config ./config.yaml
```

The server listens on the address from `config.yaml` (default `:8080`). With
Docker, mount the file at `/config/config.yaml` and pass the variables it names.
The proxy speaks plain HTTP: put a TLS-terminating proxy in front of it if the
keys cross a network you do not trust.

## Switching an app over

Change two settings in the app, nothing else:

| Setting | From | To |
|---|---|---|
| Base URL | `http://lmstudio.example:1234/v1` | `http://turnstile.example:8080/v1` |
| API key | anything | the app's key from `config.yaml` |

Any OpenAI client works with these two. The
[priority header](#priority-and-sharing) is optional.

The model names stay the same. Every app has to go through the proxy: one that
still talks to LM Studio directly can unload a model under a running request.
The proxy cannot see requests sent directly to LM Studio: it does not count them
as use, so a model they keep busy may still be unloaded for being idle or to make
room for another, and a model they load is unloaded at the next swap.

A request may now wait in the queue before anything comes back, at times for
minutes. Give the app a client timeout that allows for that.

| Endpoint | |
|---|---|
| `POST /v1/chat/completions` | for models of type `chat`, streaming included |
| `POST /v1/embeddings` | for models of type `embedding` |
| `GET /v1/models` | the configured models that LM Studio offers; does not queue |
| `GET /health` | no key; says only that the proxy runs, not that LM Studio does |
| `GET /status`, `GET /status.json` | the [status page](#status-page), if it is on; its own password |

Everything else is `404`, LM Studio's `/api/...` management endpoints included.
The proxy sends no CORS headers, so it cannot be called from a web page on
another origin.

## Priority and sharing

A request is `low`, `normal` or `high`. An app says so per request with a header:

```
X-Turnstile-Priority: high
```

Without it, the app's `priority` is used. A value above the app's `maxPriority`
is lowered to it, without an error. The header is not sent on to LM Studio.

When a slot of the loaded model is free, it goes to:

1. the highest priority,
2. then the app with the fewest requests running on that model,
3. then the app whose last request on that model ended longest ago (an app that
   had none comes first),
4. then the request that came first.

So an app that is alone can use every slot. Two busy apps share four slots two
and two. On a model with `parallel: 1`, they take turns.

No app waits forever. A request that has waited `fairnessWaitSecs` goes first if
its app had nothing running on that model for that long. A long backlog does not
count as a reason to go first. An app's own `low` request can still wait for as
long as the app keeps the model busy with higher ones.

Swapping the model:

- A request for another model waits until the loaded one has nothing to do, or
  at most `fairnessWaitSecs` before new requests for the loaded one are held
  back. Running requests are never cut off.
- A `high` chat request does not wait that long. It holds back the loaded model
  as soon as its `minTurnSecs` are over, unless a `high` request is waiting for
  the loaded model too.

`maxParallel` limits how many chat requests an app runs at once. Embeddings do
not count.

## Status page

`/status` shows why requests wait: which models are loaded, whether a model is
being loaded or the proxy is draining for one, what runs and what waits, for how
long, by app and with its priority. It reloads every 5 seconds and runs no
JavaScript. `/status.json` has the same data.

It is off by default. To turn it on:

```yaml
status:
  enabled: true
  password: "${STATUS_PASSWORD}"
```

The browser asks for a user name and the password; any user name will do. App
keys do not open the page, and the password must differ from them and from the
upstream key. It is sent with every request, so the advice about TLS in
[Quick Start](#quick-start) applies. Wrong passwords are not rate-limited: use a
long random one.

The page shows metadata only: app and model names, priorities, times and counts.
It has no prompts, responses, keys, LM Studio address or error messages, and
looking at it makes no call to LM Studio. So "loaded" is what LM Studio last
reported, and may be out of date after an idle spell.

Fields of `/status.json`:

| Field | |
|---|---|
| `generatedAt` | time of the answer, RFC 3339, UTC |
| `state` | `ready`, `draining`, `loading`, `probing` (asking which models are loaded), `unloading` (models that were idle) or `closed` |
| `target` | the model being drained for or loaded, else empty |
| `operationSeconds` | how long the load (unloading included), probe or idle unload has run; `null` otherwise, also while draining |
| `models[]` | `name`, `type`, `loaded`, `running`, `parallel`, `waiting` |
| `running[]` | `app`, `model`, `priority`, `seconds` running; longest first |
| `waiting[]` | `app`, `model`, `priority`, `seconds` waiting; longest first, at most 50 |
| `waitingTotal` | all waiting requests |
| `waitingTruncated` | `true` if `waiting` does not list them all |
| `waitingCounts[]` | `app`, `model`, `count` over all waiting requests, largest first |
| `bufferedBytes`, `bufferedLimitBytes` | request bodies held, and `limits.maxBufferedMiB` in bytes |

Successful requests for the status paths are logged at `debug`.

## Configuration

See [`config.example.yaml`](config.example.yaml). `${VAR}` is replaced by the
environment variable; there is no default syntax. Unknown keys, a key whose
variable is not set and other mistakes stop the server at startup.

| Setting | Default | |
|---|---|---|
| `listenAddr` | `:8080` | |
| `logLevel` | `info` | `debug`, `info`, `warn`, `error` |
| `http.readTimeoutSecs`, `http.writeTimeoutSecs` | 15 | do not limit queued or running model requests |
| `upstream.url` | required | LM Studio, without `/v1` |
| `upstream.apiKey` | none | |
| `models` | required | `name` (LM Studio's model key), `type` (`chat` or `embedding`), `parallel` |
| `apps` | required | `name`, `apiKey` (up to 512 bytes, no spaces) and the three below |
| `apps[].priority` | `normal` | `low`, `normal` or `high`, for requests without the header |
| `apps[].maxPriority` | `priority` | the highest the header may ask for; not below `priority` |
| `apps[].maxParallel` | 0 (no limit) | chat requests running at once |
| `scheduler.fairnessWaitSecs` | 120 | |
| `scheduler.minTurnSecs` | 30 | |
| `scheduler.loadTimeoutSecs` | 300 | |
| `scheduler.unloadTimeoutSecs` | 60 | |
| `scheduler.probeTimeoutSecs` | 30 | for asking which models are loaded; the list is asked again for up to 10 s while LM Studio answers 5xx during a load |
| `scheduler.idleUnloadSecs` | 3600 | a configured model with nothing running or waiting for this long is unloaded; 0 never unloads. After a restart it counts from the start, and a configured model left over from before is unloaded too |
| `limits.maxRequestSecs` | 900 | time on the GPU; queueing does not count |
| `limits.maxBodyMiB` | 64 | |
| `limits.maxBufferedMiB` | 512 | all request bodies being read, queued or running; at least `maxBodyMiB` |
| `status.enabled` | `false` | the [status page](#status-page) |
| `status.password` | required if enabled | up to 512 bytes; not an app's or the upstream key |

A request reserves the length it declares, or `maxBodyMiB` while its length is
not known, and is refused at once if that does not fit. The limit counts body
bytes; the process needs more than that, above all while a body is checked. It is
shared by all apps.

A request body has two minutes to arrive. On shutdown, queued requests fail at
once and running ones get 10 seconds.

## Errors

Errors have OpenAI's format, `{"error":{"message","type","code"}}`. Every `503`
carries `Retry-After`.

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_request` | the body is not a JSON object with one `model` string, or `X-Turnstile-Priority` is unknown |
| 400 | `invalid_model_type` | a chat model on the embeddings endpoint, or the reverse |
| 401 | `invalid_api_key` | missing or wrong key |
| 404 | `model_not_found` | the model is not configured |
| 404 | `not_found` | unknown endpoint |
| 408 | `request_timeout` | the body took too long to arrive |
| 413 | `request_too_large` | the body is over `maxBodyMiB` |
| 502 | `upstream_error` | the connection to LM Studio failed |
| 503 | `backend_unavailable` | LM Studio cannot be reached, for example because the machine is off |
| 503 | `model_load_failed` | the model could not be loaded |
| 503 | `model_lost` | the model was unloaded by someone else; try again |
| 503 | `overloaded` | no room for the request body under `maxBufferedMiB` |
| 503 | `shutting_down` | the proxy is stopping |
| 504 | `max_request_time` | the request ran longer than `maxRequestSecs` |

Other answers from LM Studio, its own `4xx` and `5xx` included, are passed on
unchanged. A response that fails after it has started breaks off the connection,
so that it cannot be taken for a complete one.

The log has one line per request with app, model, path, status, queue time, run
time and response bytes, and one per model load and unload. Prompts, responses,
keys and query strings are not logged. A request the app gave up on has status 0
and `aborted`.

## Development

```sh
make install-hooks   # set up pre-commit + pre-push hooks
make build           # compile all packages
make test            # run tests with race detection
```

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
