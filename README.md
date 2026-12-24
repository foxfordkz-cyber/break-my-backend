# Break My Backend

A small FastAPI service built to be attacked. Each `/chaos/*` endpoint is one real
defence you can hit from a terminal and watch fail safely: real status codes, real
headers, and state that lives in the process unless you choose Redis.

| Endpoint | What it proves |
| --- | --- |
| `POST /chaos/rate-limit` | Per-IP token bucket (5 tokens, +1 token/s). Over the limit you get a real `429` with `Retry-After` and `X-RateLimit-Remaining`. |
| `POST /chaos/upstream` | Circuit breaker `CLOSED → OPEN → HALF_OPEN → CLOSED`. 3 failures open it, then calls fail fast with `503` for 10 s without touching the upstream; after that one probe decides. Every transition is returned with its timestamp. |
| `POST /chaos/pay` | One charge per `Idempotency-Key`: copies of a request wait for the one that charges. Twenty identical concurrent requests charge once: one `201`, the rest `200` replays. Same key with a different payload is `409`. One client IP (for IPv6 one `/64` network) can hold at most 50 live keys (`429` after that), so it can't flood the store and evict other people's records. |
| `POST /chaos/query` | Pydantic v2 validation plus a parameterized query on in-memory SQLite. Wrong shape is `422`, contradictory input (`min_price > max_price`) is `400`, and injection strings come back as plain data with zero rows. The response shows the constant SQL and the bound parameters. |
| `GET /chaos/metrics/stream` | Server-Sent Events of the service's own state. At most 20 streams at once (the 21st gets `503` + `Retry-After`) and each stream closes after 60 s, so idle tabs can't pin a small instance forever. |
| `GET /health` | Liveness check for the platform. |
| `GET /metrics` | Prometheus metrics, see "Observability". |
| `GET /debug/client-ip` | Off unless `DEBUG_CLIENT_IP=1`. Shows how the client IP is picked, see "Client IP on Render". |

CORS allows only `https://foxfordkz-cyber.github.io` and `http://localhost` on any port.

Read next: [design decisions](docs/DESIGN_DECISIONS.md), one section per endpoint with the
rejected alternative and what breaks at 10× load; the
[fault-injection matrix](docs/FAULTS.md); [proposed SLOs](docs/SLO.md); the
[load test](docs/LOADTEST.md); and a [postmortem](docs/POSTMORTEM-2026-12-23.md) of a double
charge on the live demo.

## Try it

The service runs at https://break-my-backend.onrender.com. It sleeps when idle, so the first answer
can take 30–50 s. To use your own copy, start it first, see [Run locally](#run-locally).
The commands need bash; on Windows use Git Bash.

```bash
API=https://break-my-backend.onrender.com   # your own copy: http://127.0.0.1:8000

# Rate limit: eight at once, five 200s and three 429s in any order
(for i in $(seq 1 8); do curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/rate-limit & done; wait); echo
curl -si -X POST $API/chaos/rate-limit | grep -iE '^HTTP|retry-after|x-ratelimit'

# Circuit breaker: 502 502 502, then 503 without calling the upstream.
# All visitors share it, so 503 comes earlier if it was opened a moment ago.
for i in 1 2 3 4; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/upstream \
    -H 'Content-Type: application/json' -d '{"fail":true}'
done; echo

# Idempotency: three parallel clicks, one charge: one 201 and two 200s
(for i in 1 2 3; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/pay \
    -H 'Idempotency-Key: demo-key-1' -H 'Content-Type: application/json' \
    -d '{"amount":5000,"currency":"KZT"}' &
done; wait); echo
# Same key, different amount: 409
curl -s -X POST $API/chaos/pay -H 'Idempotency-Key: demo-key-1' \
  -H 'Content-Type: application/json' -d '{"amount":1,"currency":"KZT"}'

# Injection is just text
curl -s -X POST $API/chaos/query -H 'Content-Type: application/json' -d "{\"name\":\"' OR 1=1 --\"}"

# Live state, one event a second for 60 s, Ctrl+C stops it
curl -N $API/chaos/metrics/stream
```

## Run locally

Needs [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/foxfordkz-cyber/break-my-backend && cd break-my-backend
uv sync
uv run uvicorn chaos_api.main:app --reload --no-proxy-headers   # keeps running on http://127.0.0.1:8000
```

The checks, in a second terminal:

```bash
uv run ruff check . && uv run mypy src tests scripts && uv run pytest
```

`loadtest/` is linted by ruff but not type-checked: gevent ships no type hints.

## Configuration

Everything is an environment variable, and every one is optional. With none set, the app
needs no Redis and no trace collector, and loads neither client library.

| Variable | Default | Effect |
| --- | --- | --- |
| `STATE_BACKEND` | `memory` | `memory` or `redis`, see "State backends". Anything else stops startup. |
| `REDIS_URL` | `redis://localhost:6379/0` | Used only with `STATE_BACKEND=redis`. |
| `REDIS_PREFIX` | `bmb:` | Instances that share a prefix share state. |
| `OTEL_TRACES_EXPORTER` | `none` | `none`, `console` or `otlp`, see "Tracing". Anything else stops startup. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318` | Used only with `OTEL_TRACES_EXPORTER=otlp`. |
| `CLIENT_IP_HEADER` | off, `CF-Connecting-IP` on Render | Header that holds the visitor's address, see "Client IP on Render". |
| `TRUST_PROXY` | off | `1` reads the client IP from the end of `X-Forwarded-For` when `CLIENT_IP_HEADER` is off. |
| `DEBUG_CLIENT_IP` | off | `1` adds `GET /debug/client-ip`, see "Client IP on Render". |

uvicorn has a proxy setting of its own: it believes `X-Forwarded-For` from anybody who connects
from `127.0.0.1`, before the app sees the request. With `TRUST_PROXY` off a forged header then still
gives a new rate-limit bucket and a new set of payment keys. The Dockerfile starts uvicorn with
`--no-proxy-headers`, and so does "Run locally". Keep that flag in a command of your own.
The app itself reads `X-Forwarded-Proto`, for the address of a redirect, and only when `TRUST_PROXY`
or `CLIENT_IP_HEADER` says that there is a proxy.

## State backends

`STATE_BACKEND` picks where the token buckets, idempotency keys and breaker live.

| | `memory` (default) | `redis` |
| --- | --- | --- |
| Token bucket | dict + LRU | one Lua script per hit: refill, take, LRU cap, atomically |
| Idempotency | dict + one charge task per key, others wait for it | Lua: `SET NX` claims the key, a per-client sorted set enforces the 50-key cap, others poll until the result is stored |
| Breaker | object + `asyncio.Lock` | a hash and a transition list, changed only inside Lua scripts |
| Workers | exactly 1 | any number, on any number of hosts |

**Why the memory backend needs one worker.** `uvicorn --workers 2` starts two processes,
and each gets its own dicts and its own locks. Two copies of the same payment that land
on different workers both find no record and both charge. `tests/test_workers.py` shows
it: it starts two real workers, sends 40 keys × 8 identical requests, and with `memory`
at least one key gets two `201`s; with `redis` every key gets exactly one `201` and seven
replays. The rate limit has the same problem (each worker hands out its own 5 tokens), and
so does the breaker (each worker counts its own failures).

What stays per process even with Redis: the payment counter in the SSE stream, the SSE
slot limit (20 per process), and the Prometheus metrics. With Redis the clock is wall-clock
time (`time.time()`), because a monotonic clock means nothing in another process, so all
instances must keep their clocks in sync with NTP. Stream time limits are not shared, so they
stay on the monotonic clock. A pending payment claim is a 30 s lease: if a worker dies
mid-charge, the key is free again after 30 s. With both backends a charge that has started runs
to its end when its request is cancelled, and shutdown waits for it. If the connection drops
while a finished charge is being saved, saving is tried up to four times within 10 s. Lua
scripts build key names from the prefix, which needs a single Redis node, not Redis Cluster.

## Security headers and input limits

One ASGI middleware (`src/chaos_api/security.py`) sits inside CORS, so a browser can still
read its rejections:

- **Body size.** A body over 8 KiB is `413`. It is checked against `Content-Length` first
  and then counted as it arrives, so a chunked upload with no length is capped too. The
  largest real body is under 200 bytes.
- **Body time.** The body has 10 s to arrive completely, then the answer is `408` and the
  connection is closed. uvicorn has no such limit: before this one, 200 clients that sent the
  headers and one byte still held 200 requests after 25 s. Slow headers are not covered, see
  "Limits and trade-offs".
- **Content type.** `POST /chaos/upstream`, `/chaos/pay` and `/chaos/query` take only
  `application/json` (a `charset` parameter is fine). Anything else, or no `Content-Type`
  at all, is `415`; before this it was a `422` from validation. `POST /chaos/rate-limit`
  takes no body and still accepts an empty `POST`.
- **Input that JSON cannot write back.** A `422` repeats the bad input. `NaN`, `Infinity`, half
  a surrogate pair or a thousand nested lists can be read but not written, so for these the
  `422` names the field and leaves the input out.
- **Headers on every response.** `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`,
  `Strict-Transport-Security: max-age=31536000`, and
  `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`, except on `/docs`
  and `/redoc`, which load Swagger UI and ReDoc from a CDN. `Cache-Control: no-store` is
  added unless the route set its own, so the SSE stream keeps `no-cache`.

## Observability

`GET /metrics` serves Prometheus text format from `prometheus-client`:

| Metric | Type | Labels |
| --- | --- | --- |
| `http_request_duration_seconds` | histogram; `_count` is the request count | `route`, `status` |
| `chaos_breaker_state` | enum: one series per state, the current one is `1` | `chaos_breaker_state` (`closed`, `open`, `half_open`) |
| `chaos_idempotency_replays_total` | counter | none |
| `chaos_idempotency_conflicts_total` | counter | none |
| `chaos_active_streams` | gauge | none |
| `chaos_rate_limit_rejections_total` | counter | none |

`route` is the route template (`/chaos/pay`), or `unmatched` for unknown paths, never the
raw path. No label carries a client IP or an `Idempotency-Key`, so a visitor can't create
new time series. For the stream route the latency is how long the stream stayed open.
`/metrics` is public: it holds counts only, nothing about a single visitor.

Every request writes one JSON line to stdout through the standard `logging` module:

```json
{"request_id": "3f6c192b72d543f8980fb752f19707e6", "method": "POST", "path": "/chaos/rate-limit", "route": "/chaos/rate-limit", "status": 429, "latency_ms": 0.11}
```

A valid incoming `X-Request-ID` (1–64 letters, digits, `.`, `_` or `-`) is kept; anything
else is replaced with a new id. Either way it comes back in the `X-Request-ID` response
header. The Dockerfile runs uvicorn with `--no-access-log`, so this is the only access line.

### Tracing

OpenTelemetry tracing is off unless `OTEL_TRACES_EXPORTER` says otherwise:

| Value | Where spans go |
| --- | --- |
| `none` (default) | Nowhere. The tracing middleware is not installed and the SDK is not loaded. |
| `console` | Printed as JSON to stdout. Use it in development. |
| `otlp` | OTLP over HTTP to `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://localhost:4318`), so any local collector or Jaeger works. No vendor account. |

```bash
OTEL_TRACES_EXPORTER=console uv run uvicorn chaos_api.main:app
```

Every request gets a server span named after its route template (`POST /chaos/pay`, never
a raw path), with the status code and an error status for `5xx`. Inside it:

- `upstream.call` wraps the simulated upstream behind the breaker. A failure is recorded as
  an exception on that span. When the breaker is open there is no `upstream.call` span at
  all, which is the fail-fast shown in a trace; the server span carries
  `chaos.breaker.state`.
- `payment.charge` wraps the actual charge. Twenty identical payments give twenty server
  spans and one `payment.charge`; each server span has `chaos.idempotency.replayed`.
- `POST /chaos/rate-limit` spans carry `chaos.rate_limit.allowed`.

An incoming `traceparent` header is honoured, so a caller's trace continues into this
service. Browsers can't send it, because CORS doesn't allow that header. `baggage` and
`tracestate` are ignored: OpenTelemetry logs malformed entries of both, so reading them would
let a visitor write into the log.

### SLOs

[docs/SLO.md](docs/SLO.md) proposes three SLOs with their PromQL: `/health` availability from
an outside probe, and `/chaos/pay` latency and errors from `/metrics`. The targets are
proposals: no Prometheus probes or scrapes the deployment yet, so none of them is measured.

## How it is tested

Most tests use `httpx.AsyncClient` over `ASGITransport` and a fake clock, so time-based
behaviour (refill, cooldown, TTL) is checked without sleeping. The stream lifecycle,
two-worker and `verify_deploy.py` tests start a real uvicorn on loopback.

With `REDIS_URL` set, every test that touches state runs twice, once per backend; without
it the Redis half is skipped. CI runs both against a Redis service container.

```bash
docker run -d -p 6379:6379 redis:7-alpine
REDIS_URL=redis://localhost:6379/0 uv run pytest
```

### Fault-injection matrix

[docs/FAULTS.md](docs/FAULTS.md) lists each injected fault (upstream timeouts and errors,
slow upstream, duplicate requests, clock skew), what the service does, and the test that
proves it. The simulated upstream is cancelled after `upstream_timeout_s` (2 s by default);
a timeout returns `504` and counts as a breaker failure, like a `502`.

### Random histories

[docs/PROMISES.md](docs/PROMISES.md) says what `/chaos/pay` promises (at most one charge, the
same answer for a repeat, no key blocked for ever, no answer of another client) and when one
charge can still become two. `tests/histories.py` tries to break these promises. It builds
histories from requests, repeats, cancels at any await, workers that die or stand still, lost
connections, clock jumps and ended leases, plays them in virtual time against the memory store
and a real Redis, and checks the promises after each one. A failure prints the seed and a
history from which no step can be dropped.

CI plays 5,000 histories per store, once with a provider that answers late and once with the
charge of this app. The
[longer run of 2026-12-24](https://github.com/foxfordkz-cyber/break-my-backend/actions/runs/51535565616)
found no broken promise:

| Store | Histories | Payments | Replays | Second charges, all in a case that PROMISES.md names | Time |
| --- | --- | --- | --- | --- | --- |
| memory | 100,000 | 186,577 | 211,743 | 30,865 | 21 s |
| redis | 100,000 | 186,187 | 172,372 | 30,226 | 436 s |

Nearly all of those second charges come after the hour of the key or after the store lost its
data; the histories cause both often on purpose. A search that finds nothing proves little by
itself, so `tests/test_histories.py` puts seven repaired faults back, one at a time, and the same
search has to find each of them:

| Fault | Found after | Steps |
| --- | --- | --- |
| The save was cancelled together with the request (pull request 17) | 227 histories | 5 |
| A dead worker kept a place in its client's 50 keys (pull request 17) | 129 | 4 |
| The charge was cancelled together with the request | 127 | 4 |
| The save was refused because the lease was over, although the key was free | 87 | 4 |
| A worker charged on a claim whose lease was over | 1,176 | 4 |
| An old index entry deleted a new claim | 1,955 | 5 |
| A lost key was not written into the log | 50 | 5 |

The middle four were unknown before; the histories found the first three of them, and the old
index entry was seen while reading the script and then found by the search.

```bash
uv run python tests/histories.py --backend memory --first 5000 --count 100000
REDIS_URL=redis://localhost:6379/0 uv run python tests/histories.py --backend redis --first 5000 --count 100000
uv run python tests/histories.py --first SEED --count 1   # one history again
```

The same long run can be started by hand in GitHub Actions: workflow `ci`, "Run workflow".

### SSE slots come back

The stream cap is only useful if a slot is returned when a stream ends, however it ends.
`tests/test_stream_lifecycle.py` checks that on a real uvicorn server on `127.0.0.1` with
one slot and a fake clock, once per state backend: a single stream holds the slot and
`chaos_active_streams` reads `1`; after a TCP reset or a normal close, before anything is
read or after the first event, the slot is free, the gauge is `0`, no request task is left
and a reconnect gets `200`; the 60 s TTL ends a stream with `event: bye` and frees its
slot. Disconnects while a write is stuck or the state store stalls, and a disconnect racing
the TTL, are driven over ASGI so the order of events is exact. No fixed sleeps, every wait
capped at 5 s.

```bash
uv run --locked pytest -v tests/test_stream_lifecycle.py
```

These tests found a leak at the ASGI level: if the client vanished while `send` was
still blocked on the headers, the slot stayed taken until the TTL, and if it vanished while
`send` was blocked on an event, until garbage collection. `SlotStreamingResponse` now frees
the slot when the response ends, whatever the reason. The leak depends on how the server
reports a lost client: uvicorn unblocks a stuck `send` itself, and the old code did not leak
there when a client stopped reading, filled the write buffer and reset the connection.

A client that stops reading and stays connected is another case. The write never completes, so
the stream never got to its own 60 s check, while its slot was given to the next client: the cap
counted 20 streams and more could run. Such a stream is now cut off after 66 s. The connection
and its unread bytes stay with uvicorn until the client leaves, see "Limits and trade-offs".

### Load test

`loadtest/locustfile.py` (Locust is a dev dependency only) has three scenarios: ten
identical payments at once per key, rate-limit bursts, and a flapping breaker. Measured
results, the exact commands and the machine are in [docs/LOADTEST.md](docs/LOADTEST.md).
In that run 12,344 keys were each sent ten times at once and the server charged exactly
12,344 times: 0 duplicate charges. That run used the in-memory backend and predates the
tracing and Redis changes.

## Deploy

`render.yaml` deploys the Dockerfile to Render's free plan. Free instances sleep when
idle, and the first request after that waits for a cold start, roughly 30–50 s. A client
should treat a slow first response as "waking up", not as an error.

### Client IP on Render

Rate limits and idempotency keys are kept per visitor, so the app has to know who is asking.
On Render the last `X-Forwarded-For` entry is not the visitor. On 2026-12-23 it was an
internal `10.x` address that changed between requests: visitors shared rate-limit buckets,
and copies of one payment that arrived through different hops were charged more than once.

When Render's own `RENDER` variable is set, the app reads `CF-Connecting-IP` instead.
Cloudflare, which is in front of every Render service, sets it, and answers `403` to a request
that already carries it. If the header is missing, `/chaos/pay` and `/chaos/rate-limit`
answer `500` instead of guessing: a wrong guess would charge one payment twice.

Behind another proxy, choose one of these:

- `CLIENT_IP_HEADER=X-Real-IP` if the proxy always overwrites that header.
- `TRUST_PROXY=1` if the proxy appends the client address to `X-Forwarded-For`.

After every deploy the "one address per visitor" row of `verify_deploy.py` checks the result.
If it fails, set `DEBUG_CLIENT_IP=1` for a moment and compare the fields of
`/debug/client-ip` with your own public address.

### Verify a deploy

`scripts/verify_deploy.py` checks a running instance from the outside and prints a
pass/fail table. It needs only Python 3.12, no `uv sync`:

```bash
python scripts/verify_deploy.py https://your-service.onrender.com
```

```text
check                         result  detail
GET /health                   PASS    200 {'status': 'ok'}
one address per visitor       PASS    1 internal address(es) in 4 requests
rate-limit headers            PASS    200, X-RateLimit-Remaining: 0
rate-limit 429 + Retry-After  PASS    429 after 1 requests, Retry-After: 1
idempotent replay             PASS    201 then 200, Idempotent-Replayed: true, same payment_id: True
409 on key reuse              PASS    same key, other amount: 409
SSE stream cap                PASS    503 on stream 21, Retry-After: 60
```

That output is from a local `uvicorn` run; `tests/test_verify_deploy.py` runs the script
against a real local server in CI. The exit code is `0` only if every row passes.

On Render:

- The free plan sleeps when idle. The first request waits for the cold start, so each
  request may take up to `--timeout` seconds (90 by default).
- The script drains your own rate-limit bucket (it refills in 5 s) and stores one test
  payment under a random `Idempotency-Key`, which counts toward your IP's 50 open keys
  for an hour.
- The SSE check opens streams until it gets a `503`, so for a moment every stream slot is
  taken and a portfolio visitor's live view could get a `503`. It closes them right after.
  Pass `--skip-sse` to leave the streams alone, and `--max-streams` if the cap was changed.
- The rate-limit and idempotency rows are only meaningful once the client IP mapping is
  checked (see "Client IP on Render").

#### Reachability only: `--health-only`

The full run is a **logic check**: it proves the rate limiter, idempotency store and
stream cap behave, and it has side effects to do so. `--health-only` is a
**reachability check** for a reviewer or whoever is on call: it answers "is the process up
and answering?" and nothing more.

```bash
python scripts/verify_deploy.py --health-only http://127.0.0.1:8000
```

```text
check        result  detail
GET /health  PASS    200 {'status': 'ok'}
```

- It sends exactly one `GET /health`: no `/chaos` calls, no payment, no SSE stream, no
  retry, and it does not touch your rate-limit bucket.
- A redirect fails the check (`HTTP 301 (redirects are not followed)`) instead of being
  followed, so a wrong base URL can't send the probe somewhere else.
- It passes only on `200`, `Content-Type: application/json` and a body of exactly
  `{"status": "ok"}`. On any other status, invalid JSON or an unexpected shape, the row
  names the problem but never prints the response body, the redirect target or the URL.
- The base URL must be `http://` or `https://`, without credentials, query or fragment.
  Exit code `0` means up, `1` means the check failed, `2` means bad arguments.
- The default timeout is 15 s (at most 120). A sleeping free-plan instance can take
  longer to wake, so pass `--timeout 90` if a `FAIL` might just be a cold start.
- A `PASS` says nothing about the limits or idempotency. Run the full script for that.

## Limits and trade-offs

- **One process, one worker with the default backend.** All state is in memory. Two
  workers would each have their own buckets and locks, and the idempotency guarantee
  would break (see "State backends"). `STATE_BACKEND=redis` removes that limit.
- **With Redis chosen, Redis is a hard dependency.** While it is unreachable,
  `/chaos/rate-limit`, `/chaos/upstream`, `/chaos/pay` and `/metrics` answer `500` and an
  open SSE stream breaks off; `/chaos/query` and `/health` still answer `200`. There is no
  fallback to memory; one would quietly allow double charges again.
- **With Redis, a charge must finish within 10 s,** a third of its 30 s lease. The lease is not
  renewed, so a slower charge can lose its claim, and a retry could charge again. The simulated
  charge is instant. A real provider call would need that limit, and after a timeout only the
  provider can say whether the money moved. All limits of this kind are in
  [docs/PROMISES.md](docs/PROMISES.md).
- **A Redis outage right after a charge can still charge twice.** If all four tries to save
  the result fail, or the worker dies before saving, the client gets no `201` although the
  charge went through. Once the lease ends, a retry with the same key charges again. Only an
  idempotency key at the payment provider itself closes that gap.
- **Bounded memory.** Rate-limit buckets: at most 10,000 IPs (least recently used is
  dropped). Idempotency records: at most 10,000, each kept for 1 hour, and at most 50 per
  client IP. Breaker history: last 20 transitions. Streams: 20 per process. Redis has the
  same caps, except that streams stay per process.
- **Idempotency under a flood.** The cap of 50 keys counts per IPv4 address or IPv6 `/64`
  network, so a client with one of them can't evict anyone else's record. Whoever holds 200 of
  them can: with 50 live keys each they fill the store, the oldest records go, and retries of
  those payments are charged again. A `/56`, which some providers give to one household, has 256
  networks. Many people behind one NAT share those 50 keys.
- **Client IP.** The limits are only as good as the address behind them; see "Client IP on
  Render". Everyone behind one NAT counts as one visitor.
- **Slow headers and unread answers.** uvicorn has no time limit for a client that never finishes
  its request headers, or that asks for many answers on one connection and reads none of them. Both
  keep a connection, the second also a waiting request and about 64 KiB of answers. The app can't
  close a connection, so the proxy in front has to.
- **Streams are not capped per IP.** One client can open all 20 SSE slots. Each slot
  frees itself after 60 s, but a client that keeps reconnecting can keep them busy. The
  fix would be a small per-IP stream limit; it isn't added because a blocked stream is
  only a display problem and doesn't hurt the other endpoints.
- **Evicting a bucket resets it.** An IP whose bucket was dropped starts again with a
  full bucket. With 10,000 slots that needs a lot of distinct IPs, but it is not a hard
  guarantee.
- **The breaker is global.** It protects one shared upstream, so one visitor can open it
  for everyone. That is how a real breaker behaves, and it is the point of the demo.
