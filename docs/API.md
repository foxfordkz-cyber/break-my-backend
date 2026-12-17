# Break My Backend — API contract

A small FastAPI service whose only job is to be attacked. Every endpoint is a
real defence you can trip from a browser or from `curl`, and every answer is a
real HTTP status with real headers.

- Base URL: set after deploy, for example `https://break-my-backend.onrender.com`
- Interactive schema: `GET /docs` (Swagger UI), `GET /openapi.json`
- All bodies are JSON. All errors are `application/problem+json` (RFC 9457).
- State lives in process memory. The service runs as **one** worker on purpose:
  rate-limit buckets, circuit breakers and idempotency records would split
  across workers otherwise.

## Who you are to the service

Demo state (buckets, breakers, idempotency keys, ledger) is kept per *visitor*:

```
visitor = hash(client IP + X-Chaos-Session)
```

- `X-Chaos-Session` is an optional header, 8–64 chars of `[A-Za-z0-9-]`.
  The portfolio sends a random UUID per tab so two visitors behind the same NAT
  don't break each other's demo. `EventSource` can't send headers, so the
  stream takes `?session=` instead.
- Client IP is read from `X-Forwarded-For`, counting `TRUSTED_PROXY_HOPS`
  entries from the right (default 1 = the platform's own proxy). A client can
  prepend fake entries, but can't change the one the proxy appends.
- Changing the session id gives you a fresh demo bucket, so it can't be used to
  hammer the dyno: an independent **per-IP guard** (60 requests burst,
  2 req/s refill, all `/chaos/*` routes) answers `429` with
  `X-RateLimit-Scope: ip-guard`.

## Headers on every response

| Header | Meaning |
| --- | --- |
| `X-Request-ID` | Echoes your `X-Request-ID` if it is a sane token, otherwise a new one |
| `Server-Timing` | `app;dur=<ms>` total time in the app, plus `db;dur=` / `upstream;dur=` where relevant |
| `X-Response-Time-Ms` | Same total as a plain number, easy to read in `curl -i` |

CORS: only `https://foxfordkz-cyber.github.io` (plus anything in
`ALLOWED_ORIGINS`). CORS is a browser rule, not a security boundary, so `curl`
works from anywhere on purpose. Exposed headers: all the ones in this document.

## Error shape

```json
{
  "type": "urn:break-my-backend:problem:rate-limited",
  "title": "Too Many Requests",
  "status": 429,
  "detail": "Bucket empty: 5 tokens, refills 0.5 token/s. Try again in 2 s.",
  "instance": "/chaos/rate-limit",
  "request_id": "b6f1…"
}
```

Validation errors add `"errors": [{"loc": [...], "msg": "...", "type": "..."}]`.

| Status | When |
| --- | --- |
| 400 | Broken JSON; missing or malformed `Idempotency-Key` |
| 404 / 405 | Unknown route / wrong method |
| 409 | `Idempotency-Key` reused with a different body |
| 413 | Body over 8 KB |
| 415 | Body that is not `application/json` |
| 422 | Body or query fails Pydantic validation |
| 429 | Demo bucket empty, or the per-IP guard tripped, or too many open streams |
| 502 | Flaky upstream failed while the circuit was closed |
| 503 | Circuit open (fail fast), or half-open with the probe already in flight |
| 504 | Upstream slower than the 1 s timeout |

---

## 1. `POST /chaos/rate-limit` — token bucket

No body. Each call spends one token from your bucket.

- Capacity **5**, refill **0.5 token/s** (one every 2 s).
- Refill is computed lazily from a monotonic clock on every request; there is
  no background timer.

`200 OK`
```json
{ "allowed": true, "remaining": 4, "capacity": 5, "refill_per_s": 0.5, "reset_after_s": 2.0 }
```

`429 Too Many Requests` — problem body, plus:

| Header | Example |
| --- | --- |
| `X-RateLimit-Limit` | `5` |
| `X-RateLimit-Remaining` | `0` |
| `X-RateLimit-Reset` | seconds until the bucket is full again, e.g. `10` |
| `Retry-After` | whole seconds until one token is back, e.g. `2` |

The `X-RateLimit-*` headers are sent on `200` as well.

## 2. `POST /chaos/upstream` — circuit breaker

Calls a deliberately flaky simulated upstream through a breaker.

Optional body (chaos knobs):
```json
{ "failure_rate": 0.5, "latency_ms": 80 }
```
`failure_rate` 0…1 (default 0.5), `latency_ms` 0…3000 (default 80).
The upstream times out after **1000 ms**, so `latency_ms > 1000` is a timeout.

Breaker settings: opens after **3 consecutive failures**, stays open
**10 s**, then lets **one** probe through (half-open).

`200 OK`
```json
{
  "upstream": { "ok": true, "latency_ms": 81.4 },
  "circuit": { "state": "closed", "consecutive_failures": 0, "retry_after_s": 0,
               "transitions": [{ "from": "half_open", "to": "closed", "ago_s": 0.1 }] }
}
```

| Status | Header `X-Circuit-State` | Meaning |
| --- | --- | --- |
| 200 | `closed` / `half_open`→`closed` | Upstream answered |
| 502 | `closed` or `open` | Upstream failed; this failure may have tripped the breaker |
| 504 | `closed` or `open` | Upstream timed out (counts as a failure) |
| 503 | `open` | Fail fast, upstream not called. `Retry-After` = seconds left in cooldown |
| 503 | `half_open` | A probe is already in flight; only one is allowed |

`GET /chaos/upstream/state` returns the `circuit` object without calling the
upstream.

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> CLOSED: success (failures = 0)
    CLOSED --> CLOSED: failure, failures < 3
    CLOSED --> OPEN: 3rd consecutive failure
    OPEN --> OPEN: request → 503 fail fast (upstream not called)
    OPEN --> HALF_OPEN: 10 s cooldown elapsed (checked lazily on next request)
    HALF_OPEN --> CLOSED: probe succeeds
    HALF_OPEN --> OPEN: probe fails (new 10 s cooldown)
    HALF_OPEN --> HALF_OPEN: concurrent request while probe in flight → 503
```

## 3. `POST /chaos/pay` — idempotency and race guard

Header `Idempotency-Key` is required: 8–128 chars of `[A-Za-z0-9_-]`
(a UUID fits). Keys are scoped to your visitor id and kept 1 hour.

Body:
```json
{ "amount_kzt": 5000, "customer": "Aigul", "note": "pay on Friday" }
```
`amount_kzt` strict integer 1…10 000 000, `customer` 1…64 chars, `note`
optional ≤ 140 chars, no other fields.

Processing takes ~300 ms on purpose, so double clicks really overlap.

| Case | Status | `Idempotency-Replayed` |
| --- | --- | --- |
| New key | `201 Created`, one charge in the ledger | `false` |
| Same key, same body (retry, or a second click that waited on the lock) | the original status and body | `true` |
| Same key, different body | `409 Conflict`, nothing charged | — |
| Header missing or malformed | `400` | — |

```json
{
  "payment": { "id": "pay_8f2c…", "status": "captured", "amount_kzt": 5000, "customer": "Aigul" },
  "ledger": { "charges": 1, "total_kzt": 5000 },
  "guard": "on"
}
```

How the guard works: one `asyncio.Lock` per key. The first request takes the
lock, charges, stores the response with a SHA-256 fingerprint of the
canonical body, then releases. Requests that arrive during processing wait on
the lock, then find the stored record: same fingerprint → replay, different →
409. The lock is dropped when its last waiter leaves.

```mermaid
sequenceDiagram
    participant A as Click 1
    participant B as Click 2 (same key)
    participant S as Server
    A->>S: POST /chaos/pay  Idempotency-Key: k1
    S->>S: lock(k1) acquired, no record → charge (300 ms)
    B->>S: POST /chaos/pay  Idempotency-Key: k1
    S-->>B: (waits on lock k1)
    S->>S: store record(k1, fingerprint, 201 body), unlock
    S-->>A: 201 Created  Idempotency-Replayed: false
    S->>S: lock(k1) acquired, record found, fingerprint matches
    S-->>B: 201 Created  Idempotency-Replayed: true   (no second charge)
```

**Contrast mode** `POST /chaos/pay?guard=off` runs the classic broken
check-then-act: look the key up, `await` the charge, then store. There is no
lock and no fingerprint check, so five concurrent clicks pass the lookup
together and charge five times, and a changed amount on a used key is silently
answered with the old payment. This is a real race in real code, not a
scripted log.

`GET /chaos/pay/ledger` returns your ledger.

## 4. `POST /chaos/query` — validation and injection hardening

Searches a small read-only SQLite product catalogue.

```json
{ "q": "чай", "category": "groceries", "max_price_kzt": 5000, "sort": "price_asc", "limit": 10 }
```

| Field | Rule |
| --- | --- |
| `q` | string, 1…64 chars, no control characters |
| `category` | `electronics` · `groceries` · `clothing` · `books` · `home` · or omitted |
| `max_price_kzt` | strict integer 0…10 000 000, optional |
| `sort` | `name` · `price_asc` · `price_desc` (allowlist) |
| `limit` | strict integer 1…50, default 10 |

The model is `strict=True, extra="forbid"`: `"limit": "10"` is a 422, an extra
field is a 422.

`200 OK` returns the rows and the exact statement that ran:
```json
{
  "rows": [{ "id": 7, "name": "Чай казахстанский", "category": "groceries", "price_kzt": 1490 }],
  "count": 1,
  "statement": {
    "sql": "SELECT id, name, category, price_kzt FROM products WHERE name_fold LIKE ? ESCAPE '\\' AND category = ? AND price_kzt <= ? ORDER BY price_kzt ASC, id LIMIT ?",
    "params": ["%чай%", "groceries", 5000, 10]
  },
  "input_looked_like_sqli": false
}
```

What each attack gets:

| Attack | Answer | Why |
| --- | --- | --- |
| `"q": "' OR 1=1 --"` | `200`, 0 rows, `input_looked_like_sqli: true` | Bound as a parameter, so it is matched as plain text |
| `"sort": "price; DROP TABLE products"` | `422` | Column names can't be bound, so `ORDER BY` comes from an allowlist |
| `"limit": "1; --"` / `"limit": 1000` | `422` | Strict integer, range checked |
| `{"q": "tea",` (broken JSON) | `400` | Rejected before validation |
| `Content-Type: text/plain` | `415` | Only JSON bodies are accepted |
| 9 KB body | `413` | Body limit is 8 KB |

`input_looked_like_sqli` is a display hint for the demo, not a security
control. The connection is also opened read-only (`mode=ro`,
`PRAGMA query_only = ON`), so even a bug elsewhere could not write.

## 5. `GET /chaos/metrics/stream` — live telemetry (SSE)

`text/event-stream`. One `metrics` event per second:

```
retry: 3000

id: 42
event: metrics
data: {"ts":"2026-12-17T10:00:00Z","uptime_s":812.4,"requests_total":1934,
       "rps_10s":3.2,"window_s":60,"window_requests":211,
       "status_counts":{"2xx":160,"4xx":39,"5xx":12},"rate_limited":21,
       "error_rate":0.057,"p50_ms":3.1,"p95_ms":312.0,"p99_ms":1004.8,
       "circuit":{"state":"open","consecutive_failures":3,"retry_after_s":7},
       "active_streams":2}
```

- `error_rate` = 5xx share over the last 60 s. 4xx answers (429, 409, 422) are
  the defences working, so they are counted separately, not as errors.
- Percentiles use nearest rank over the last 60 s of requests.
- `circuit` is your own breaker (`?session=` picks it).
- Query params: `session`, `max_events` (1…3600; the stream ends after that
  many events, handy for `curl`).
- The server closes a stream after 5 minutes; `EventSource` reconnects by
  itself. Limits: 3 open streams per IP, 100 in total, else `429`.

## Housekeeping

| Route | Purpose |
| --- | --- |
| `GET /` | Service info and endpoint list |
| `GET /healthz` | `{"status":"ok"}`; the portfolio pings it to wake a sleeping free dyno |
| `GET /chaos/whoami` | The IP and visitor id the service sees for you |
| `POST /chaos/reset` | Clears your bucket, breaker, idempotency keys and ledger |

## Rate-limiter maths

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Full: tokens = 5
    Full --> Draining: request (tokens -= 1)
    Draining --> Draining: request, tokens ≥ 1 → 200
    Draining --> Empty: tokens < 1
    Empty --> Empty: request → 429, Retry-After = ⌈(1 − tokens) / 0.5⌉
    Empty --> Draining: time passes (tokens += 0.5 × Δt)
    Draining --> Full: tokens reach 5 (capped)
```
