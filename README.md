# Break My Backend

A small FastAPI service built to be attacked. Each `/chaos/*` endpoint is one real
defence you can hit from a terminal and watch fail safely: real status codes, real
headers, state that lives in the process.

| Endpoint | What it proves |
| --- | --- |
| `POST /chaos/rate-limit` | Per-IP token bucket (5 tokens, +1 token/s). Over the limit you get a real `429` with `Retry-After` and `X-RateLimit-Remaining`. |
| `POST /chaos/upstream` | Circuit breaker `CLOSED → OPEN → HALF_OPEN → CLOSED`. 3 failures open it, then calls fail fast with `503` for 10 s without touching the upstream; after that one probe decides. Every transition is returned with its timestamp. |
| `POST /chaos/pay` | `Idempotency-Key` with a per-key `asyncio.Lock`. Twenty identical concurrent requests charge once: one `201`, the rest `200` replays. Same key with a different payload is `409`. |
| `POST /chaos/query` | Pydantic v2 validation plus a parameterized query on in-memory SQLite. Wrong shape is `422`, contradictory input (`min_price > max_price`) is `400`, and injection strings come back as plain data with zero rows. The response shows the constant SQL and the bound parameters. |
| `GET /chaos/metrics/stream` | Server-Sent Events of the service's own state. At most 20 streams at once (the 21st gets `503` + `Retry-After`) and each stream closes after 60 s, so idle tabs can't pin a small instance forever. |
| `GET /health` | Liveness check for the platform. |

CORS allows only `https://foxfordkz-cyber.github.io` and `http://localhost` on any port.

## Try it

```bash
API=http://127.0.0.1:8000   # or your deployed URL

# Rate limit: five 200s, then 429
for i in $(seq 1 6); do curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/rate-limit; done; echo
curl -si -X POST $API/chaos/rate-limit | grep -iE '^HTTP|retry-after|x-ratelimit'

# Circuit breaker: 502 502 502, then 503 without calling the upstream
for i in 1 2 3 4; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/upstream \
    -H 'Content-Type: application/json' -d '{"fail":true}'
done; echo

# Idempotency: three parallel clicks, one charge
for i in 1 2 3; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/pay \
    -H 'Idempotency-Key: demo-key-1' -H 'Content-Type: application/json' \
    -d '{"amount":5000,"currency":"KZT"}' &
done; wait; echo
# Same key, different amount: 409
curl -s -X POST $API/chaos/pay -H 'Idempotency-Key: demo-key-1' \
  -H 'Content-Type: application/json' -d '{"amount":1,"currency":"KZT"}'

# Injection is just text
curl -s -X POST $API/chaos/query -H 'Content-Type: application/json' -d "{\"name\":\"' OR 1=1 --\"}"

# Live state
curl -N $API/chaos/metrics/stream
```

## Run locally

Needs [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run uvicorn chaos_api.main:app --reload
uv run ruff check . && uv run mypy src tests && uv run pytest
```

Tests use `httpx.AsyncClient` over `ASGITransport` and a fake clock, so time-based
behaviour (refill, cooldown, TTL) is checked without sleeping.

## Deploy

`render.yaml` deploys the Dockerfile to Render's free plan. Free instances sleep when
idle, and the first request after that waits for a cold start, roughly 30–50 s. A client
should treat a slow first response as "waking up", not as an error.

Set `TRUST_PROXY=1` only behind a proxy that appends the client address to
`X-Forwarded-For` (`render.yaml` does). After deploying, check that the `client_ip` in a
`/chaos/rate-limit` response is your own address; if every visitor shows the same
address, they all share one bucket.

## Limits and trade-offs

- **One process, one worker.** All state is in memory. Two workers would each have their
  own buckets and locks, and the idempotency guarantee would break. Scaling out means
  moving this state to Redis or a database.
- **Bounded memory.** Rate-limit buckets: at most 10,000 IPs (least recently used is
  dropped). Idempotency records: at most 10,000, each kept for 1 hour. Breaker history:
  last 20 transitions. Streams: 20.
- **Evicting a bucket resets it.** An IP whose bucket was dropped starts again with a
  full bucket. With 10,000 slots that needs a lot of distinct IPs, but it is not a hard
  guarantee.
- **The breaker is global.** It protects one shared upstream, so one visitor can open it
  for everyone. That is how a real breaker behaves, and it is the point of the demo.
