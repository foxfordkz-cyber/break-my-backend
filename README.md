# Break My Backend

A small FastAPI service whose only job is to be attacked. It powers the
"Break My Backend" lab on [foxfordkz-cyber.github.io](https://foxfordkz-cyber.github.io/#lab):
every button there sends a real request here, and every answer is a real HTTP
status with real headers. You can attack it from your own terminal too.

| Endpoint | Defence | What you can watch |
| --- | --- | --- |
| `POST /chaos/rate-limit` | Token bucket, 5 tokens, 0.5 token/s | `429` with `Retry-After` and `X-RateLimit-*` |
| `POST /chaos/upstream` | Circuit breaker `CLOSED → OPEN → HALF_OPEN` | `502/504` trip it, `503` fail-fast, one recovery probe |
| `POST /chaos/pay` | `Idempotency-Key` + per-key `asyncio.Lock` | 5 concurrent clicks, 1 charge; changed body on a used key is `409` |
| `POST /chaos/query` | Strict Pydantic v2 + bound SQLite parameters | SQLi in a value returns 0 rows, in `sort` it is `422`, broken JSON `400` |
| `GET /chaos/metrics/stream` | Server-Sent Events | live request count, error rate, P95 latency, your circuit state |

Full contract with state diagrams: [docs/API.md](docs/API.md). Swagger UI is at `/docs`.

## Attack it

```bash
API=https://break-my-backend.onrender.com   # your deployed URL

# 1. Drain the bucket: five 200s, then 429 with Retry-After
for i in $(seq 1 7); do curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/rate-limit; done; echo
curl -si -X POST $API/chaos/rate-limit | grep -iE '^HTTP|retry-after|x-ratelimit'

# 2. Trip the breaker, then watch it fail fast
for i in 1 2 3 4; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/upstream \
    -H 'Content-Type: application/json' -d '{"failure_rate":1.0}'
done; echo
curl -s $API/chaos/upstream/state

# 3. Five concurrent "double clicks" with one key: one charge
KEY=$(uuidgen)
for i in 1 2 3 4 5; do
  curl -s -o /dev/null -w "%{http_code} " -X POST $API/chaos/pay \
    -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' \
    -d '{"amount_kzt":5000,"customer":"Aigul"}' &
done; wait; echo
curl -s $API/chaos/pay/ledger          # {"charges":1,...}
# Same thing without the guard, to see the race: add ?guard=off and a new key

# 4. Injection
curl -s -X POST $API/chaos/query -H 'Content-Type: application/json' -d "{\"q\":\"' OR 1=1 --\"}"
curl -s -X POST $API/chaos/query -H 'Content-Type: application/json' -d '{"q":"a","sort":"price; DROP TABLE products"}'

# 5. Live telemetry
curl -N "$API/chaos/metrics/stream?max_events=5"
```

## Run locally

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
TRUSTED_PROXY_HOPS=0 ALLOWED_ORIGINS=http://localhost:5500 PYTHONPATH=src uvicorn chaos_api.main:app --reload
```

## Deploy

**Render (free):** New → Blueprint → this repository. `render.yaml` builds the
Dockerfile, checks `/healthz` and runs one instance. The free plan sleeps after
about 15 minutes idle; the first request then takes roughly 30–60 s, which the
portfolio shows as a "waking up" state.

**Fly.io:** `fly launch --no-deploy --copy-config`, then `fly deploy`.
`fly.toml` keeps `max_machines_running = 1` and lets the machine stop when idle.

After the first deploy, open `/chaos/whoami` from your browser and check that
`ip` is your own address. If it shows a proxy address instead, every visitor
would share one guard bucket: set `CLIENT_IP_HEADER` to the header your
platform uses for the client IP, or change `TRUSTED_PROXY_HOPS`.

## Design notes

- **One process on purpose.** All state is in memory, so the service must run
  as a single worker. Scaling out would need Redis for buckets, breakers and
  idempotency records; that is the honest next step, not a hidden one.
- **Per-visitor state.** State is keyed by `hash(client IP + X-Chaos-Session)`
  so two people on the same Wi-Fi don't break each other's demo. A separate
  per-IP guard (60 burst, 2 req/s) means rotating session ids can't be used to
  hammer the server.
- **Errors are RFC 9457 problem details** (`application/problem+json`).
- **409 vs 422 for a reused key.** The IETF Idempotency-Key draft suggests 422
  for a changed payload and 409 for a request still in flight. Here concurrent
  requests wait on the lock instead of failing, and a changed payload is 409.
- **Bounded memory.** Every per-visitor map is an LRU capped at 10 000 entries,
  bodies are capped at 8 KB, streams at 3 per IP and 100 in total.

| Env var | Default | Meaning |
| --- | --- | --- |
| `TRUSTED_PROXY_HOPS` | `1` | Which `X-Forwarded-For` entry (from the right) is the client |
| `CLIENT_IP_HEADER` | empty | Use this header for the client IP instead, e.g. `fly-client-ip` |
| `ALLOWED_ORIGINS` | empty | Extra CORS origins; the portfolio origin is always allowed |
| `GUARD_CAPACITY` / `GUARD_REFILL_PER_S` | `60` / `2` | Per-IP guard bucket |
| `PAYMENT_PROCESSING_S` | `0.3` | Simulated charge time (wide enough for real overlaps) |
| `STREAM_INTERVAL_S` | `1` | Seconds between SSE events |
