# Load test

Three attacks from `loadtest/locustfile.py`, each run for 60 s against a fresh server, so
every run starts with empty buckets, a closed breaker and an empty idempotency store.
All numbers below were measured once, on the run described here. Nothing is estimated.

## Setup

- **Date:** 2026-12-17, runs between 10:33 and 10:36 UTC.
- **Machine:** cloud Linux VM (KVM), 4 vCPU Intel Xeon @ 2.30 GHz, 15 GiB RAM, Linux 6.18.
  Locust and the server ran on the same machine and talked over loopback, so there is no
  real network latency in these numbers.
- **Software:** CPython 3.12.3, uvicorn 0.58.0, FastAPI 0.168.1, Locust 2.48.0.
- **Server:** one uvicorn worker, the same flags as the Dockerfile, started without Docker.
  `TRUST_PROXY=1` is set because each simulated client sends its own address in
  `X-Forwarded-For`; without it every user would share one bucket and one idempotency scope.

```bash
uv sync
TRUST_PROXY=1 uv run uvicorn chaos_api.main:app --host 127.0.0.1 --port 8000 \
  --workers 1 --no-access-log > server.log
```

Then one scenario per fresh server (stop and start uvicorn between them):

```bash
uv run locust -f loadtest/locustfile.py PayRetries     --headless -u 50  -r 50  -t 60s --stop-timeout 10 --host http://127.0.0.1:8000 --only-summary
uv run locust -f loadtest/locustfile.py RateLimitBurst --headless -u 200 -r 200 -t 60s --stop-timeout 10 --host http://127.0.0.1:8000 --only-summary
uv run locust -f loadtest/locustfile.py BreakerFlap    --headless -u 50  -r 50  -t 60s --stop-timeout 10 --host http://127.0.0.1:8000 --only-summary
```

At the end Locust logs a `loadtest summary` line with its own counts, the server's
`payments_executed` read from the SSE stream, and the `chaos_*` counters scraped from
`/metrics`. CPU seconds were read from `/proc/<pid>/stat` of the uvicorn process before
and after each run.

## Scenarios

- **PayRetries:** each of 50 users picks a new `Idempotency-Key` and a new client address,
  then sends the same payment 10 times at the same moment, then waits 0.1–0.3 s.
- **RateLimitBurst:** each of 200 users has its own address and sends 10 requests to
  `/chaos/rate-limit` back to back (the bucket holds 5), then waits 1–2 s.
- **BreakerFlap:** 50 users call `/chaos/upstream`, and 30% of calls ask the upstream to
  fail, so the breaker keeps opening and closing. Users wait 0.05–0.2 s between calls.

Expected refusals (429, 502, 503 and replays) count as successes. Only an unexpected status
or a broken connection counts as an error.

## Results

| Scenario | Requests | RPS | p50 | p95 | p99 | Max | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| PayRetries (10 identical at once) | 123,440 | 2,056 | 18 ms | 92 ms | 140 ms | 241 ms | 0 |
| RateLimitBurst | 79,740 | 1,328 | 1 ms | 2 ms | 48 ms | 154 ms | 0 |
| BreakerFlap | 23,700 | 395 | 1 ms | 2 ms | 2 ms | 47 ms | 0 |

Percentiles are Locust's, which rounds them. RPS is over the whole 60 s.

### Duplicate charges: 0

| | Count |
| --- | ---: |
| Keys sent (10 requests each) | 12,344 |
| Pay requests the server answered | 123,440 |
| Charges the server executed (`payments_executed`) | 12,344 |
| Replays (`chaos_idempotency_replays_total`) | 111,096 |
| Keys that got more than one `201` | 0 |
| Keys that got two different `payment_id`s | 0 |
| **Duplicate charges** (charges minus keys) | **0** |

Every key was charged exactly once, and 111,096 = 12,344 × 9 replays. Locust's own tally
missed one burst that was still finishing at shutdown (it counted 12,343 `201`s and
111,087 replays); the server's counters above cover all 123,440 requests.

The idempotency store reached its 10,000-record cap during this run, so the oldest records
were dropped. That is the designed memory bound: a retry that arrives after its record is
dropped would be charged again. In this test every retry arrived at the same moment as
the first request, so no retry came that late.

### Rate limit

- 12,711 requests allowed and 67,029 rejected with `429`.
- `chaos_rate_limit_rejections_total` on `/metrics` was also 67,029.
- The most requests any user got through in one burst of 10 was 5, the bucket size.

### Circuit breaker

- 143 calls reached the upstream and succeeded, 61 reached it and failed (`502`), and
  23,496 were refused fast with `503` without calling it.
- Transitions seen in response bodies: `closed→open` 4, `open→half_open` 5,
  `half_open→closed` 3, `half_open→open` 2. So the breaker opened 6 times in 60 s.

### Access log

`server.log` held exactly one JSON line per request in every run: 123,442 for PayRetries
(123,440 pay requests plus the summary's `/chaos/metrics/stream` and `/metrics` reads),
79,742 for RateLimitBurst and 23,702 for BreakerFlap. Grouped by `route` and `status`, the
lines give the same counts as the tables above.

### CPU

| Scenario | uvicorn CPU | Locust CPU (user + sys) |
| --- | ---: | ---: |
| PayRetries | 50 s of 60 s | 26.7 s |
| RateLimitBurst | 25 s of 60 s | 18.6 s |
| BreakerFlap | 11 s of 60 s | 9.1 s |

In PayRetries the single worker used about 83% of one core, so that run is close to what
one worker on this machine can serve. The load generator was not the limit.

## Not measured

- Memory use of the server: not measured.
- Behaviour on Render's free instance, and any real network latency: not measured.
- The Redis backend, and the code after tracing and the async state interface were added:
  not measured. The run above is from before both.
- Runs longer than 60 s, and repeated runs to show variance: not measured.
