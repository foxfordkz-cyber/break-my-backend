# Service level objectives

Three SLOs. SLO 1 needs a probe from outside; SLO 2 and SLO 3 are computed from the app's own
`/metrics`. The targets are **proposed starting points, not measurements**: no Prometheus
probes or scrapes the Render deployment today, so there is no production history to set them
from. The only measured numbers in this repo are from a load test on one machine over
loopback ([LOADTEST.md](LOADTEST.md)), and they are quoted below only as context.

`tests/test_slo_doc.py` checks that every app metric, route and `le` bucket used in the
queries below exists in the real `/metrics` output.

## What the metrics can and can't see

- `http_request_duration_seconds{route, status}` is a histogram per route template and
  status code; its `_count` is the request count. Buckets are the Prometheus client
  defaults: 5 ms, 10 ms, 25 ms, 50 ms, 75 ms, 100 ms, 250 ms, 500 ms, 750 ms, 1 s, 2.5 s,
  5 s, 7.5 s, 10 s. A latency threshold must be one of these boundaries to be exact.
- The app only counts requests it answered. If the process is down, asleep (Render free
  plan) or still starting, nothing is recorded, so server-side metrics overstate
  availability. The availability SLO therefore uses an outside probe.
- Each process has its own registry, whichever state backend is used. With more than one
  instance, `sum` over them (the SLO queries below already do). Several uvicorn workers
  behind one port can't be scraped separately, so run one worker per instance.
- `/metrics` reads the breaker state from the state backend. With `STATE_BACKEND=redis` and
  Redis unreachable, the scrape itself gets a `500`, so alert on `up == 0` as well.
- Counters reset on restart; `rate()` and `increase()` handle that.
- `/chaos/metrics/stream` is recorded for the whole stream lifetime (up to 60 s), so it is
  left out of latency SLOs.

## SLO 1: `/health` availability

**SLI:** share of one-minute probes of `GET /health` from outside Render that return `200`
within 10 s.
**Proposed target:** 99.5% over 30 days (an error budget of about 3.6 hours).

The probe is Prometheus' blackbox exporter (or any uptime checker) hitting the public URL:

```promql
avg_over_time(probe_success{job="blackbox-health"}[30d])
```

Server-side cross-check (requests that reached the app and got `200`):

```promql
sum(increase(http_request_duration_seconds_count{route="/health", status="200"}[30d]))
/
sum(increase(http_request_duration_seconds_count{route="/health"}[30d]))
```

On the free plan this SLO mostly measures sleeping. A probe every minute is itself
traffic, which likely keeps the instance awake, so the probe changes what it measures.
That is unverified; check it before trusting the number.

`/health` is liveness only. With `STATE_BACKEND=redis` it stays `200` while Redis is
unreachable and payments fail, so that outage shows up in SLO 3, not here.

## SLO 2: `/chaos/pay` latency

**SLI:** share of `/chaos/pay` requests that complete in 250 ms or less (a bucket boundary).
**Proposed target:** 95% over 7 days.

Context, not a baseline: in the load test (10 identical payments at once per key, one
worker, in-memory backend, loopback) p95 was 92 ms. Production adds network and shared CPU,
and the real traffic is not that test.

```promql
sum(rate(http_request_duration_seconds_bucket{route="/chaos/pay", le="0.25"}[7d]))
/
sum(rate(http_request_duration_seconds_count{route="/chaos/pay"}[7d]))
```

p95 for a dashboard. `histogram_quantile` interpolates inside a bucket, so a value between
100 ms and 250 ms is an estimate; the ratio above is exact:

```promql
histogram_quantile(
  0.95,
  sum by (le) (rate(http_request_duration_seconds_bucket{route="/chaos/pay"}[5m]))
)
```

## SLO 3: `/chaos/pay` errors

**SLI:** share of `/chaos/pay` responses that are not `5xx`. `409`, `422` and `429` are
correct answers to bad or excessive requests and count as good; replays (`200`) count as
good.
**Proposed target:** 99.9% over 30 days.

```promql
1 - (
  sum(increase(http_request_duration_seconds_count{route="/chaos/pay", status=~"5.."}[30d]))
  /
  sum(increase(http_request_duration_seconds_count{route="/chaos/pay"}[30d]))
)
```

A fast-burn alert for this SLO, using the common multiwindow form (both windows must
burn the 30-day budget 14.4 times faster than allowed, which spends 2% of it in an hour):

```promql
(
  sum(rate(http_request_duration_seconds_count{route="/chaos/pay", status=~"5.."}[1h]))
  / sum(rate(http_request_duration_seconds_count{route="/chaos/pay"}[1h]))
) > (14.4 * 0.001)
and
(
  sum(rate(http_request_duration_seconds_count{route="/chaos/pay", status=~"5.."}[5m]))
  / sum(rate(http_request_duration_seconds_count{route="/chaos/pay"}[5m]))
) > (14.4 * 0.001)
```

## Not an SLO

"No payment is charged twice" is a correctness invariant, not a percentage to budget.
It is checked by tests (`tests/test_pay.py`) and by the load test (0 duplicate charges in
12,344 keys), not by these metrics: the app exports replays and conflicts
(`chaos_idempotency_replays_total`, `chaos_idempotency_conflicts_total`) but not charges.

Useful signals that are not SLOs: breaker state and rejections.

```promql
chaos_breaker_state{chaos_breaker_state="open"}
```

```promql
sum(rate(chaos_rate_limit_rejections_total[5m]))
```
