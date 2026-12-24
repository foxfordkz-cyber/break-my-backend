# Design decisions

One section per endpoint: what was chosen, the main alternative and why it lost, what
breaks first at 10× the load, and what would change for more than one region.

"10× load" is reasoned from the code and from the one measured load test
([LOADTEST.md](LOADTEST.md): one uvicorn worker, 4 vCPU VM, loopback). Where a number is
derived from that run, the arithmetic is shown; nothing else here is measured.

Baseline from that run: 2,056 RPS of payments used about 83% of one core, 1,328 RPS of
rate-limit bursts used 25 s of CPU in 60 s, and 395 RPS of breaker calls used 11 s. So
the first thing 10× breaks for every endpoint is the same: one worker is one core. More
workers need shared state. The default in-memory backend doesn't have it;
`STATE_BACKEND=redis` does, and was not part of that load test. The trade is spelled out in
[Memory or Redis](#memory-or-redis) at the end.

## `POST /chaos/rate-limit`

**Decision.** A token bucket per client IP (5 tokens, +1/s), refilled lazily on each hit,
in a dict capped at 10,000 IPs with least-recently-used eviction. The response always
carries `X-RateLimit-Remaining`, and a `429` carries `Retry-After`.

**Rejected: a fixed-window counter.** It is simpler, but a client can send a full window
at the end of one window and another at the start of the next: twice the limit in a
moment. A sliding log fixes that but stores one timestamp per request. A bucket stores two
numbers per client and allows exactly the configured burst. A background timer that
refills all buckets was also rejected: it does work for every idle IP every tick.

**At 10×.** More distinct IPs than the 10,000 slots means buckets are evicted sooner, and
an evicted IP comes back with a full bucket. CPU: 10 × the measured 25 CPU-seconds per
minute is more than one core can give. Adding workers with in-memory state gives each
worker its own bucket, so the real limit becomes 5 × the number of workers. With Redis the
workers share one bucket, at the price of a round trip per hit.

**Multi-region.** One global bucket means a cross-region round trip on every request. I
would keep buckets per region and give each region a share of the limit, accepting that a
client who reaches two regions gets two shares. The limit is a defence, not a contract.

## `POST /chaos/upstream`

**Decision.** One global circuit breaker: 3 consecutive failures open it for 10 s, then
exactly one probe decides. The lock is held only to decide and to record, never during the
upstream call, so a slow upstream doesn't queue every other request. Every transition is
returned with its timestamp.

**Rejected: retrying inside the endpoint.** Retries multiply the load on an upstream that
is already failing, which is the moment it needs less. The breaker does the opposite: it
stops calling. A breaker per client was rejected too, because the upstream's health is
not a per-client fact.

**At 10×.** The breaker reacts to a run of 3 failed calls, not to an error rate. At the
same error rate, 10× the calls produce such runs 10× as often, so the breaker opens for
everyone more often although the upstream is no worse. (In the load test, 30% failures at
395 RPS opened it 6 times in 60 s.) I would switch to a failure rate over a sliding window
with a minimum number of calls.
With several in-memory workers, each worker's breaker opens on its own, so the upstream
takes up to 3 failures per worker before all of them stop. With Redis they share one
breaker, and the half-open probe holds a lease of one cooldown, so a worker that dies
mid-probe blocks the next probe for at most that long.

**Multi-region.** A breaker per region, not one global one. Whether the upstream is
reachable depends on the network path from that region, and a global breaker would let
one region's network problem stop calls from every region.

## `POST /chaos/pay`

**Decision.** An `Idempotency-Key` header is required. The key is scoped by client IP
(IPv6: by `/64`), each key has at most one charge task (with Redis, a `SET NX` claim), the
payload is fingerprinted with SHA-256, and the result is stored for 1 hour. A different payload
under the same key is `409`. A failed charge is not stored, so a retry charges normally. A charge
that has started is finished and stored even if its request is cancelled ([promises](PROMISES.md)).
Memory is bounded: 10,000 records in total and 50 live keys per client IP.

**Rejected: deduplicating by payload alone.** Two honest payments of the same amount would
merge into one. A unique constraint checked after the charge was rejected because the
money has already moved by the time the conflict shows up. One global lock was rejected
because it serializes every payment, not just retries of the same one.

**At 10×.** The 10,000-record cap. In the measured run, 12,344 keys arrived in 60 s, so
the store was full after about 49 s (10,000 / 12,344 × 60) and records were dropped well
before their hour. At 10× the same arithmetic gives about 5 s. A retry that arrives after
its record is dropped is charged again. CPU: that run already used about 83% of a core,
so 10× needs more workers, and in-memory workers can charge one key twice
(two copies of a request on different workers each find no record). Redis fixes that, but
not the 10,000-record cap, which is the same in both backends.

**Multi-region.** The key must mean the same thing in every region, or a retry that fails
over to another region is charged twice. Either route each key to one home region, or
make the payment provider's own idempotency key the source of truth and keep this store as
a fast path. I would not use a per-region store for payments.

## `POST /chaos/query`

**Decision.** Pydantic models with `extra="forbid"` and bounds on every field, a constant
SQL string with bound parameters, and a SQLite connection opened with `query_only`, so a
write fails even if the SQL text were ever built from input. The response shows the SQL
and the parameters, which is the point of the demo.

**Rejected: escaping or blocking quotes.** Escaping depends on getting every context right
forever; bound parameters make the question go away. An ORM was rejected for this endpoint
because it would hide the SQL the demo is showing.

**At 10×.** The query runs synchronously on the event loop. With 6 rows that costs
microseconds and wasn't worth a thread. With a real table, `instr(lower(name), ...)` can't
use an index, so every query scans the table while blocking every other request. Not load
tested.

**Multi-region.** The catalog is read-only, so each region gets its own copy. This is the
easiest endpoint to spread out.

## `GET /chaos/metrics/stream`

**Decision.** Server-Sent Events, one snapshot per second, at most 20 streams per process,
each closed after 60 s. The response object frees the slot, not only the event generator:
a generator that never started, or that is suspended when the client vanishes, doesn't run
its own cleanup in time. As a backstop, a slot whose deadline passed is reclaimed on the
next connect, and a stream whose client reads nothing is cut off a few seconds after that.

**Rejected: WebSockets.** The data only flows one way, and SSE is plain HTTP that proxies
and `curl -N` handle. Polling was rejected because it turns one connection into a request
every second. Unlimited streams were rejected because each holds a connection and a task
on a small instance.

**At 10×.** The 20 slots are the limit, and they are per process (with Redis too) and not
per IP: most
extra viewers get `503`, and one client can still take all 20 (a known gap, see README).

**Multi-region.** Each stream shows the state of the one process it is connected to. A
global view belongs in Prometheus, aggregated across regions, not in a stream from one
instance.

## `GET /health`

**Decision.** Liveness only: it answers `{"status": "ok"}` without checking anything else.

**Rejected: a deep health check** that also calls the upstream. When the upstream fails,
the platform would restart a healthy process, which fixes nothing. Upstream failure is the
breaker's job.

**At 10×.** Nothing; it does no work.

**Multi-region.** A global load balancer would use this check to move traffic away from a
region, and liveness can't tell that a region's state store is down: with
`STATE_BACKEND=redis` and Redis unreachable, `/health` still answers `200` while
`/chaos/pay` answers `500`. I would add a separate readiness check that includes the state
store, and keep `/health` as liveness.

## `GET /metrics`

**Decision.** One registry per app, labels limited to the route template and status code,
so a client can't create new time series by sending new paths, IPs or keys.

**Rejected: labels per client IP or key.** Unbounded cardinality: anyone could grow the
metrics without limit.

**At 10×.** Cardinality stays the same. But with more uvicorn workers, each worker has its
own registry and a scrape reaches only one of them, so every number would cover a
fraction of the traffic. That needs the client library's multiprocess mode, or one
instance per worker with each scraped separately. Redis doesn't change that: it shares the
state, not the metrics. The scrape also reads the breaker state from the backend, so while
Redis is unreachable `/metrics` answers `500` and the monitoring goes dark with it. The
endpoint is also public; behind real traffic it should not be.

**Multi-region.** One Prometheus per region, with a global query layer over them, so a
region's monitoring keeps working when the link between regions doesn't.

## `GET /debug/client-ip`

**Decision.** Off unless `DEBUG_CLIENT_IP=1`. Rate limiting and idempotency both depend on
which address is the real client, and that depends on the proxy in front. The first deploy
assumed that Render appends the client to `X-Forwarded-For`. It appends an internal address
that changes between requests, so one payment could be charged more than once
([postmortem](POSTMORTEM-2026-12-23.md)). The app now reads
`CF-Connecting-IP` on Render, and `verify_deploy.py` fails when one visitor shows up under
several addresses or an internal one. The endpoint stays for finding out why.

**Rejected: trusting the first `X-Forwarded-For` entry.** The client writes it, so anyone
could pick their own rate-limit bucket and idempotency scope.

**Rejected: falling back to `X-Forwarded-For` when the visitor header is missing.** On Render
that is the changing internal address again, and nothing would show it: a double charge is two
normal `201`s. Payments and rate limiting answer `500` instead, for the same reason there is no
fallback from Redis to memory.

**At 10×.** Not relevant; it is off in normal running.

**Multi-region.** Each region's proxy chain has to be checked the same way, because a
different load balancer may add a different number of entries.

## Memory or Redis

Not an endpoint, but it decides what the first three sections can promise. `memory` is the
default and needs nothing but the process. `redis` moves the buckets, keys and breaker into
Redis, where each decision is one Lua script: two workers can't interleave between reading a
value and writing it back.

What Redis costs:

- A round trip per decision, and Redis becomes a hard dependency. While it is unreachable
  the stateful endpoints answer `500`. There is no fallback to memory; one would turn an
  outage into silent double charges.
- Wall-clock time instead of a monotonic clock, so all instances need NTP. Stream time limits
  are per process and stay monotonic.
- A payment's claim is a 30 s lease that is not renewed. A charge slower than that loses its
  claim, and a retry could charge again. A real provider call needs a timeout below the lease.
- Charging and saving the result are two steps. Saving is retried when the connection drops
  (four tries within 10 s), but if they all fail, or the worker dies in between, a retry after
  the lease charges again. Only the provider's own idempotency key closes that gap.
- One Redis node, not Redis Cluster, because the scripts build key names from a prefix.
