"""Redis versions of the token bucket, the idempotency store and the breaker.

Each decision is one Lua script, so it is atomic across every worker and instance that
shares the Redis. Times come from the app's clock and are passed in, so all instances must
use the same wall clock (NTP). Redis TTLs only clean up keys that no longer matter.
Lua reads keys it builds from the prefix, which needs a single Redis, not a cluster.
"""

import asyncio
import json
import logging
import math
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from .breaker import CircuitOpen, State
from .idempotency import KeyReused, TooManyKeys
from .ratelimit import Decision

payment_log = logging.getLogger("chaos_api.payments")

TOKEN_BUCKET = """
local capacity, rate, now = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local max_keys, prefix, member = tonumber(ARGV[4]), ARGV[5], ARGV[6]
local bucket, index = prefix .. 'rl:' .. member, prefix .. 'rl-index'
local saved = redis.call('HMGET', bucket, 'tokens', 'updated')
local tokens, updated = tonumber(saved[1]), tonumber(saved[2])
if tokens == nil then tokens, updated = capacity, now end
-- No timer: tokens earned since the last hit are added now. A clock that went back adds none.
tokens = math.min(capacity, tokens + math.max(0, now - updated) * rate)
local allowed = 0
if tokens >= 1 then tokens, allowed = tokens - 1, 1 end
redis.call('HSET', bucket, 'tokens', tostring(tokens), 'updated', tostring(now))
-- Once it would be full again, the bucket is the same as no bucket, so it may expire.
local full_in = capacity / rate
redis.call('PEXPIRE', bucket, math.ceil(full_in * 1000) + 1000)
-- The index is ordered by use, like the in-memory LRU; a counter breaks timestamp ties.
redis.call('ZADD', index, redis.call('INCR', prefix .. 'rl-seq'), member)
local excess = redis.call('ZCARD', index) - max_keys
if excess > 0 then  -- forget the least recently used keys, like the in-memory LRU
  local oldest = redis.call('ZPOPMIN', index, excess)
  for i = 1, #oldest, 2 do redis.call('DEL', prefix .. 'rl:' .. oldest[i]) end
end
return {allowed, tostring(tokens)}
"""

# Records are prefix..'idem:'..member, where member is the JSON of [client, key].
FORGET_EXPIRED = """
local function forget(prefix, member)
  redis.call('DEL', prefix .. 'idem:' .. member)
  redis.call('ZREM', prefix .. 'idem:done', member)
  redis.call('ZREM', prefix .. 'idem:client:' .. cjson.decode(member)[1], member)
end
local function forget_expired(prefix, cutoff)
  local old = redis.call('ZRANGEBYSCORE', prefix .. 'idem:done', '-inf', cutoff, 'LIMIT', 0, 100)
  for _, m in ipairs(old) do forget(prefix, m) end
end
"""

CLAIM = (
    FORGET_EXPIRED
    + """
local now, ttl, fingerprint = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local cap, lease_ms, owner = tonumber(ARGV[4]), tonumber(ARGV[5]), ARGV[6]
local prefix, member, client = ARGV[7], ARGV[8], ARGV[9]
local record, per_client = prefix .. 'idem:' .. member, prefix .. 'idem:client:' .. client
forget_expired(prefix, now - ttl)
redis.call('ZREMRANGEBYSCORE', per_client, '-inf', now - ttl)  -- leases of dead workers
local done_at = redis.call('ZSCORE', prefix .. 'idem:done', member)
if done_at and tonumber(done_at) <= now - ttl then forget(prefix, member) end
local raw = redis.call('GET', record)
if raw then
  local saved = cjson.decode(raw)
  if saved.state == 'pending' then return {'pending'} end
  if saved.fingerprint ~= fingerprint then return {'conflict'} end
  return {'replay', saved.body}
end
if redis.call('ZCARD', per_client) >= cap then
  -- Drop slots whose record already expired (such as a dead worker's 30 s lease).
  for _, m in ipairs(redis.call('ZRANGE', per_client, 0, -1)) do
    if redis.call('EXISTS', prefix .. 'idem:' .. m) == 0 then
      redis.call('ZREM', per_client, m)
    end
  end
  if redis.call('ZCARD', per_client) >= cap then return {'too_many'} end
end
-- Redis time and the app's clock differ a little, so an old index entry can outlive its record.
-- Left there, it would soon count as expired and take this claim with it.
redis.call('ZREM', prefix .. 'idem:done', member)  -- an old entry
-- SET NX is the claim. The lease frees the key if this worker dies mid-charge.
local value = cjson.encode({state = 'pending', owner = owner})
redis.call('SET', record, value, 'NX', 'PX', lease_ms)
redis.call('ZADD', per_client, now, member)  -- counted before the charge, like in memory
redis.call('PEXPIRE', per_client, math.ceil(ttl * 1000))  -- a client that never returns
return {'claimed'}
"""
)

COMPLETE = (
    FORGET_EXPIRED
    + """
local now, ttl_ms, owner = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local max_keys = tonumber(ARGV[4])
local prefix, member, fingerprint, body = ARGV[5], ARGV[6], ARGV[7], ARGV[8]
local record = prefix .. 'idem:' .. member
local raw = redis.call('GET', record)
-- No record at all: the lease ended, and nobody has taken the key since. The money has moved,
-- so the result is saved anyway; without it the next repeat would charge again.
if raw and cjson.decode(raw).owner ~= owner then return 0 end
-- The owner stays in the record, so that a save that ran twice is not taken for a lost key.
local value = cjson.encode(
  {state = 'done', owner = owner, fingerprint = fingerprint, body = body})
redis.call('SET', record, value, 'PX', ttl_ms)
redis.call('ZADD', prefix .. 'idem:done', now, member)
local per_client = prefix .. 'idem:client:' .. cjson.decode(member)[1]
redis.call('ZADD', per_client, now, member)
redis.call('PEXPIRE', per_client, ttl_ms)
local excess = redis.call('ZCARD', prefix .. 'idem:done') - max_keys
if excess > 0 then
  local oldest = redis.call('ZRANGE', prefix .. 'idem:done', 0, excess - 1)
  for _, m in ipairs(oldest) do forget(prefix, m) end
end
return 1
"""
)

ABORT = (
    FORGET_EXPIRED
    + """
local raw = redis.call('GET', ARGV[1] .. 'idem:' .. ARGV[2])
if raw and cjson.decode(raw).owner == ARGV[3] then forget(ARGV[1], ARGV[2]) end
return 0
"""
)

BREAKER_MOVE = """
local function move(hash, log, from, to, now)
  if from ~= to then
    redis.call('HSET', hash, 'state', to)
    redis.call('HINCRBY', hash, 'gen', 1)
    redis.call('RPUSH', log, cjson.encode({from = from, to = to, at = now}))
    redis.call('LTRIM', log, -20, -1)
  end
end
"""

ADMIT = (
    BREAKER_MOVE
    + """
local now, cooldown, probe_id = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local saved = redis.call('HMGET', KEYS[1], 'state', 'opened_at', 'probe_until', 'gen')
local state = saved[1] or 'closed'
if state == 'open' then
  local opened_at = tonumber(saved[2])
  if now < opened_at then
    -- The clock went back: wait one cooldown from here, not until it catches up.
    opened_at = now
    redis.call('HSET', KEYS[1], 'opened_at', tostring(now))
  end
  local waited = now - opened_at
  if waited < cooldown then return {'open', math.ceil(cooldown - waited)} end
  move(KEYS[1], KEYS[2], state, 'half_open', now)
  state = 'half_open'
end
if state == 'half_open' then
  -- The probe holds a lease, so a worker that died mid-probe can't wedge HALF_OPEN.
  local lease = tonumber(saved[3] or 0)
  if lease > now + cooldown then
    -- The clock went back: a lease never runs longer than one cooldown from here.
    lease = now + cooldown
    redis.call('HSET', KEYS[1], 'probe_until', tostring(lease))
  end
  if lease > now then return {'open', 1} end
  redis.call('HSET', KEYS[1], 'probe_until', tostring(now + cooldown), 'probe_id', probe_id)
  local gen = redis.call('HGET', KEYS[1], 'gen') or '0'
  return {'probe', gen}
end
return {'call', saved[4] or '0'}
"""
)

RECORD = (
    BREAKER_MOVE
    + """
local ok, probe, now, threshold = ARGV[1] == '1', ARGV[2] == '1', ARGV[3], tonumber(ARGV[4])
local call_gen, probe_id = ARGV[5], ARGV[6]
local saved = redis.call('HMGET', KEYS[1], 'state', 'gen', 'probe_id')
local state = saved[1] or 'closed'
local cur_gen = saved[2] or '0'
if probe then
  if state ~= 'half_open' or saved[3] ~= probe_id then return 0 end
  redis.call('HDEL', KEYS[1], 'probe_until', 'probe_id')
elseif state ~= 'closed' or cur_gen ~= call_gen then
  return 0  -- started before a state change; ignore stale result
end
if ok then
  redis.call('HSET', KEYS[1], 'failures', 0)
  move(KEYS[1], KEYS[2], state, 'closed', tonumber(now))
  return 0
end
local failures = redis.call('HINCRBY', KEYS[1], 'failures', 1)
if probe or failures >= threshold then
  redis.call('HSET', KEYS[1], 'opened_at', now)
  move(KEYS[1], KEYS[2], state, 'open', tonumber(now))
end
return 0
"""
)


def _t(value: float) -> str:
    return repr(float(value))  # full precision; Lua's tonumber reads it back exactly


def _state(raw: bytes | str | None) -> State:
    if isinstance(raw, bytes):
        raw = raw.decode()
    return State(raw or "closed")


class RedisRateLimiter:
    def __init__(
        self,
        redis: Redis,
        prefix: str,
        capacity: int,
        refill_per_s: float,
        max_keys: int,
        clock: Callable[[], float],
    ) -> None:
        self.capacity = capacity
        self.refill_per_s = refill_per_s
        self._redis, self._prefix, self._max_keys, self._clock = redis, prefix, max_keys, clock
        self._script = redis.register_script(TOKEN_BUCKET)

    async def size(self) -> int:
        return int(await self._redis.zcard(self._prefix + "rl-index"))

    async def hit(self, key: str) -> Decision:
        args: list[str | int] = [
            self.capacity,
            _t(self.refill_per_s),
            _t(self._clock()),
            self._max_keys,
        ]
        allowed, raw_tokens = await self._script(args=[*args, self._prefix, key])
        tokens = float(raw_tokens)
        if allowed:
            return Decision(allowed=True, remaining=math.floor(tokens), retry_after_s=0)
        wait = math.ceil((1 - tokens) / self.refill_per_s)
        return Decision(allowed=False, remaining=0, retry_after_s=wait)


class RedisIdempotencyStore:
    def __init__(
        self,
        redis: Redis,
        prefix: str,
        ttl_s: float,
        max_keys: int,
        max_keys_per_client: int,
        clock: Callable[[], float],
        lease_s: float = 30.0,
        poll_s: float = 0.01,
        save_waits_s: tuple[float, ...] = (0.1, 0.5, 1.0),
    ) -> None:
        self._redis, self._prefix, self._clock = redis, prefix, clock
        self._ttl_s, self._max_keys, self._max_keys_per_client = (
            ttl_s,
            max_keys,
            max_keys_per_client,
        )
        self._lease_ms, self._poll_s = int(lease_s * 1000), poll_s
        # The claim's answer, the charge and the save may take a third of the lease each.
        self._save_waits_s, self._step_limit_s = save_waits_s, lease_s / 3
        self._claim = redis.register_script(CLAIM)
        self._complete = redis.register_script(COMPLETE)
        self._abort = redis.register_script(ABORT)
        self._running: set[asyncio.Task[dict[str, Any]]] = set()

    async def size(self) -> int:
        return int(await self._redis.zcard(self._prefix + "idem:done"))

    async def run(
        self,
        client: str,
        idempotency_key: str,
        fingerprint: str,
        handler: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[dict[str, Any], bool]:
        """Return (body, replayed). Raise KeyReused or TooManyKeys."""
        member = json.dumps([client, idempotency_key])  # no separator an IPv6 address could fake
        owner = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        while True:
            asked_at = loop.time()
            outcome, *rest = await self._claim(
                args=[
                    _t(self._clock()),
                    _t(self._ttl_s),
                    fingerprint,
                    self._max_keys_per_client,
                    self._lease_ms,
                    owner,
                    self._prefix,
                    member,
                    client,
                ]
            )
            if outcome == "claimed":
                if loop.time() - asked_at < self._step_limit_s:
                    break
                # This process stood still for so long that the lease may be over and the key
                # may belong to somebody else. Give the claim back and ask again.
                await self._abort(args=[self._prefix, member, owner])
                continue
            if outcome == "replay":
                body: dict[str, Any] = json.loads(rest[0])
                return body, True
            if outcome == "conflict":
                raise KeyReused(member)
            if outcome == "too_many":
                raise TooManyKeys(client)
            await asyncio.sleep(self._poll_s)  # pending: another request is charging this key
        charge = asyncio.create_task(self._charge(member, owner, fingerprint, handler))
        self._running.add(charge)  # the event loop itself keeps only a weak reference
        charge.add_done_callback(self._running.discard)
        return await asyncio.shield(charge), False

    async def _charge(
        self,
        member: str,
        owner: str,
        fingerprint: str,
        handler: Callable[[], Awaitable[dict[str, Any]]],
    ) -> dict[str, Any]:
        """Charge and save the result. A task of its own, so it goes on when the request is
        cancelled: the money may have moved already, and a retry has to find the result."""
        try:
            body = await handler()
        except Exception:
            # The charge failed, so nothing is stored and a retry runs again. This does not catch
            # a cancel, which here means that the worker stops: then nobody knows whether the
            # money moved, and the key stays taken until the lease ends.
            await self._abort(args=[self._prefix, member, owner])
            raise
        await self._save(
            [
                _t(self._clock()),
                math.ceil(self._ttl_s * 1000),
                owner,
                self._max_keys,
                self._prefix,
                member,
                fingerprint,
                json.dumps(body),
            ]
        )
        return body

    async def drain(self) -> None:
        """Wait for the charges that are under way, also those whose request is gone."""
        if self._running:
            await asyncio.wait(self._running)

    async def _save(self, args: list[str | int]) -> None:
        """Store a finished charge. The money has moved, so a lost connection is retried.

        Repeating COMPLETE is safe: a second run by the same owner writes the same record.
        All tries together end well inside the lease.
        """
        async with asyncio.timeout(self._step_limit_s):
            for wait in self._save_waits_s:
                try:
                    self._check_saved(await self._complete(args=args), args)
                    return
                except (RedisConnectionError, RedisTimeoutError):
                    await asyncio.sleep(wait)
            self._check_saved(await self._complete(args=args), args)  # raises on the last try

    def _check_saved(self, saved: int, args: list[str | int]) -> None:
        """Another request took the key before the save, so the client may be charged twice.

        Nothing here can undo that, but it must not pass unseen: a double charge looks like two
        normal 201s. The line has the payment and neither the key nor the client's address.
        """
        if not saved:
            message = "charged, but another request had taken the key: possible double charge"
            payment_log.error(json.dumps({"error": message, "payment": json.loads(str(args[-1]))}))


class RedisCircuitBreaker:
    def __init__(
        self,
        redis: Redis,
        prefix: str,
        failure_threshold: int,
        cooldown_s: float,
        clock: Callable[[], float],
    ) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_s = cooldown_s
        self._redis, self._clock = redis, clock
        self._keys = [prefix + "breaker", prefix + "breaker:transitions"]
        self._admit = redis.register_script(ADMIT)
        self._record = redis.register_script(RECORD)

    async def current_state(self) -> State:
        return _state(await self._redis.hget(self._keys[0], "state"))

    async def call[T](self, fn: Callable[[], Awaitable[T]]) -> T:
        probe_id = uuid.uuid4().hex
        decision, *rest = await self._admit(
            keys=self._keys, args=[_t(self._clock()), _t(self.cooldown_s), probe_id]
        )
        if decision == "open":
            raise CircuitOpen(int(rest[0]))
        probe = decision == "probe"
        gen = str(rest[0])
        ok = False
        cancelled = False
        try:
            result = await fn()
            ok = True
            return result
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            # A cancelled client while CLOSED is not an upstream failure; a cancelled probe
            # still records so HALF_OPEN cannot wedge past its lease.
            if probe or not cancelled:
                args = [
                    "1" if ok else "0",
                    "1" if probe else "0",
                    _t(self._clock()),
                    self.failure_threshold,
                    gen,
                    probe_id,
                ]
                await asyncio.shield(self._record(keys=self._keys, args=args))

    async def snapshot(self) -> dict[str, Any]:
        state, failures = await self._redis.hmget(self._keys[0], ["state", "failures"])
        log = [json.loads(raw) for raw in await self._redis.lrange(self._keys[1], 0, -1)]
        return {
            "state": _state(state),
            "failures": int(failures or 0),
            "now": self._clock(),
            "transitions": [
                {"from": State(t["from"]), "to": State(t["to"]), "at": t["at"]} for t in log
            ],
        }
