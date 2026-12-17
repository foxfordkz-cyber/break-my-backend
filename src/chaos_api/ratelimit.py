"""Token-bucket rate limiter with lazy refill."""

from __future__ import annotations

import math
from dataclasses import dataclass

from .clock import Clock
from .lru import BoundedStore


@dataclass(frozen=True)
class Decision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_s: int  # whole seconds until one token is back (0 when allowed)
    reset_after_s: float  # seconds until the bucket is full again

    def headers(self) -> dict[str, str]:
        headers = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(self.remaining),
            "X-RateLimit-Reset": str(math.ceil(self.reset_after_s)),
        }
        if not self.allowed:
            headers["Retry-After"] = str(self.retry_after_s)
        return headers


class TokenBucket:
    """Holds up to `capacity` tokens and gains `refill_per_s` tokens per second.

    There is no timer: the bucket works out how many tokens it earned since the
    last call every time it is touched.
    """

    def __init__(self, capacity: int, refill_per_s: float, now: float) -> None:
        if capacity < 1 or refill_per_s <= 0:
            raise ValueError("capacity must be >= 1 and refill_per_s > 0")
        self.capacity = capacity
        self.refill_per_s = refill_per_s
        self.tokens = float(capacity)
        self.updated = now

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self.updated)
        self.tokens = min(float(self.capacity), self.tokens + elapsed * self.refill_per_s)
        self.updated = now

    def consume(self, now: float, cost: float = 1.0) -> Decision:
        self._refill(now)
        if self.tokens >= cost:
            self.tokens -= cost
            allowed, retry_after = True, 0
        else:
            allowed = False
            retry_after = max(1, math.ceil((cost - self.tokens) / self.refill_per_s))
        return Decision(
            allowed=allowed,
            limit=self.capacity,
            remaining=math.floor(self.tokens),
            retry_after_s=retry_after,
            reset_after_s=(self.capacity - self.tokens) / self.refill_per_s,
        )


class RateLimiter:
    """One bucket per key, with a cap on how many keys are remembered."""

    def __init__(self, clock: Clock, capacity: int, refill_per_s: float, max_keys: int) -> None:
        self._clock = clock
        self.capacity = capacity
        self.refill_per_s = refill_per_s
        self._buckets: BoundedStore[str, TokenBucket] = BoundedStore(max_keys)

    def hit(self, key: str) -> Decision:
        now = self._clock.monotonic()
        bucket = self._buckets.get_or_create(
            key, lambda: TokenBucket(self.capacity, self.refill_per_s, now)
        )
        return bucket.consume(now)

    def reset(self, key: str) -> None:
        self._buckets.pop(key)
