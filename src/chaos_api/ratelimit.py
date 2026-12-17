"""Token bucket per key, refilled lazily, with an LRU cap on how many keys are kept."""

import math
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass


@dataclass
class Bucket:
    tokens: float
    updated: float


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    retry_after_s: int


class RateLimiter:
    def __init__(
        self, capacity: int, refill_per_s: float, max_keys: int, clock: Callable[[], float]
    ) -> None:
        self.capacity = capacity
        self.refill_per_s = refill_per_s
        self._max_keys = max_keys
        self._clock = clock
        self._buckets: OrderedDict[str, Bucket] = OrderedDict()

    async def size(self) -> int:
        return len(self._buckets)

    async def hit(self, key: str) -> Decision:
        now = self._clock()
        bucket = self._buckets.pop(key, None) or Bucket(self.capacity, now)
        self._buckets[key] = bucket  # re-insert at the end: most recently used
        if len(self._buckets) > self._max_keys:
            self._buckets.popitem(last=False)  # forget the least recently used key

        # No timer: tokens earned since the last hit are added now.
        elapsed = max(0.0, now - bucket.updated)
        bucket.tokens = min(self.capacity, bucket.tokens + elapsed * self.refill_per_s)
        bucket.updated = now

        if bucket.tokens >= 1:
            bucket.tokens -= 1
            return Decision(allowed=True, remaining=math.floor(bucket.tokens), retry_after_s=0)
        wait = math.ceil((1 - bucket.tokens) / self.refill_per_s)
        return Decision(allowed=False, remaining=0, retry_after_s=wait)
