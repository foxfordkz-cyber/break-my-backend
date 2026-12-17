"""Run a handler at most once per Idempotency-Key and replay its result afterwards."""

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any


class KeyReused(Exception):
    """The key was already used with a different payload."""


@dataclass(frozen=True)
class Stored:
    fingerprint: str
    body: dict[str, Any]
    at: float


@dataclass
class KeyLock:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0  # requests holding or waiting on the lock


class IdempotencyStore:
    def __init__(self, ttl_s: float, max_keys: int, clock: Callable[[], float]) -> None:
        self._ttl_s = ttl_s
        self._max_keys = max_keys
        self._clock = clock
        # Insertion order is time order, so the oldest entry is always first.
        self._done: OrderedDict[str, Stored] = OrderedDict()
        self._locks: dict[str, KeyLock] = {}

    def __len__(self) -> int:
        return len(self._done)

    def _evict(self) -> None:
        now = self._clock()
        while self._done:
            oldest = next(iter(self._done.values()))
            if now - oldest.at < self._ttl_s and len(self._done) <= self._max_keys:
                return
            self._done.popitem(last=False)

    async def run(
        self, key: str, fingerprint: str, handler: Callable[[], Awaitable[dict[str, Any]]]
    ) -> tuple[dict[str, Any], bool]:
        """Return (body, replayed). Raise KeyReused on a payload mismatch."""
        key_lock = self._locks.setdefault(key, KeyLock())
        key_lock.users += 1
        try:
            async with key_lock.lock:
                self._evict()
                stored = self._done.get(key)
                if stored is not None:
                    if stored.fingerprint != fingerprint:
                        raise KeyReused(key)
                    return stored.body, True
                body = await handler()  # if this raises, nothing is stored and a retry runs again
                self._done[key] = Stored(fingerprint, body, self._clock())
                self._evict()
                return body, False
        finally:
            key_lock.users -= 1
            if key_lock.users == 0:
                del self._locks[key]  # keeps the lock table as small as the in-flight requests
