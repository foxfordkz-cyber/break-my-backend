"""Run a handler at most once per Idempotency-Key and replay its result afterwards."""

import asyncio
from collections import Counter, OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any


class KeyReused(Exception):
    """The key was already used with a different payload."""


class TooManyKeys(Exception):
    """The client already holds its maximum number of live keys."""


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
    def __init__(
        self, ttl_s: float, max_keys: int, max_keys_per_client: int, clock: Callable[[], float]
    ) -> None:
        self._ttl_s = ttl_s
        self._max_keys = max_keys
        self._max_keys_per_client = max_keys_per_client
        self._clock = clock
        # Keys are (client, Idempotency-Key) tuples: no separator that an IPv6 address could fake.
        # Insertion order is time order, so the oldest entry is always first.
        self._done: OrderedDict[tuple[str, str], Stored] = OrderedDict()
        self._locks: dict[tuple[str, str], KeyLock] = {}
        # Live keys per client, so one client can't fill the store and evict everyone else.
        self._per_client: Counter[str] = Counter()

    async def size(self) -> int:
        return len(self._done)

    def _evict(self) -> None:
        now = self._clock()
        while self._done:
            oldest = next(iter(self._done.values()))
            if now - oldest.at < self._ttl_s and len(self._done) <= self._max_keys:
                return
            (client, _), _ = self._done.popitem(last=False)
            self._release(client)

    def _release(self, client: str) -> None:
        self._per_client[client] -= 1
        if self._per_client[client] == 0:
            del self._per_client[client]

    async def run(
        self,
        client: str,
        idempotency_key: str,
        fingerprint: str,
        handler: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[dict[str, Any], bool]:
        """Return (body, replayed). Raise KeyReused or TooManyKeys."""
        key = (client, idempotency_key)
        key_lock = self._locks.setdefault(key, KeyLock())
        key_lock.users += 1
        try:
            async with key_lock.lock:
                self._evict()
                stored = self._done.get(key)
                if stored is not None and self._clock() - stored.at >= self._ttl_s:
                    del self._done[key]
                    self._release(client)
                    stored = None
                if stored is not None:
                    if stored.fingerprint != fingerprint:
                        raise KeyReused(key)
                    return stored.body, True
                if self._per_client[client] >= self._max_keys_per_client:
                    now = self._clock()
                    expired = [
                        k
                        for k, v in self._done.items()
                        if k[0] == client and now - v.at >= self._ttl_s
                    ]
                    for expired_key in expired:
                        del self._done[expired_key]
                        self._release(client)
                if self._per_client[client] >= self._max_keys_per_client:
                    raise TooManyKeys(client)
                # Count the key before awaiting, so parallel requests can't overshoot the cap.
                self._per_client[client] += 1
                try:
                    body = await handler()
                except BaseException:
                    self._release(client)  # nothing is stored, so a retry runs again
                    raise
                self._done[key] = Stored(fingerprint, body, self._clock())
                self._evict()
                return body, False
        finally:
            key_lock.users -= 1
            if key_lock.users == 0:
                del self._locks[key]  # keeps the lock table as small as the in-flight requests
