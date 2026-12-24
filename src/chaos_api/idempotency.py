"""Run a handler at most once per Idempotency-Key and replay its result afterwards."""

import asyncio
from collections import Counter, OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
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
        # The charge that is under way for a key. Everyone else with that key waits for it.
        self._running: dict[tuple[str, str], asyncio.Task[dict[str, Any]]] = {}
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
        while (charge := self._running.get(key)) is not None:
            await asyncio.wait([charge])  # its failure is not ours, so nothing is raised here
        # No await from here to create_task, so nobody else can take the key in between.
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
                k for k, v in self._done.items() if k[0] == client and now - v.at >= self._ttl_s
            ]
            for expired_key in expired:
                del self._done[expired_key]
                self._release(client)
        if self._per_client[client] >= self._max_keys_per_client:
            raise TooManyKeys(client)
        # Count the key before awaiting, so parallel requests can't overshoot the cap.
        self._per_client[client] += 1
        charge = asyncio.create_task(self._charge(key, fingerprint, handler))
        self._running[key] = charge
        return await asyncio.shield(charge), False

    async def _charge(
        self,
        key: tuple[str, str],
        fingerprint: str,
        handler: Callable[[], Awaitable[dict[str, Any]]],
    ) -> dict[str, Any]:
        """Charge and store the result. A task of its own, so it goes on when the request is
        cancelled: the money may have moved already, and a retry has to find the result."""
        try:
            body = await handler()
        except BaseException:
            self._release(key[0])  # nothing is stored, so a retry runs again
            raise
        finally:
            del self._running[key]
        self._done[key] = Stored(fingerprint, body, self._clock())
        self._evict()
        return body

    async def drain(self) -> None:
        """Wait for the charges that are under way, also those whose request is gone."""
        if self._running:
            await asyncio.wait(self._running.values())
