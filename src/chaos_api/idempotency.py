"""Idempotency-Key handling: one charge per key, however many clicks arrive."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from .clock import Clock
from .lru import BoundedStore


def fingerprint(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


@dataclass(frozen=True)
class StoredResponse:
    fingerprint: str
    status_code: int
    body: dict[str, Any]
    created_at: float


class IdempotencyConflict(Exception):
    """Key already used with a different request body."""


Handler = Callable[[], Awaitable[tuple[int, dict[str, Any]]]]


class IdempotencyStore:
    def __init__(self, clock: Clock, ttl_s: float, max_keys: int) -> None:
        self._clock = clock
        self._ttl = ttl_s
        self._records: BoundedStore[str, StoredResponse] = BoundedStore(max_keys)
        # key -> [lock, number of requests holding or waiting on it]
        self._locks: dict[str, list[Any]] = {}

    def _fresh(self, key: str) -> StoredResponse | None:
        record = self._records.get(key)
        if record and self._clock.monotonic() - record.created_at > self._ttl:
            self._records.pop(key)
            return None
        return record

    async def run(self, key: str, fp: str, handler: Handler) -> tuple[StoredResponse, bool]:
        """Guarded path. Returns (response, replayed)."""
        entry = self._locks.setdefault(key, [asyncio.Lock(), 0])
        entry[1] += 1
        try:
            async with entry[0]:
                record = self._fresh(key)
                if record is not None:
                    if record.fingerprint != fp:
                        raise IdempotencyConflict(key)
                    return record, True
                status, body = await handler()
                record = StoredResponse(fp, status, body, self._clock.monotonic())
                # Only successful outcomes are remembered, so a failed attempt can be retried.
                if status < 500:
                    self._records.set(key, record)
                return record, False
        finally:
            entry[1] -= 1
            if entry[1] == 0:
                self._locks.pop(key, None)

    async def run_unguarded(self, key: str, fp: str, handler: Handler) -> tuple[StoredResponse, bool]:
        """The classic bug, kept for contrast: check, await, then act.

        Every request that arrives while the first one is still awaiting passes
        the check, so concurrent clicks are all charged. The body is not
        compared either, so a changed amount gets the old answer.
        """
        record = self._fresh(key)
        if record is not None:
            return record, True
        status, body = await handler()
        record = StoredResponse(fp, status, body, self._clock.monotonic())
        self._records.set(key, record)
        return record, False

    def drop_prefix(self, prefix: str) -> None:
        for key in [k for k in list(self._records._data) if k.startswith(prefix)]:
            self._records.pop(key)
