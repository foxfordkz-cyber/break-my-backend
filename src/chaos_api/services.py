"""Everything that holds state, built once per app instance."""

from __future__ import annotations

import random
from collections import defaultdict
from dataclasses import dataclass, field

from fastapi import Request

from .breaker import BreakerRegistry, FlakyUpstream
from .catalog import Catalog
from .clock import Clock
from .config import Settings
from .identity import Visitor, visitor
from .idempotency import IdempotencyStore
from .lru import BoundedStore
from .ratelimit import RateLimiter
from .telemetry import Metrics


@dataclass
class Ledger:
    charges: int = 0
    total_kzt: int = 0

    def as_dict(self) -> dict[str, int]:
        return {"charges": self.charges, "total_kzt": self.total_kzt}


@dataclass
class Services:
    settings: Settings
    clock: Clock
    rng: random.Random
    limiter: RateLimiter = field(init=False)
    ip_guard: RateLimiter = field(init=False)
    breakers: BreakerRegistry = field(init=False)
    upstream: FlakyUpstream = field(init=False)
    idempotency: IdempotencyStore = field(init=False)
    ledgers: BoundedStore[str, Ledger] = field(init=False)
    catalog: Catalog = field(init=False)
    metrics: Metrics = field(init=False)
    streams_by_ip: defaultdict[str, int] = field(default_factory=lambda: defaultdict(int))

    def __post_init__(self) -> None:
        s, c = self.settings, self.clock
        self.limiter = RateLimiter(c, s.bucket_capacity, s.bucket_refill_per_s, s.max_tracked_visitors)
        self.ip_guard = RateLimiter(c, s.guard_capacity, s.guard_refill_per_s, s.max_tracked_visitors)
        self.breakers = BreakerRegistry(c, s.breaker_failure_threshold, s.breaker_recovery_s, s.max_tracked_visitors)
        self.upstream = FlakyUpstream(self.rng)
        self.idempotency = IdempotencyStore(c, s.idempotency_ttl_s, s.max_tracked_visitors * 5)
        self.ledgers = BoundedStore(s.max_tracked_visitors)
        self.catalog = Catalog()
        self.metrics = Metrics(c, s.metrics_window_s)

    def ledger(self, key: str) -> Ledger:
        return self.ledgers.get_or_create(key, Ledger)

    def reset_visitor(self, key: str) -> None:
        self.limiter.reset(key)
        self.breakers.reset(key)
        self.ledgers.pop(key)
        self.idempotency.drop_prefix(f"{key}:")


def svc(request: Request) -> Services:
    return request.app.state.svc


def who(request: Request) -> Visitor:
    return visitor(request, svc(request).settings)


def add_timing(request: Request, name: str, ms: float) -> None:
    request.state.timings[name] = ms
