"""Runtime settings, read once from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

DEFAULT_ORIGIN = "https://foxfordkz-cyber.github.io"


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


def _int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _origins() -> tuple[str, ...]:
    extra = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "").split(",") if o.strip()]
    return tuple(dict.fromkeys([DEFAULT_ORIGIN, *extra]))


@dataclass(frozen=True)
class Settings:
    # Who is calling
    trusted_proxy_hops: int = field(default_factory=lambda: _int("TRUSTED_PROXY_HOPS", 1))
    client_ip_header: str = field(default_factory=lambda: os.getenv("CLIENT_IP_HEADER", "").lower())
    allowed_origins: tuple[str, ...] = field(default_factory=_origins)

    # 1. Demo token bucket
    bucket_capacity: int = 5
    bucket_refill_per_s: float = 0.5
    # Per-IP guard that protects the dyno itself
    guard_capacity: int = field(default_factory=lambda: _int("GUARD_CAPACITY", 60))
    guard_refill_per_s: float = field(default_factory=lambda: _float("GUARD_REFILL_PER_S", 2.0))

    # 2. Circuit breaker
    breaker_failure_threshold: int = 3
    breaker_recovery_s: float = 10.0
    upstream_timeout_s: float = 1.0

    # 3. Idempotency
    payment_processing_s: float = field(default_factory=lambda: _float("PAYMENT_PROCESSING_S", 0.3))
    idempotency_ttl_s: float = 3600.0

    # 5. Telemetry
    metrics_window_s: float = 60.0
    stream_interval_s: float = field(default_factory=lambda: _float("STREAM_INTERVAL_S", 1.0))
    stream_max_duration_s: float = 300.0
    streams_per_ip: int = 3
    streams_total: int = 100

    # Hygiene
    max_body_bytes: int = 8 * 1024
    max_tracked_visitors: int = 10_000
