"""Request metrics over a sliding window, for the live SSE stream."""

from __future__ import annotations

import math
from collections import deque
from datetime import datetime, timezone

from .clock import Clock


def percentile(sorted_values: list[float], pct: float) -> float | None:
    """Nearest-rank percentile on an already sorted list."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(pct / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


class Metrics:
    def __init__(self, clock: Clock, window_s: float = 60.0, max_samples: int = 50_000) -> None:
        self._clock = clock
        self.window_s = window_s
        self.started = clock.monotonic()
        self.requests_total = 0
        self.active_streams = 0
        self._samples: deque[tuple[float, int, float]] = deque(maxlen=max_samples)

    def record(self, status: int, duration_ms: float) -> None:
        self.requests_total += 1
        self._samples.append((self._clock.monotonic(), status, duration_ms))

    def _prune(self, now: float) -> None:
        horizon = now - self.window_s
        while self._samples and self._samples[0][0] < horizon:
            self._samples.popleft()

    def snapshot(self) -> dict:
        now = self._clock.monotonic()
        self._prune(now)
        samples = list(self._samples)
        counts = {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0}
        rate_limited = 0
        for _, status, _ in samples:
            bucket = f"{status // 100}xx"
            if bucket in counts:
                counts[bucket] += 1
            rate_limited += status == 429
        durations = sorted(d for _, _, d in samples)
        recent = sum(1 for t, _, _ in samples if t >= now - 10)

        def rnd(value: float | None) -> float | None:
            return None if value is None else round(value, 1)

        return {
            "ts": datetime.fromtimestamp(self._clock.wall(), timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "uptime_s": round(now - self.started, 1),
            "requests_total": self.requests_total,
            "rps_10s": round(recent / 10, 2),
            "window_s": self.window_s,
            "window_requests": len(samples),
            "status_counts": counts,
            "rate_limited": rate_limited,
            "error_rate": round(counts["5xx"] / len(samples), 4) if samples else 0.0,
            "p50_ms": rnd(percentile(durations, 50)),
            "p95_ms": rnd(percentile(durations, 95)),
            "p99_ms": rnd(percentile(durations, 99)),
            "active_streams": self.active_streams,
        }
