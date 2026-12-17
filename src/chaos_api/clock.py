"""A clock you can swap in tests. All state machines read time through it."""

from __future__ import annotations

import time


class Clock:
    def monotonic(self) -> float:
        return time.monotonic()

    def wall(self) -> float:
        return time.time()


class FakeClock(Clock):
    """Deterministic clock for tests: time moves only when you call advance()."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def monotonic(self) -> float:
        return self.now

    def wall(self) -> float:
        return 1_765_000_000.0 + self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds
