"""Circuit breaker state machine and the flaky upstream it protects."""

from __future__ import annotations

import asyncio
import enum
import math
import random
from dataclasses import dataclass, field
from typing import Awaitable, Callable, TypeVar

from .clock import Clock
from .lru import BoundedStore

T = TypeVar("T")


class State(str, enum.Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpenError(Exception):
    def __init__(self, state: State, retry_after_s: int) -> None:
        super().__init__(f"circuit {state.value}")
        self.state = state
        self.retry_after_s = retry_after_s


class UpstreamError(Exception):
    """The upstream answered with a failure."""


@dataclass
class Transition:
    src: State
    dst: State
    at: float  # monotonic


@dataclass
class CircuitBreaker:
    clock: Clock
    failure_threshold: int = 3
    recovery_s: float = 10.0
    state: State = State.CLOSED
    consecutive_failures: int = 0
    opened_at: float = 0.0
    probe_in_flight: bool = False
    transitions: list[Transition] = field(default_factory=list)

    # -- state machine -------------------------------------------------
    def _move(self, dst: State) -> None:
        if dst is self.state:
            return
        self.transitions.append(Transition(self.state, dst, self.clock.monotonic()))
        del self.transitions[:-10]
        self.state = dst

    def _sync(self) -> None:
        """OPEN becomes HALF_OPEN lazily once the cooldown has passed."""
        if self.state is State.OPEN and self.clock.monotonic() - self.opened_at >= self.recovery_s:
            self._move(State.HALF_OPEN)

    def retry_after_s(self) -> int:
        if self.state is not State.OPEN:
            return 0
        left = self.recovery_s - (self.clock.monotonic() - self.opened_at)
        return max(1, math.ceil(left))

    def _trip(self) -> None:
        self.opened_at = self.clock.monotonic()
        self._move(State.OPEN)

    def _before_call(self) -> bool:
        """Raise when the call must not reach the upstream. Returns True for a probe."""
        self._sync()
        if self.state is State.OPEN:
            raise CircuitOpenError(State.OPEN, self.retry_after_s())
        if self.state is State.HALF_OPEN:
            if self.probe_in_flight:
                raise CircuitOpenError(State.HALF_OPEN, 1)
            self.probe_in_flight = True
            return True
        return False

    def _on_success(self, probe: bool) -> None:
        if probe:
            self.probe_in_flight = False
        self.consecutive_failures = 0
        self._move(State.CLOSED)

    def _on_failure(self, probe: bool) -> None:
        if probe:
            self.probe_in_flight = False
            self.consecutive_failures += 1
            self._trip()
            return
        self.consecutive_failures += 1
        if self.state is State.CLOSED and self.consecutive_failures >= self.failure_threshold:
            self._trip()

    async def call(self, fn: Callable[[], Awaitable[T]]) -> T:
        probe = self._before_call()
        try:
            result = await fn()
        except BaseException as exc:
            # A cancelled request (client went away) proves nothing about the upstream.
            if isinstance(exc, asyncio.CancelledError):
                if probe:
                    self.probe_in_flight = False
                raise
            self._on_failure(probe)
            raise
        self._on_success(probe)
        return result

    # -- read side -----------------------------------------------------
    def snapshot(self) -> dict:
        self._sync()
        now = self.clock.monotonic()
        return {
            "state": self.state.value,
            "consecutive_failures": self.consecutive_failures,
            "failure_threshold": self.failure_threshold,
            "recovery_s": self.recovery_s,
            "retry_after_s": self.retry_after_s(),
            "probe_in_flight": self.probe_in_flight,
            "transitions": [
                {"from": t.src.value, "to": t.dst.value, "ago_s": round(now - t.at, 2)}
                for t in reversed(self.transitions)
            ],
        }


class BreakerRegistry:
    def __init__(self, clock: Clock, failure_threshold: int, recovery_s: float, max_keys: int) -> None:
        self._clock = clock
        self._threshold = failure_threshold
        self._recovery = recovery_s
        self._store: BoundedStore[str, CircuitBreaker] = BoundedStore(max_keys)

    def get(self, key: str) -> CircuitBreaker:
        return self._store.get_or_create(
            key, lambda: CircuitBreaker(self._clock, self._threshold, self._recovery)
        )

    def peek(self, key: str) -> CircuitBreaker | None:
        return self._store.get(key)

    def reset(self, key: str) -> None:
        self._store.pop(key)

    def count_open(self) -> int:
        total = 0
        for breaker in self._store.values():
            breaker._sync()
            total += breaker.state is not State.CLOSED
        return total


class FlakyUpstream:
    """Stand-in for a third-party service: slow sometimes, broken sometimes."""

    def __init__(self, rng: random.Random | None = None) -> None:
        self._rng = rng or random.Random()

    async def call(self, failure_rate: float, latency_ms: int) -> dict:
        jitter = self._rng.uniform(0.85, 1.15) if latency_ms else 1.0
        await asyncio.sleep(latency_ms * jitter / 1000)
        if self._rng.random() < failure_rate:
            raise UpstreamError("upstream returned 500")
        return {"ok": True}
