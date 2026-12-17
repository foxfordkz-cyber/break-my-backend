"""Three-state circuit breaker: CLOSED -> OPEN -> HALF_OPEN -> CLOSED (or back to OPEN)."""

import asyncio
import math
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class State(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpen(Exception):
    def __init__(self, retry_after_s: int) -> None:
        super().__init__("circuit open")
        self.retry_after_s = retry_after_s


@dataclass(frozen=True)
class Transition:
    from_state: State
    to_state: State
    at: float


class CircuitBreaker:
    def __init__(
        self, failure_threshold: int, cooldown_s: float, clock: Callable[[], float]
    ) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_s = cooldown_s
        self._clock = clock
        self.state = State.CLOSED
        self.failures = 0
        self.opened_at = 0.0
        self.probe_in_flight = False
        self.transitions: deque[Transition] = deque(maxlen=20)
        # Guards the state fields. Held only while deciding and recording, never while
        # the upstream call runs, so a slow upstream does not serialize every request.
        self._lock = asyncio.Lock()

    def _move(self, to: State) -> None:
        if to is not self.state:
            self.transitions.append(Transition(self.state, to, self._clock()))
            self.state = to

    async def _admit(self) -> bool:
        """Raise CircuitOpen if the call must not reach the upstream. Return True for a probe."""
        async with self._lock:
            if self.state is State.OPEN:
                now = self._clock()
                if now < self.opened_at:
                    self.opened_at = now  # the clock went back: wait one cooldown from here
                waited = now - self.opened_at
                if waited < self.cooldown_s:
                    raise CircuitOpen(math.ceil(self.cooldown_s - waited))
                self._move(State.HALF_OPEN)
            if self.state is State.HALF_OPEN:
                if self.probe_in_flight:
                    raise CircuitOpen(1)
                self.probe_in_flight = True
                return True
            return False

    async def _record(self, ok: bool, probe: bool) -> None:
        async with self._lock:
            if probe:
                self.probe_in_flight = False
            elif self.state is not State.CLOSED:
                return  # started before the trip; only the probe decides now
            if ok:
                self.failures = 0
                self._move(State.CLOSED)
                return
            self.failures += 1
            if probe or self.failures >= self.failure_threshold:
                self.opened_at = self._clock()
                self._move(State.OPEN)

    async def call[T](self, fn: Callable[[], Awaitable[T]]) -> T:
        probe = await self._admit()
        ok = False
        try:
            result = await fn()
            ok = True
            return result
        finally:
            # Also runs on cancellation, so a probe can never stay "in flight" forever.
            await self._record(ok, probe)

    async def current_state(self) -> State:
        return self.state

    async def snapshot(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "failures": self.failures,
            "now": self._clock(),
            "transitions": [
                {"from": t.from_state, "to": t.to_state, "at": t.at} for t in self.transitions
            ],
        }
