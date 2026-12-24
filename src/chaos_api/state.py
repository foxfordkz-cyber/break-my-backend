"""What the HTTP layer needs from the shared state, so memory and Redis are interchangeable."""

from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from .breaker import State
from .ratelimit import Decision


class Limiter(Protocol):
    async def hit(self, key: str) -> Decision: ...
    async def size(self) -> int: ...


class Store(Protocol):
    async def run(
        self,
        client: str,
        idempotency_key: str,
        fingerprint: str,
        handler: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[dict[str, Any], bool]: ...
    async def drain(self) -> None: ...
    async def size(self) -> int: ...


class Breaker(Protocol):
    async def call[T](self, fn: Callable[[], Awaitable[T]]) -> T: ...
    async def current_state(self) -> State: ...
    async def snapshot(self) -> dict[str, Any]: ...
