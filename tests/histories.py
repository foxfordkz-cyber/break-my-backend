"""Random histories of payments and faults, checked against docs/PROMISES.md.

A history is a list of steps: start a payment, let one waiting call go on, lose its answer,
cancel a request, kill a worker, move time or a clock. Seed N always gives the same history.
Nothing here sleeps: time is virtual, and every await inside a store is a place where the
history decides what happens next.

Redis is a real one. The scripts run in it over a plain blocking client; the calls around them
stop twice, before Redis runs the script and before the answer arrives.

    uv run python tests/histories.py --backend memory --first 0 --count 20000
    uv run python tests/histories.py --backend redis --first 1234 --count 1     # repeat one seed
"""

import argparse
import asyncio
import contextvars
import logging
import math
import os
import random
import selectors
import sys
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from redis import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

from chaos_api import idempotency, redis_state
from chaos_api.idempotency import KeyReused, TooManyKeys

TTL_S = 3600.0
LEASE_S = 30.0
STEP_LIMIT_S = LEASE_S / 3  # the claim's answer, the charge and the save get a third each
SAVE_TRIES = 4
SOCKET_TIMEOUT_S = 5.0  # redis-py's default
KEYS_PER_CLIENT = 2

# "ip:key" is the same string for the first two, so a store that joins them would mix them up.
PAYERS = [
    ("2001:db8::1", "2:abc-key"),
    ("2001:db8::1:2", "abc-key"),
    ("2001:db8::1", "key-two"),
    ("2001:db8::1", "key-three"),
]

Step = tuple[Any, ...]  # (name, *numbers)


class Declined(Exception):
    """The payment provider refused: no money moved."""


class _NeverWaits(selectors.SelectSelector):
    """The loop asks to wait only when no callback is ready. That is the moment to stop it."""

    loop: "VirtualLoop"
    next_timer_in: float | None = None

    def select(self, timeout: float | None = None) -> list[Any]:
        if timeout is None or timeout > 0:
            self.next_timer_in = timeout
            self.loop.stop()
        return []


class VirtualLoop(asyncio.SelectorEventLoop):
    """An event loop whose time moves only in advance()."""

    def __init__(self) -> None:
        self.now = 0.0
        self.idle = _NeverWaits()
        self.idle.loop = self
        super().__init__(self.idle)
        self._clock_resolution = 1e-9  # Windows says 16 ms, which would fire timers early
        self.set_exception_handler(lambda _loop, _context: None)  # dead workers leave tasks

    def time(self) -> float:
        return self.now

    def settle(self) -> None:
        """Run until every task waits for the history or for a timer."""
        self.run_forever()

    def advance(self, seconds: float, passed: Callable[[], None]) -> None:
        end = self.now + seconds
        self.settle()
        while self.now < end:
            timer = self.idle.next_timer_in
            step = end - self.now if timer is None else min(end - self.now, max(timer, 1e-6))
            self.now = end if step == end - self.now else self.now + step
            passed()
            self.settle()


@dataclass(eq=False)
class Request:
    number: int
    slot: int  # which worker slot, and which life of it
    life: int
    client: str
    key: str
    amount: int
    started: int  # position in the order of events
    task: "asyncio.Task[None] | None" = None
    outcome: str = ""
    claimed: int = 0  # position in the order of events
    claimed_at: float = 0.0
    claim_lost: bool = False
    save_drops: int = 0
    save_ended_at: float | None = None
    save_refused: bool = False  # the store heard that another request had taken the key
    reported: bool = False  # and wrote it into the log


@dataclass(eq=False)
class Charge:
    number: int
    request: Request
    asked_at: float
    moved: int  # position in the order of events
    answered_at: float | None = None  # when the store got the provider's answer
    answered_clock: float = 0.0
    saved: int | None = None
    saved_at: float = 0.0
    expired: bool = False  # its hour is over by some clock
    lost: bool = False  # the store lost its data afterwards


@dataclass(eq=False)
class Point:
    """A call that waits for the history."""

    what: str
    request: Request
    future: "asyncio.Future[None]"
    network: bool
    timer: asyncio.TimerHandle | None = None


@dataclass
class Slot:
    store: Any = None
    life: int = 0
    clock_offset: float = 0.0


REQUEST: contextvars.ContextVar[Request] = contextvars.ContextVar("request")


class _Reports(logging.Handler):
    """Notes which request the store reported as a possible double charge."""

    def emit(self, record: logging.LogRecord) -> None:
        if request := REQUEST.get(None):
            request.reported = True


redis_state.payment_log.addHandler(_Reports())

# Redis would count real time. Its TTLs are taken over right after each script that sets one, so
# that keys expire in virtual time and a slow computer changes nothing.
TAKE_TTLS = """
local left = {}
for i, key in ipairs(KEYS) do
  left[i] = redis.call('PTTL', key)
  redis.call('PERSIST', key)
end
return left
"""


class Wire:
    """What a store sees as its Redis client: one worker's connection."""

    def __init__(self, world: "World", slot: int, life: int) -> None:
        self.world, self.slot, self.life = world, slot, life
        self.names = ["claim", "save", "abort"]  # the order in which the store registers them

    def register_script(self, source: str) -> Callable[..., Awaitable[Any]]:
        assert self.world.redis is not None
        name, run = self.names.pop(0), self.world.redis.register_script(source)

        async def call(args: Sequence[str | int]) -> Any:
            request = REQUEST.get()
            try:
                await self.world.park(f"{name} on its way to Redis", request, network=True)
                result: Any = run(args=args)
                self.world.redis_ran(name, request, args, result)
                await self.world.park(f"answer to {name}", request, network=True)
            except (RedisConnectionError, RedisTimeoutError):
                request.save_drops += name == "save"
                raise
            finally:
                if name == "save":
                    request.save_ended_at = self.world.loop.now
            request.save_refused |= name == "save" and result == 0
            return result

        return call


@dataclass
class World:
    """The service, its clients and the payment provider during one history."""

    redis: "Redis | None"
    memory_code: Any = idempotency
    redis_code: Any = redis_state
    provider_answers: bool = True  # False: the charge is over when the money moves, as in main.py
    prefix: str = field(default_factory=lambda: f"test:{uuid.uuid4().hex}:")
    loop: VirtualLoop = field(default_factory=VirtualLoop)
    points: list[Point] = field(default_factory=list)
    requests: list[Request] = field(default_factory=list)
    charges: list[Charge] = field(default_factory=list)
    tally: Counter[str] = field(default_factory=Counter)
    expires: dict[str, float] = field(default_factory=dict)  # Redis key -> virtual time
    log: list[str] = field(default_factory=list)
    broken: str = ""
    events: int = 0
    closing: bool = False

    def __post_init__(self) -> None:
        self.slots = [Slot() for _ in range(2 if self.redis else 1)]
        for slot in range(len(self.slots)):
            self._start_worker(slot)
        if self.redis:
            idem = self.prefix + "idem:"
            self.redis_keys = [idem + "done", *{f"{idem}client:{client}" for client, _ in PAYERS}]
            self.redis_keys += [f'{idem}["{client}", "{key}"]' for client, key in PAYERS]
            self.take_ttls = self.redis.register_script(TAKE_TTLS)

    def _start_worker(self, slot: int) -> None:
        s = self.slots[slot]
        clock = self._clock(slot)
        if self.redis:
            wire = Wire(self, slot, s.life)
            s.store = self.redis_code.RedisIdempotencyStore(
                wire, self.prefix, TTL_S, 10_000, KEYS_PER_CLIENT, clock, lease_s=LEASE_S
            )
        else:
            s.store = self.memory_code.IdempotencyStore(TTL_S, 10_000, KEYS_PER_CLIENT, clock)

    def _clock(self, slot: int) -> Callable[[], float]:
        return lambda: 1_000_000 + self.loop.now + self.slots[slot].clock_offset

    def _next_event(self) -> int:
        self.events += 1
        return self.events

    def _break(self, promise: str) -> None:
        if not self.broken and not self.closing:
            self.broken = promise
            self.log.append(f"BROKEN: {promise}")

    # What the stores, the provider and the clients do

    async def park(self, what: str, request: Request, network: bool = False) -> None:
        if self.closing:
            raise RedisConnectionError("the history is over")
        point = Point(what, request, self.loop.create_future(), network)
        if self.slots[request.slot].life == request.life:  # a dead worker's call never goes on
            self.points.append(point)
            if network:
                point.timer = self.loop.call_later(SOCKET_TIMEOUT_S, self._time_out, point)
        try:
            await point.future
        finally:
            if point.timer:
                point.timer.cancel()
            if point in self.points:
                self.points.remove(point)

    def _time_out(self, point: Point) -> None:
        if not point.future.done():
            point.future.set_exception(RedisTimeoutError("no answer from Redis"))

    def redis_ran(
        self, name: str, request: Request, args: Sequence[str | int], result: Any
    ) -> None:
        assert self.redis is not None
        for key, left_ms in zip(self.redis_keys, self.take_ttls(keys=self.redis_keys), strict=True):
            if left_ms >= 0:  # all TTLs here are whole seconds
                self.expires[key] = self.loop.now + math.ceil(left_ms / 1000)
        if name == "claim":
            self._note_expiry(clock=float(args[0]))
            if result[0] == "claimed":
                self._note_claim(request)
        # A save counts unless another request holds the key by now. Whether the script says that
        # it saved does not matter here: a result that it threw away is what we look for.
        if name == "save" and (result == 1 or not self.redis.exists(self._record(request))):
            for charge in self.charges:
                if charge.request is request and charge.saved is None:
                    self._note_save(charge)

    def _record(self, request: Request) -> str:
        return f'{self.prefix}idem:["{request.client}", "{request.key}"]'

    def _note_save(self, charge: Charge) -> None:
        charge.saved, charge.saved_at = self._next_event(), self.loop.now

    def _note_claim(self, request: Request) -> None:
        request.claimed, request.claimed_at = self._next_event(), self.loop.now
        request.claim_lost = False

    def _provider(self, request: Request) -> Callable[[], Awaitable[dict[str, Any]]]:
        async def charge() -> dict[str, Any]:
            asked_at = self.loop.now
            if not self.redis:
                self._note_claim(request)
            await self.park("charge on its way to the provider", request)
            done = Charge(len(self.charges) + 1, request, asked_at, self._next_event())
            self._check_one_charge(done)
            self.charges.append(done)
            self.tally["payments"] += 1
            self.log.append(
                f"    payment {done.number}: the money moves for request {request.number}"
            )
            if self.provider_answers:
                await self.park("answer of the provider", request)
            done.answered_at = self.loop.now
            done.answered_clock = self._clock(request.slot)()
            if not self.redis:
                self._note_save(done)
            return {
                "payment": done.number,
                "client": request.client,
                "key": request.key,
                "amount": request.amount,
            }

        return charge

    async def _client(self, request: Request) -> None:
        REQUEST.set(request)
        store = self.slots[request.slot].store
        payer = (request.client, request.key, f"amount {request.amount}")
        try:
            body, replayed = await store.run(*payer, self._provider(request))
        except asyncio.CancelledError:
            request.outcome = "cancelled"
            raise
        except (KeyReused, TooManyKeys, Declined, RedisError, TimeoutError) as error:
            request.outcome = type(error).__name__
            if isinstance(error, KeyReused):
                self._check_conflict(request)
        except Exception as error:
            request.outcome = repr(error)
            self._break(f"request {request.number} failed with {error!r}")
        else:
            request.outcome = f"{'replay of' if replayed else 'new'} payment {body['payment']}"
            self.tally["replays"] += replayed
            self._check_answer(request, body, replayed)
        self.log.append(f"    request {request.number} ends: {request.outcome}")

    # The promises

    def _check_one_charge(self, new: Charge) -> None:
        self._note_expiry()
        payer = (new.request.client, new.request.key)
        for old in reversed(self.charges):
            if (old.request.client, old.request.key) == payer:
                if reason := self._exception(old, new):
                    self.tally[f"charged again: {reason}"] += 1
                else:
                    self._break(
                        f"payment {old.number} was charged again as payment {new.number}"
                        f" (request {old.request.number}, then request {new.request.number})"
                    )
                return

    def _exception(self, old: Charge, new: Charge) -> str:
        """Why docs/PROMISES.md allows a second charge here. Empty: it does not."""
        if old.expired:
            return "the key had expired"
        if old.lost:
            return "the store had lost its data"
        if old.saved is not None and old.saved < new.request.claimed:
            return ""
        if old.request.claim_lost or new.request.claim_lost:
            return "the store had lost its data"
        if abs(old.request.claimed_at - new.request.claimed_at) < LEASE_S - 1e-6:
            return ""  # nobody may take a key during its lease, whatever else happened
        if self.slots[old.request.slot].life != old.request.life:
            return "a worker died before it saved"
        for charge in (old, new):
            end = self.loop.now if charge.answered_at is None else charge.answered_at
            if end - charge.asked_at > STEP_LIMIT_S:
                return "the provider was slower than 10 s"
        if old.request.save_drops >= SAVE_TRIES:
            return "Redis was away for all four tries"
        if old.answered_at is None or old.request.save_ended_at is None:
            return ""
        if old.request.save_ended_at - old.answered_at >= STEP_LIMIT_S - 0.01:
            return "Redis was away for 10 s"
        return ""

    def _check_answer(self, request: Request, body: dict[str, Any], replayed: bool) -> None:
        if (body["client"], body["key"]) != (request.client, request.key):
            self._break(f"request {request.number} got the answer of {body['client']}")
            return
        if body["amount"] != request.amount:
            self._break(f"request {request.number} got the answer to another amount")
        charge = self.charges[body["payment"] - 1]
        if (charge.request is request) == replayed:
            self._break(f"request {request.number} is wrong about being a replay")
        self._note_expiry()
        for newer in self.charges[charge.number :]:
            if newer.lost or newer.expired:
                continue
            same = (newer.request.client, newer.request.key) == (request.client, request.key)
            if same and newer.saved is not None and newer.saved < request.started:
                self._break(f"request {request.number} got payment {charge.number}, an old answer")

    def _check_conflict(self, request: Request) -> None:
        payer = (request.client, request.key)
        amounts = {
            c.request.amount for c in self.charges if (c.request.client, c.request.key) == payer
        }
        if not amounts - {request.amount}:
            self._break(f"request {request.number} is a true repeat but was refused as reused")

    # The steps of a history

    def start(self, slot: int, payer: int, amount: int) -> Request:
        slot %= len(self.slots)
        client, key = PAYERS[payer]
        life, started = self.slots[slot].life, self._next_event()
        request = Request(len(self.requests) + 1, slot, life, client, key, amount, started)
        self.requests.append(request)
        self.log.append(
            f"request {request.number}: worker {slot}, client {client}, key {key}, amount {amount}"
        )
        request.task = self.loop.create_task(self._client(request))
        self.loop.settle()
        return request

    def pay(self, slot: int, payer: int, amount: int) -> Request:
        """A payment that nothing disturbs. It stays open if it waits for another request."""
        request = self.start(slot, payer, amount)
        while mine := [p for p in self.points if p.request is request]:
            self._release(mine[0])
        return request

    def _release(self, point: Point, error: Exception | None = None) -> None:
        if error is None:
            point.future.set_result(None)
        else:
            point.future.set_exception(error)
        self.loop.settle()

    def go(self, n: int) -> None:
        if self.points:
            point = self.points[n % len(self.points)]
            self.log.append(f"go on: {point.what} (request {point.request.number})")
            self._release(point)

    def drop(self, n: int) -> None:
        if points := [p for p in self.points if p.network]:
            point = points[n % len(points)]
            self.log.append(f"connection lost: {point.what} (request {point.request.number})")
            self._release(point, RedisConnectionError("connection lost"))

    def decline(self, n: int) -> None:
        if points := [p for p in self.points if p.what.startswith("charge")]:
            point = points[n % len(points)]
            self.log.append(f"the provider declines request {point.request.number}")
            self._release(point, Declined())

    def cancel(self, n: int) -> None:
        if requests := [r for r in self.requests if not r.outcome and self._alive(r)]:
            request = requests[n % len(requests)]
            at = [p.what for p in self.points if p.request is request] or ["waiting its turn"]
            self.log.append(f"cancel request {request.number} at: {at[0]}")
            assert request.task is not None
            request.task.cancel()
            self.loop.settle()

    def _alive(self, request: Request) -> bool:
        return self.slots[request.slot].life == request.life

    def kill(self, slot: int) -> None:
        slot %= len(self.slots)
        self.log.append(f"worker {slot} dies and a new one starts")
        for point in [p for p in self.points if p.request.slot == slot]:
            self.points.remove(point)
            if point.timer:
                point.timer.cancel()
        self.slots[slot].life += 1
        self._start_worker(slot)
        if not self.redis:
            self._lose_data()

    def flush(self) -> None:
        if self.redis:
            self.log.append("Redis loses its data")
            self.redis.delete(*self.redis_keys)
            self._lose_data()

    def _lose_data(self) -> None:
        for charge in self.charges:
            charge.lost = charge.lost or not self.redis or charge.saved is not None
        for request in self.requests:
            request.claim_lost = True

    def wait(self, seconds: float) -> None:
        self.log.append(f"{seconds} s pass")
        self.loop.advance(seconds, self._time_passed)

    def freeze(self, slot: int, seconds: float) -> None:
        """The process stands still, so what it waits for is there when it wakes up."""
        slot %= len(self.slots)
        self.log.append(f"worker {slot} stands still for {seconds} s")
        for point in self.points:
            if point.timer and point.request.slot == slot:
                point.timer.cancel()
                left = SOCKET_TIMEOUT_S + seconds
                point.timer = self.loop.call_later(left, self._time_out, point)
        self.loop.advance(seconds, self._time_passed)

    def _time_passed(self) -> None:
        for key in [k for k, at in self.expires.items() if at <= self.loop.now + 1e-6]:
            assert self.redis is not None
            self.redis.delete(key)
            del self.expires[key]
        self._note_expiry()

    def jump(self, slot: int, seconds: float) -> None:
        slot %= len(self.slots)
        self.log.append(f"the clock of worker {slot} jumps by {seconds} s")
        self._note_expiry()
        self.slots[slot].clock_offset += seconds
        self._note_expiry()

    def _note_expiry(self, clock: float = 0.0) -> None:
        """Redis hears a worker's clock only in a claim. The memory store reads it all the time."""
        if not self.redis:
            clock = self._clock(0)()
        for charge in self.charges:
            if charge.saved is not None and (
                self.loop.now >= charge.saved_at + TTL_S - 1e-6
                or clock >= charge.answered_clock + TTL_S - 1e-6
            ):
                charge.expired = True

    def finish(self) -> None:
        """The faults stop. Everything open has to end, and every key has to work again."""
        self.log.append("no more faults")
        self._let_everything_end()
        for request in self.requests:
            if self._alive(request) and not request.outcome:
                self._break(f"request {request.number} never ends")
            if self._alive(request) and request.save_refused and not request.reported:
                self._break(f"the payment of request {request.number} is lost and nobody is told")
        self.log.append(f"{LEASE_S + 1} s pass")
        self.loop.advance(LEASE_S + 1, self._time_passed)
        newest = {(r.client, r.key): r.amount for r in self.requests}
        newest |= {(c.request.client, c.request.key): c.request.amount for c in self.charges}
        for (client, key), amount in newest.items():
            repeat = self.start(0, PAYERS.index((client, key)), amount)
            self._let_everything_end()
            others = {
                c.request.key
                for c in self.charges
                if c.request.client == client and c.request.key != key
            }
            if not repeat.outcome:
                self._break(f"the key of request {repeat.number} is blocked")
            elif repeat.outcome == "TooManyKeys" and len(others) < KEYS_PER_CLIENT:
                self._break(
                    f"request {repeat.number} is refused: too many keys, but its client has only"
                    f" {len(others)} finished payment(s)"
                )
            elif repeat.outcome not in ("TooManyKeys", "KeyReused") and "pay" not in repeat.outcome:
                self._break(f"request {repeat.number} fails without a fault: {repeat.outcome}")

    def _let_everything_end(self) -> None:
        end = self.loop.now + 2 * LEASE_S
        while self.loop.now < end:
            while self.points:
                self._release(self.points[0])
            if all(r.outcome or not self._alive(r) for r in self.requests):
                return
            self.loop.advance(0.5, self._time_passed)

    def close(self) -> None:
        self.closing = True
        for _ in range(10):
            tasks = asyncio.all_tasks(self.loop)
            if not tasks:
                break
            for task in tasks:
                task.cancel()
            self.loop.settle()
        self.loop.close()
        if self.redis:
            self.redis.delete(*self.redis_keys)

    def play(self, steps: Sequence[Step]) -> str:
        """Run a history. Return the broken promise, or an empty string."""
        try:
            for name, *numbers in steps:
                getattr(self, name)(*numbers)
                if self.broken:
                    return self.broken
            self.finish()
            return self.broken
        finally:
            self.close()


def make_history(seed: int) -> list[Step]:
    """The steps of history number `seed`: always the same ones."""
    rng = random.Random(seed)

    def payment(name: str) -> Step:
        payer = rng.choices(range(len(PAYERS)), [10, 1, 2, 2])[0]
        return name, rng.randrange(2), payer, rng.choices([100, 200], [9, 1])[0]

    makers: list[Callable[[], Step]] = [
        lambda: payment("pay"),
        lambda: payment("start"),
        lambda: ("go", rng.randrange(4)),
        lambda: ("wait", rng.choice([0.7, 6.1, 31, 31, 3601, 3601])),
    ]
    weights = [3.0, 3.0, 6.0, 2.0]
    faults: list[Callable[[], Step]] = [
        lambda: ("cancel", rng.randrange(4)),
        lambda: ("drop", rng.randrange(4)),
        lambda: ("decline", rng.randrange(4)),
        lambda: ("kill", rng.randrange(2)),
        lambda: ("freeze", rng.randrange(2), rng.choice([6.1, 31, 31, 31])),
        lambda: ("jump", rng.randrange(2), rng.choice([-3700, -5, 5, 3700])),
        lambda: ("flush",),
    ]
    # Each history gets only some kinds of fault. With all of them in every history, most would
    # end in one of the known exceptions before anything interesting happens.
    for fault in rng.sample(faults, rng.randint(1, 3)):
        makers.append(fault)
        weights.append(2.0)
    steps = [make() for make in rng.choices(makers, weights, k=rng.randint(3, 14))]
    if apart := rng.choice([-5, 0, 5]):  # the clocks of two computers are never quite equal
        steps.insert(0, ("jump", 1, apart))
    return steps


def shorten(steps: list[Step], fails: Callable[[list[Step]], bool]) -> list[Step]:
    """Drop steps while the history still fails, until no step can be dropped.

    ("go", 2) means the third waiting call, which is another one when an earlier step is gone.
    So a step is also dropped together with a new number in one of the others.
    """

    def shorter() -> Iterator[list[Step]]:
        rests = [steps[:at] + steps[at + 1 :] for at in range(len(steps))]
        yield from rests
        for rest in rests:
            for at, (name, *_) in enumerate(rest):
                if name in ("go", "drop", "cancel"):
                    yield from ([*rest[:at], (name, n), *rest[at + 1 :]] for n in range(3))

    while found := next((history for history in shorter() if fails(history)), None):
        steps = found
    return steps


@dataclass
class Failure:
    seed: int
    steps: list[Step]
    log: list[str]
    promise: str

    def __str__(self) -> str:
        lines = [f"seed {self.seed}: {self.promise}", f"shortest history: {self.steps}"]
        return "\n".join(lines + ["  " + line for line in self.log])


def search(
    first: int, count: int, new_world: Callable[[], World], tally: Counter[str] | None = None
) -> Failure | None:
    """Play the histories first .. first+count-1. Return the first failure, made short."""
    for seed in range(first, first + count):
        steps, world = make_history(seed), new_world()
        broken = world.play(steps)
        if tally is not None:
            tally.update(world.tally)
        if broken:
            steps = shorten(steps, lambda s: bool(new_world().play(s)))
            last = new_world()
            promise = last.play(steps)
            return Failure(seed, steps, last.log, promise)
    return None


def connect(url: str) -> "Redis":
    return Redis.from_url(url, decode_responses=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Look for a history that breaks a promise.")
    parser.add_argument("--backend", choices=["memory", "redis"], default="memory")
    parser.add_argument("--first", type=int, default=0, help="seed of the first history")
    parser.add_argument("--count", type=int, default=20_000, help="number of histories")
    args = parser.parse_args()
    url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    redis = connect(url) if args.backend == "redis" else None
    began = time.perf_counter()
    tally: Counter[str] = Counter()
    failure = search(args.first, args.count, lambda: World(redis), tally)
    took = time.perf_counter() - began
    if failure:
        print(failure)
        return 1
    last = args.first + args.count - 1
    print(
        f"{args.backend}: {args.count} histories, seeds {args.first} to {last}: no promise broken"
    )
    for what, times in tally.most_common():
        print(f"{times:>9} {what}")
    print(f"{took:.1f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
