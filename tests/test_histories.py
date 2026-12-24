"""Random histories of payments and faults never break a promise of docs/PROMISES.md.

Seeds 0, 1, 2, ... always give the same histories, so a failure here fails again anywhere:

    uv run python tests/histories.py --backend redis --first SEED --count 1
"""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

import pytest
from redis import Redis

from chaos_api import idempotency, redis_state

from conftest import REDIS_URL
from histories import Step, World, connect, make_history, search, shorten

HISTORIES = 5_000


@pytest.fixture
def redis(backend: str) -> Iterator[Redis | None]:
    if backend == "memory":
        yield None
        return
    client = connect(REDIS_URL)
    yield client
    client.close()


@pytest.mark.parametrize("provider_answers", [True, False], ids=["slow-answer", "like-main.py"])
def test_random_histories_keep_every_promise(redis: Redis | None, provider_answers: bool) -> None:
    failure = search(0, HISTORIES, lambda: World(redis, provider_answers=provider_answers))
    assert failure is None, f"\n{failure}"


@dataclass(frozen=True)
class Fault:
    """A line of today's code and what stood there while the fault was in."""

    module: ModuleType
    today: str
    before: str
    provider_answers: bool = True


FAULTS = {
    # Fixed in pull request 17, put back here.
    "save-cancelled-with-the-request": Fault(
        redis_state,
        "return await asyncio.shield(charge), False",
        "return await charge, False",
        provider_answers=False,
    ),
    "dead-worker-keeps-its-place": Fault(
        redis_state,
        "if redis.call('EXISTS', prefix .. 'idem:' .. m) == 0 then",
        "if false then",
    ),
    # Found by the histories.
    "charge-cancelled-with-the-request": Fault(
        idempotency, "return await asyncio.shield(charge), False", "return await charge, False"
    ),
    "save-refused-after-the-lease": Fault(
        redis_state,
        "if raw and cjson.decode(raw).owner ~= owner then return 0 end",
        "if not raw or cjson.decode(raw).owner ~= owner then return 0 end",
    ),
    "charge-on-a-late-claim": Fault(
        redis_state, "if loop.time() - asked_at < self._step_limit_s:", "if True:"
    ),
    "old-index-entry-deletes-a-claim": Fault(
        redis_state, "redis.call('ZREM', prefix .. 'idem:done', member)  -- an old entry", ""
    ),
    # Found by reading.
    "lost-key-is-not-reported": Fault(redis_state, "if not saved:", "if False:"),
}


def with_fault(fault: Fault) -> ModuleType:
    """A second copy of the module that has the fault. The real one stays as it is."""
    assert fault.module.__file__
    source = Path(fault.module.__file__).read_text(encoding="utf-8")
    assert source.count(fault.today) == 1, "the fixed line has changed: update FAULTS"
    broken = ModuleType(fault.module.__name__)
    broken.__package__ = fault.module.__package__
    exec(compile(source.replace(fault.today, fault.before), "with_fault", "exec"), broken.__dict__)
    for error in ("KeyReused", "TooManyKeys"):  # callers catch the real ones
        setattr(broken, error, getattr(idempotency, error))
    return broken


@pytest.mark.parametrize("name", FAULTS)
def test_the_histories_find_a_fault_that_is_put_back(
    name: str, redis: Redis | None, capsys: pytest.CaptureFixture[str]
) -> None:
    fault = FAULTS[name]
    if (fault.module is redis_state) != (redis is not None):
        pytest.skip("this fault is in the other store")
    broken = with_fault(fault)

    def world() -> World:
        if redis is None:
            return World(None, memory_code=broken, provider_answers=fault.provider_answers)
        return World(redis, redis_code=broken, provider_answers=fault.provider_answers)

    failure = search(0, 4 * HISTORIES, world)
    assert failure is not None
    with capsys.disabled():
        print(f"\n{name}: found after {failure.seed + 1} histories, {len(failure.steps)} steps")
    # The same steps are harmless without the fault.
    assert World(redis, provider_answers=fault.provider_answers).play(failure.steps) == ""


def test_a_seed_always_gives_the_same_history() -> None:
    assert make_history(17) == make_history(17) != make_history(18)
    logs: list[list[str]] = []
    for _ in range(2):
        world = World(None)
        world.play(make_history(17))
        logs.append(world.log)
    assert logs[0] == logs[1]


def test_a_failure_is_cut_down_to_the_steps_that_matter() -> None:
    steps: list[Step] = [("go", n) for n in range(20)]
    short = shorten(steps, lambda s: ("go", 3) in s and ("go", 11) in s)
    assert short == [("go", 3), ("go", 11)]
