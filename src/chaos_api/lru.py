"""Size-bounded dict so per-visitor state can't grow without limit."""

from __future__ import annotations

from collections import OrderedDict
from typing import Callable, Generic, Iterator, TypeVar

K = TypeVar("K")
V = TypeVar("V")


class BoundedStore(Generic[K, V]):
    def __init__(self, max_size: int) -> None:
        self._data: OrderedDict[K, V] = OrderedDict()
        self._max = max_size

    def get_or_create(self, key: K, factory: Callable[[], V]) -> V:
        if key in self._data:
            self._data.move_to_end(key)
            return self._data[key]
        value = factory()
        self._data[key] = value
        while len(self._data) > self._max:
            self._data.popitem(last=False)
        return value

    def get(self, key: K) -> V | None:
        value = self._data.get(key)
        if value is not None:
            self._data.move_to_end(key)
        return value

    def set(self, key: K, value: V) -> None:
        self._data[key] = value
        self._data.move_to_end(key)
        while len(self._data) > self._max:
            self._data.popitem(last=False)

    def pop(self, key: K) -> V | None:
        return self._data.pop(key, None)

    def values(self) -> Iterator[V]:
        return iter(list(self._data.values()))

    def __len__(self) -> int:
        return len(self._data)
