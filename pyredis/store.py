"""Keyspace with lazy + active TTL expiry, supporting strings, lists and hashes."""
from __future__ import annotations

import heapq
import random
import time
from collections import deque
from typing import Any, Callable


class WrongTypeError(Exception):
    pass


class Store:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._data: dict[bytes, Any] = {}
        self._expires: dict[bytes, float] = {}
        self._heap: list[tuple[float, bytes]] = []
        self._clock = clock

    # ---- expiry -------------------------------------------------------
    def _expired(self, key: bytes) -> bool:
        deadline = self._expires.get(key)
        if deadline is not None and deadline <= self._clock():
            self._data.pop(key, None)
            self._expires.pop(key, None)
            return True
        return False

    def set_expiry(self, key: bytes, seconds: float) -> bool:
        if not self.exists(key):
            return False
        deadline = self._clock() + seconds
        self._expires[key] = deadline
        heapq.heappush(self._heap, (deadline, key))
        return True

    def persist(self, key: bytes) -> bool:
        return self._expires.pop(key, None) is not None

    def ttl(self, key: bytes) -> int:
        if not self.exists(key):
            return -2
        deadline = self._expires.get(key)
        if deadline is None:
            return -1
        return max(0, round(deadline - self._clock()))

    def sweep(self, budget: int = 100) -> int:
        """Active expiry: drop up to `budget` overdue keys. Returns count removed."""
        removed = 0
        now = self._clock()
        while self._heap and removed < budget and self._heap[0][0] <= now:
            deadline, key = heapq.heappop(self._heap)
            if self._expires.get(key) == deadline:  # skip stale heap entries
                self._data.pop(key, None)
                del self._expires[key]
                removed += 1
        return removed

    # ---- generic ------------------------------------------------------
    def exists(self, key: bytes) -> bool:
        return key in self._data and not self._expired(key)

    def delete(self, key: bytes) -> bool:
        self._expires.pop(key, None)
        return self._data.pop(key, None) is not None

    def keys(self) -> list[bytes]:
        return [k for k in list(self._data) if not self._expired(k)]

    def random_key(self) -> bytes | None:
        keys = self.keys()
        return random.choice(keys) if keys else None

    def type_of(self, key: bytes) -> str:
        if not self.exists(key):
            return "none"
        v = self._data[key]
        return {bytes: "string", deque: "list", dict: "hash"}[type(v)]

    def flush(self) -> None:
        self._data.clear()
        self._expires.clear()
        self._heap.clear()

    def __len__(self) -> int:
        return len(self.keys())

    def _get_typed(self, key: bytes, kind: type, create: bool):
        if not self.exists(key):
            if not create:
                return None
            self._data[key] = kind()
        v = self._data[key]
        if not isinstance(v, kind):
            raise WrongTypeError()
        return v

    # ---- strings ------------------------------------------------------
    def get(self, key: bytes) -> bytes | None:
        return self._get_typed(key, bytes, create=False)

    def set(self, key: bytes, value: bytes) -> None:
        self._data[key] = value
        self._expires.pop(key, None)

    def incrby(self, key: bytes, delta: int) -> int:
        cur = self.get(key)
        try:
            n = int(cur) if cur is not None else 0
        except ValueError:
            raise ValueError("value is not an integer or out of range")
        n += delta
        ttl = self._expires.get(key)
        self._data[key] = str(n).encode()
        if ttl is not None:
            self._expires[key] = ttl
        return n

    # ---- lists --------------------------------------------------------
    def lpush(self, key: bytes, *values: bytes) -> int:
        lst = self._get_typed(key, deque, create=True)
        for v in values:
            lst.appendleft(v)
        return len(lst)

    def rpush(self, key: bytes, *values: bytes) -> int:
        lst = self._get_typed(key, deque, create=True)
        lst.extend(values)
        return len(lst)

    def _pop(self, key: bytes, left: bool) -> bytes | None:
        lst = self._get_typed(key, deque, create=False)
        if not lst:
            return None
        v = lst.popleft() if left else lst.pop()
        if not lst:
            self.delete(key)
        return v

    def lpop(self, key: bytes) -> bytes | None:
        return self._pop(key, left=True)

    def rpop(self, key: bytes) -> bytes | None:
        return self._pop(key, left=False)

    def lrange(self, key: bytes, start: int, stop: int) -> list[bytes]:
        lst = self._get_typed(key, deque, create=False)
        if not lst:
            return []
        n = len(lst)
        if start < 0:
            start = max(0, n + start)
        if stop < 0:
            stop = n + stop
        stop = min(stop, n - 1)
        if start > stop:
            return []
        return list(lst)[start:stop + 1]

    def llen(self, key: bytes) -> int:
        lst = self._get_typed(key, deque, create=False)
        return len(lst) if lst else 0

    # ---- hashes -------------------------------------------------------
    def hset(self, key: bytes, pairs: list[tuple[bytes, bytes]]) -> int:
        h = self._get_typed(key, dict, create=True)
        added = sum(1 for f, _ in pairs if f not in h)
        for f, v in pairs:
            h[f] = v
        return added

    def hget(self, key: bytes, field: bytes) -> bytes | None:
        h = self._get_typed(key, dict, create=False)
        return h.get(field) if h else None

    def hdel(self, key: bytes, *fields: bytes) -> int:
        h = self._get_typed(key, dict, create=False)
        if not h:
            return 0
        n = sum(1 for f in fields if h.pop(f, None) is not None)
        if not h:
            self.delete(key)
        return n

    def hgetall(self, key: bytes) -> list[bytes]:
        h = self._get_typed(key, dict, create=False) or {}
        out: list[bytes] = []
        for f, v in h.items():
            out += [f, v]
        return out
