"""The keyspace: a dict of binary-safe keys to values plus per-key expiry.

Value types:

* string -> ``bytes``
* list   -> ``collections.deque`` of ``bytes``

Expiry times are absolute Unix times in milliseconds. Every read path runs
lazy expiry first, so commands never see a key whose TTL has passed.
"""

from __future__ import annotations

import random
import time
from collections import deque
from typing import Callable, Iterator, Union

from .expiry import expire_if_needed
from .glob import glob_match

__all__ = ["Keyspace", "ExpireTable", "Value", "now_ms", "type_name"]

Value = Union[bytes, deque]


def now_ms() -> int:
    """Current Unix time in milliseconds."""
    return time.time_ns() // 1_000_000


def type_name(value: Value) -> str:
    return "string" if isinstance(value, bytes) else "list"


class ExpireTable:
    """Maps key -> absolute expiry time (ms).

    Besides the dict it keeps a list of the keys so that a random sample can be
    drawn in O(sample size), which active expiry needs. Removal swaps the last
    list element into the freed slot, so every operation is O(1).
    """

    __slots__ = ("_when", "_keys", "_pos")

    def __init__(self) -> None:
        self._when: dict[bytes, int] = {}
        self._keys: list[bytes] = []
        self._pos: dict[bytes, int] = {}

    def __len__(self) -> int:
        return len(self._when)

    def __contains__(self, key: object) -> bool:
        return key in self._when

    def get(self, key: bytes) -> int | None:
        return self._when.get(key)

    def set(self, key: bytes, when: int) -> None:
        if key not in self._when:
            self._pos[key] = len(self._keys)
            self._keys.append(key)
        self._when[key] = when

    def discard(self, key: bytes) -> bool:
        if key not in self._when:
            return False
        del self._when[key]
        index = self._pos.pop(key)
        last = self._keys.pop()
        if index < len(self._keys):
            self._keys[index] = last
            self._pos[last] = index
        return True

    def sample(self, count: int) -> list[bytes]:
        """Up to ``count`` distinct random keys that have a TTL."""
        if count >= len(self._keys):
            return list(self._keys)
        return random.sample(self._keys, count)

    def items(self) -> Iterator[tuple[bytes, int]]:
        return iter(list(self._when.items()))

    def clear(self) -> None:
        self._when.clear()
        self._keys.clear()
        self._pos.clear()


class Keyspace:
    """A single database (Redis DB 0)."""

    def __init__(self, clock: Callable[[], int] | None = None) -> None:
        self._data: dict[bytes, Value] = {}
        self.expires = ExpireTable()
        self._clock = clock or now_ms
        self.loading = False  # True while the AOF is being replayed
        self.expired_keys = 0  # total keys removed by lazy or active expiry

    # -- time -------------------------------------------------------------

    def now(self) -> int:
        return self._clock()

    # -- raw access (no expiry check) ----------------------------------------

    def remove(self, key: bytes) -> bool:
        """Delete a key and its TTL without checking expiry."""
        self.expires.discard(key)
        return self._data.pop(key, None) is not None

    # -- key access, always with lazy expiry -----------------------------------

    def get(self, key: bytes) -> Value | None:
        expire_if_needed(self, key)
        return self._data.get(key)

    def exists(self, key: bytes) -> bool:
        expire_if_needed(self, key)
        return key in self._data

    def set(self, key: bytes, value: Value, keep_ttl: bool = False) -> None:
        """Store a value. Unless ``keep_ttl`` is set, any existing TTL is removed."""
        if keep_ttl:
            expire_if_needed(self, key)
        else:
            self.expires.discard(key)
        self._data[key] = value

    def delete(self, key: bytes) -> bool:
        expire_if_needed(self, key)
        return self.remove(key)

    def type_of(self, key: bytes) -> str:
        value = self.get(key)
        return "none" if value is None else type_name(value)

    def keys(self, pattern: bytes) -> list[bytes]:
        result = []
        for key in list(self._data):
            if glob_match(pattern, key) and not expire_if_needed(self, key):
                result.append(key)
        return result

    def size(self) -> int:
        self.purge_expired()
        return len(self._data)

    def flush(self) -> None:
        self._data.clear()
        self.expires.clear()

    # -- lists --------------------------------------------------------------

    def delete_if_empty(self, key: bytes, value: Value) -> None:
        """Redis never keeps empty lists: remove the key once it is empty."""
        if not value:
            self.remove(key)

    # -- expiry -------------------------------------------------------------

    def get_expire(self, key: bytes) -> int | None:
        """Absolute expiry (ms) of an existing key, or None if it has no TTL."""
        expire_if_needed(self, key)
        return self.expires.get(key)

    def set_expire(self, key: bytes, when_ms: int) -> None:
        """Set the absolute expiry of an existing key."""
        if key not in self._data:
            raise KeyError(key)
        self.expires.set(key, when_ms)

    def persist(self, key: bytes) -> bool:
        expire_if_needed(self, key)
        return self.expires.discard(key)

    def purge_expired(self) -> int:
        """Delete every key whose TTL has passed (O(keys with a TTL))."""
        if self.loading:
            return 0
        now = self.now()
        removed = 0
        for key, when in self.expires.items():
            if when <= now:
                self.remove(key)
                removed += 1
        self.expired_keys += removed
        return removed

    def __len__(self) -> int:
        """Raw number of stored keys, including expired ones not yet removed."""
        return len(self._data)
