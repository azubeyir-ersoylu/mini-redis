"""Key expiry, done the same two ways as Redis.

Lazy expiry
    Every key access goes through ``expire_if_needed`` first, so an expired key
    is deleted the moment anyone looks at it and is never visible.

Active expiry
    Keys that are never touched again would stay in memory forever with lazy
    expiry alone. So every 100 ms ``active_expire_cycle`` samples up to 20
    random keys that have a TTL and deletes the expired ones. If more than 25%
    of the sample was expired, there are probably many more, so it samples
    again. A cycle stops after 25 ms at the latest, so the event loop (and
    every client) is never blocked for long.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from .storage import Keyspace

__all__ = [
    "expire_if_needed",
    "active_expire_cycle",
    "active_expire_loop",
    "CycleStats",
    "CYCLE_INTERVAL",
    "CYCLE_TIME_LIMIT",
    "SAMPLE_SIZE",
    "REPEAT_THRESHOLD",
]

log = logging.getLogger(__name__)

CYCLE_INTERVAL = 0.100  # seconds between active expiry cycles
CYCLE_TIME_LIMIT = 0.025  # max seconds one cycle may run
SAMPLE_SIZE = 20  # keys sampled per round
REPEAT_THRESHOLD = 0.25  # sample again while more than this share was expired


def expire_if_needed(ks: Keyspace, key: bytes) -> bool:
    """Delete ``key`` if its TTL has passed. Returns True if it was deleted.

    While the AOF is being replayed (``ks.loading``) nothing is deleted: the
    log must be applied to the same state it was written against. Expired keys
    are purged once loading has finished.
    """
    when = ks.expires.get(key)
    if when is None or when > ks.now() or ks.loading:
        return False
    ks.remove(key)
    ks.expired_keys += 1
    return True


@dataclass
class CycleStats:
    rounds: int = 0
    sampled: int = 0
    expired: int = 0
    timed_out: bool = False


def active_expire_cycle(
    ks: Keyspace,
    *,
    sample_size: int = SAMPLE_SIZE,
    threshold: float = REPEAT_THRESHOLD,
    time_limit: float = CYCLE_TIME_LIMIT,
    timer: Callable[[], float] = time.perf_counter,
) -> CycleStats:
    """Run one active expiry cycle and return what it did."""
    stats = CycleStats()
    if ks.loading:
        return stats
    deadline = timer() + time_limit
    while len(ks.expires):
        sample = ks.expires.sample(sample_size)
        now = ks.now()
        expired = 0
        for key in sample:
            when = ks.expires.get(key)
            if when is not None and when <= now:
                ks.remove(key)
                expired += 1
        ks.expired_keys += expired
        stats.rounds += 1
        stats.sampled += len(sample)
        stats.expired += expired
        if expired <= len(sample) * threshold:
            break  # few expired keys left; wait for the next cycle
        if timer() >= deadline:
            stats.timed_out = True
            break
    return stats


async def active_expire_loop(ks: Keyspace, interval: float = CYCLE_INTERVAL) -> None:
    """Background task: run ``active_expire_cycle`` every ``interval`` seconds."""
    while True:
        await asyncio.sleep(interval)
        try:
            active_expire_cycle(ks)
        except Exception:  # keep expiring even if one cycle hits a bug
            log.exception("active expiry cycle failed")
