import asyncio

from miniredis.expiry import active_expire_cycle, active_expire_loop, expire_if_needed
from miniredis.storage import Keyspace


def fill(ks, clock, live, expired):
    for i in range(live):
        ks.set(b"live:%d" % i, b"v")
        ks.set_expire(b"live:%d" % i, clock() + 60_000)
    for i in range(expired):
        ks.set(b"dead:%d" % i, b"v")
        ks.set_expire(b"dead:%d" % i, clock() + 10)
    for i in range(10):
        ks.set(b"forever:%d" % i, b"v")  # no TTL: never sampled
    clock.advance(10)


def test_lazy_expiry(clock):
    ks = Keyspace(clock)
    ks.set(b"k", b"v")
    ks.set_expire(b"k", clock() + 5)
    assert expire_if_needed(ks, b"k") is False
    clock.advance(5)
    assert expire_if_needed(ks, b"k") is True
    assert len(ks) == 0 and len(ks.expires) == 0
    assert expire_if_needed(ks, b"k") is False


def test_cycle_removes_all_expired_keys(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=0, expired=500)
    stats = active_expire_cycle(ks)
    assert stats.expired == 500
    assert len(ks) == 10  # only keys without TTL remain
    assert len(ks.expires) == 0


def test_cycle_stops_when_few_keys_are_expired(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=1000, expired=0)
    stats = active_expire_cycle(ks)
    assert stats.rounds == 1
    assert stats.sampled == 20
    assert stats.expired == 0


def test_cycle_repeats_while_more_than_25_percent_expired(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=100, expired=900)
    stats = active_expire_cycle(ks)
    assert stats.rounds > 1
    # It keeps going until a round finds <= 25% expired keys.
    remaining_dead = sum(1 for key in ks.expires.sample(10_000) if key.startswith(b"dead"))
    assert remaining_dead < 900
    assert stats.expired == 900 - remaining_dead
    assert len([k for k in ks.expires.sample(10_000) if k.startswith(b"live")]) == 100


def test_cycle_respects_time_limit(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=0, expired=10_000)
    ticks = iter(range(1000))

    def fake_timer():
        # Each call is 10 ms later: the 25 ms limit is hit after a few rounds.
        return next(ticks) * 0.010

    stats = active_expire_cycle(ks, timer=fake_timer)
    assert stats.timed_out
    assert stats.rounds == 3
    assert stats.expired == 60
    assert len(ks.expires) == 10_000 - 60


def test_cycle_real_time_budget(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=0, expired=200_000)
    import time

    start = time.perf_counter()
    stats = active_expire_cycle(ks)
    elapsed = time.perf_counter() - start
    assert stats.timed_out
    assert elapsed < 0.025 + 0.050  # limit plus generous slack for one round
    assert stats.expired < 200_000


def test_cycle_does_nothing_while_loading(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=0, expired=50)
    ks.loading = True
    assert active_expire_cycle(ks).expired == 0
    assert len(ks.expires) == 50


def test_background_loop_expires_untouched_keys(clock):
    ks = Keyspace(clock)
    fill(ks, clock, live=5, expired=300)

    async def run():
        task = asyncio.ensure_future(active_expire_loop(ks, interval=0.01))
        for _ in range(100):
            await asyncio.sleep(0.01)
            if len(ks.expires) == 5:
                break
        task.cancel()

    asyncio.run(run())
    assert len(ks.expires) == 5
    assert len(ks) == 15
