from collections import deque

from miniredis.storage import ExpireTable, Keyspace


def test_set_get_binary_keys_and_values():
    ks = Keyspace()
    ks.set(b"\x00k\xff", b"\r\nvalue\x00")
    assert ks.get(b"\x00k\xff") == b"\r\nvalue\x00"
    assert ks.get(b"missing") is None


def test_type_of():
    ks = Keyspace()
    ks.set(b"s", b"x")
    ks.set(b"l", deque([b"a"]))
    assert ks.type_of(b"s") == "string"
    assert ks.type_of(b"l") == "list"
    assert ks.type_of(b"nope") == "none"


def test_set_removes_ttl_unless_kept(clock):
    ks = Keyspace(clock)
    ks.set(b"k", b"v")
    ks.set_expire(b"k", clock() + 1000)
    ks.set(b"k", b"v2", keep_ttl=True)
    assert ks.get_expire(b"k") == clock() + 1000
    ks.set(b"k", b"v3")
    assert ks.get_expire(b"k") is None


def test_expired_key_is_invisible_everywhere(clock):
    ks = Keyspace(clock)
    ks.set(b"k", b"v")
    ks.set(b"other", b"v")
    ks.set_expire(b"k", clock() + 100)
    clock.advance(100)  # expiry time reached: the key is gone
    assert ks.get(b"k") is None
    ks.set(b"k", b"v")
    ks.set_expire(b"k", clock() + 100)
    clock.advance(100)
    assert not ks.exists(b"k")
    for check in (
        lambda: ks.type_of(b"k") == "none",
        lambda: ks.keys(b"*") == [b"other"],
        lambda: ks.size() == 1,
        lambda: ks.get_expire(b"k") is None,
        lambda: ks.delete(b"k") is False,
    ):
        ks.set(b"k", b"v")
        ks.set_expire(b"k", clock() + 1)
        clock.advance(1)
        assert check()
    assert ks.expired_keys >= 7


def test_loading_disables_expiry(clock):
    ks = Keyspace(clock)
    ks.set(b"k", b"v")
    ks.set_expire(b"k", clock() - 1)
    ks.loading = True
    assert ks.get(b"k") == b"v"
    assert ks.purge_expired() == 0
    ks.loading = False
    assert ks.purge_expired() == 1
    assert ks.get(b"k") is None


def test_flush_and_delete():
    ks = Keyspace()
    ks.set(b"a", b"1")
    ks.set(b"b", b"2")
    ks.set_expire(b"b", 10**15)
    assert ks.delete(b"a") is True
    assert ks.delete(b"a") is False
    ks.flush()
    assert ks.size() == 0
    assert len(ks.expires) == 0


def test_delete_if_empty():
    ks = Keyspace()
    lst = deque([b"x"])
    ks.set(b"l", lst)
    lst.pop()
    ks.delete_if_empty(b"l", lst)
    assert not ks.exists(b"l")


def test_expire_table_swap_remove():
    table = ExpireTable()
    for i in range(10):
        table.set(b"k%d" % i, i)
    table.set(b"k3", 33)  # update keeps a single entry
    assert len(table) == 10
    assert table.discard(b"k0")
    assert table.discard(b"k9")
    assert not table.discard(b"k9")
    assert len(table) == 8
    assert sorted(table.sample(100)) == sorted(b"k%d" % i for i in range(1, 9))
    sample = table.sample(3)
    assert len(sample) == 3 and len(set(sample)) == 3
    assert table.get(b"k3") == 33
    for key in list(table.sample(100)):
        table.discard(key)
    assert len(table) == 0 and table.sample(5) == []
