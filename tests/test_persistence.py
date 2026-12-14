import asyncio
import logging
import os

import pytest

from miniredis import persistence
from miniredis.commands import CommandProcessor
from miniredis.persistence import AOFError, AppendOnlyFile, load_aof
from miniredis.protocol import OK, encode_command
from miniredis.storage import Keyspace


def run(processor, *args):
    return processor.execute([a if isinstance(a, bytes) else str(a).encode() for a in args])


def write_session(path, clock, commands, fsync="always"):
    aof = AppendOnlyFile(str(path), fsync)
    processor = CommandProcessor(Keyspace(clock), aof)
    replies = [run(processor, *cmd) for cmd in commands]
    aof.close()
    return replies


def restart(path, clock):
    processor = CommandProcessor(Keyspace(clock))
    result = load_aof(str(path), processor)
    return processor, result


@pytest.fixture
def aof_path(tmp_path):
    return tmp_path / "appendonly.aof"


def test_only_successful_writes_are_logged_in_resp(aof_path, clock):
    write_session(
        aof_path,
        clock,
        [
            ["SET", "a", "1"],
            ["GET", "a"],
            ["SET", "a", "2", "NX"],  # not applied
            ["INCR", "a"],
            ["DEL", "nope"],
            ["LPUSH", "a", "x"],  # WRONGTYPE
            ["RPUSH", "l", "x", "y"],
        ],
    )
    assert aof_path.read_bytes() == (
        encode_command([b"SET", b"a", b"1"])
        + encode_command([b"INCR", b"a"])
        + encode_command([b"RPUSH", b"l", b"x", b"y"])
    )


def test_relative_expiry_is_logged_as_absolute(aof_path, clock):
    t = clock()
    write_session(aof_path, clock, [["SET", "k", "v", "EX", "10"], ["EXPIRE", "k", "-1"]])
    assert aof_path.read_bytes() == (
        encode_command([b"SET", b"k", b"v"])
        + encode_command([b"PEXPIREAT", b"k", str(t + 10_000).encode()])
        + encode_command([b"DEL", b"k"])
    )


def test_replay_restores_dataset(aof_path, clock):
    write_session(
        aof_path,
        clock,
        [
            ["SET", "name", "Zübeyir"],
            ["SET", b"bin", bytes(range(256))],
            ["RPUSH", "l", "a", "b", "c"],
            ["LPOP", "l"],
            ["MSET", "x", "1", "y", "2"],
            ["INCRBY", "x", "41"],
            ["APPEND", "y", "!"],
            ["DEL", "y"],
            ["SET", "gone", "1"],
            ["FLUSHDB"],
            ["SET", "after", "flush"],
            ["RPUSH", "l2", "a"],
            ["RPOP", "l2"],
        ],
    )
    # FLUSHDB wiped everything logged before it
    processor, result = restart(aof_path, clock)
    assert result.commands == 13
    assert run(processor, "KEYS", "*") == [b"after"]

    second = aof_path.with_name("second.aof")
    write_session(
        second,
        clock,
        [
            ["SET", "name", "Zübeyir"],
            ["SET", b"bin", bytes(range(256))],
            ["RPUSH", "l", "a", "b", "c"],
            ["LPOP", "l"],
        ],
    )
    processor, _ = restart(second, clock)
    assert run(processor, "GET", "name").decode() == "Zübeyir"
    assert run(processor, "GET", b"bin") == bytes(range(256))
    assert run(processor, "LRANGE", "l", "0", "-1") == [b"b", b"c"]


def test_restart_with_ttls(aof_path, clock):
    write_session(
        aof_path,
        clock,
        [
            ["SET", "short", "v", "PX", "500"],
            ["SET", "long", "v", "EX", "100"],
            ["SET", "plain", "v"],
            ["RPUSH", "list", "a"],
            ["EXPIRE", "list", "50"],
            ["SET", "persisted", "v", "EX", "1"],
            ["PERSIST", "persisted"],
        ],
    )
    clock.advance(10_000)  # restart 10 s later
    processor, _ = restart(aof_path, clock)
    assert run(processor, "EXISTS", "short") == 0  # already expired: stays deleted
    assert len(processor.db) == 4  # purged right after loading, not just hidden
    assert run(processor, "TTL", "long") == 90
    assert run(processor, "TTL", "list") == 40
    assert run(processor, "TTL", "plain") == -1
    assert run(processor, "TTL", "persisted") == -1
    clock.advance(40_000)
    assert run(processor, "LLEN", "list") == 0


def test_replay_applies_log_to_the_state_it_was_written_against(aof_path, clock):
    # INCR ran while the key was still alive. Replaying it after the TTL passed
    # must not resurrect the key as "1" without TTL.
    write_session(aof_path, clock, [["SET", "n", "5", "PX", "1000"], ["INCR", "n"]])
    clock.advance(5_000)
    processor, _ = restart(aof_path, clock)
    assert run(processor, "GET", "n") is None
    assert len(processor.db) == 0


def test_expire_in_past_during_replay_keeps_order(aof_path, clock):
    write_session(
        aof_path,
        clock,
        [["SET", "k", "old", "PX", "100"]],
    )
    clock.advance(200)
    # The key expired; a new value written later must survive the replay.
    write_session(aof_path, clock, [["SET", "k", "new"]])
    processor, _ = restart(aof_path, clock)
    assert run(processor, "GET", "k") == b"new"
    assert run(processor, "TTL", "k") == -1


def test_truncated_last_command_is_ignored_and_cut(aof_path, clock, caplog):
    write_session(aof_path, clock, [["SET", "a", "1"], ["SET", "b", "2"]])
    good_size = aof_path.stat().st_size
    with open(aof_path, "ab") as f:
        f.write(encode_command([b"SET", b"c", b"3"])[:-5])
    with caplog.at_level(logging.WARNING):
        processor, result = restart(aof_path, clock)
    assert result.truncated and result.commands == 2
    assert "incomplete command" in caplog.text
    assert run(processor, "MGET", "a", "b", "c") == [b"1", b"2", None]
    assert aof_path.stat().st_size == good_size

    # New writes after the cut are readable on the next restart.
    write_session(aof_path, clock, [["SET", "d", "4"]])
    processor, result = restart(aof_path, clock)
    assert not result.truncated
    assert run(processor, "MGET", "a", "b", "c", "d") == [b"1", b"2", None, b"4"]


def test_corrupt_aof_raises(aof_path, clock):
    aof_path.write_bytes(encode_command([b"SET", b"a", b"1"]) + b"garbage\r\n")
    with pytest.raises(AOFError, match="bad file format"):
        restart(aof_path, clock)


def test_unknown_command_in_aof_raises(aof_path, clock):
    aof_path.write_bytes(encode_command([b"NOSUCHCMD", b"a"]))
    with pytest.raises(AOFError, match="unknown command"):
        restart(aof_path, clock)


def test_missing_file_loads_nothing(aof_path, clock):
    processor, result = restart(aof_path, clock)
    assert result.commands == 0 and len(processor.db) == 0


def test_replay_does_not_log_again(aof_path, clock):
    write_session(aof_path, clock, [["SET", "a", "1"]])
    aof = AppendOnlyFile(str(aof_path))
    try:
        with pytest.raises(ValueError):
            load_aof(str(aof_path), CommandProcessor(Keyspace(clock), aof))
    finally:
        aof.close()


def count_fsyncs(monkeypatch):
    calls = []
    real = os.fsync

    def fake(fd):
        calls.append(fd)
        real(fd)

    monkeypatch.setattr(persistence.os, "fsync", fake)
    return calls


def test_fsync_always(aof_path, clock, monkeypatch):
    calls = count_fsyncs(monkeypatch)
    aof = AppendOnlyFile(str(aof_path), "always")
    processor = CommandProcessor(Keyspace(clock), aof)
    for i in range(5):
        run(processor, "SET", f"k{i}", "v")
    assert len(calls) == 5
    aof.close()


def test_fsync_no_writes_to_os_without_fsync(aof_path, clock, monkeypatch):
    calls = count_fsyncs(monkeypatch)
    aof = AppendOnlyFile(str(aof_path), "no")
    processor = CommandProcessor(Keyspace(clock), aof)
    run(processor, "SET", "k", "v")
    assert calls == []
    # Already handed to the OS: another reader sees it before close().
    assert aof_path.read_bytes() == encode_command([b"SET", b"k", b"v"])
    aof.close()
    aof.close()  # idempotent


def test_fsync_everysec_background_task(aof_path, clock, monkeypatch):
    calls = count_fsyncs(monkeypatch)

    async def scenario():
        aof = AppendOnlyFile(str(aof_path), "everysec")
        aof.start()
        processor = CommandProcessor(Keyspace(clock), aof)
        run(processor, "SET", "k", "v")
        assert calls == []
        await asyncio.sleep(1.3)
        assert len(calls) == 1
        await asyncio.sleep(1.0)
        assert len(calls) == 1  # nothing new written: no extra fsync
        aof.close()

    asyncio.run(scenario())


def test_invalid_policy(aof_path):
    with pytest.raises(ValueError):
        AppendOnlyFile(str(aof_path), "sometimes")


def test_ok_reply_unchanged_by_aof(aof_path, clock):
    assert write_session(aof_path, clock, [["SET", "a", "1"]]) == [OK]
