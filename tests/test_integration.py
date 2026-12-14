"""End-to-end tests: the real redis-py client talking to a running server."""

import os
import re
import socket
import struct
import subprocess
import sys
import threading
import time

import pytest
import redis

from conftest import ServerThread

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# struct linger {on, seconds}: two u_short on Windows, two ints elsewhere.
LINGER_RESET = struct.pack("HH", 1, 0) if sys.platform == "win32" else struct.pack("ii", 1, 0)


def raw_conversation(port, payload, read_until_closed=False, timeout=5.0):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(payload)
        if not read_until_closed:
            return sock.recv(65536)
        chunks = []
        while data := sock.recv(65536):
            chunks.append(data)
        return b"".join(chunks)


# ----------------------------------------------------------------- basics


def test_ping_set_get(r):
    assert r.ping() is True
    assert r.set("greeting", "hello") is True
    assert r.get("greeting") == b"hello"
    assert r.get("missing") is None
    assert r.echo("hi") == b"hi"


def test_utf8_and_binary_values(r):
    r.set("name", "Zübeyir")
    assert r.get("name").decode("utf-8") == "Zübeyir"
    blob = bytes(range(256)) * 4
    r.set(b"\x00bin\xff", blob)
    assert r.get(b"\x00bin\xff") == blob


def test_decode_responses(server):
    client = server.client(decode_responses=True)
    client.set("şehir", "İstanbul")
    assert client.get("şehir") == "İstanbul"
    assert client.keys("ş*") == ["şehir"]
    client.close()


def test_string_commands(r):
    assert r.set("k", "1", nx=True) is True
    assert r.set("k", "2", nx=True) is None
    assert r.set("other", "x", xx=True) is None
    assert r.incr("k") == 2
    assert r.incrby("k", 10) == 12
    assert r.decr("k") == 11
    assert r.decrby("k", 20) == -9
    assert r.append("s", "ab") == 2
    assert r.mset({"a": "1", "b": "2"}) is True
    assert r.mget("a", "b", "nope") == [b"1", b"2", None]
    assert r.exists("a", "b", "a") == 3
    assert r.delete("a", "b", "zzz") == 2
    assert r.type("k") == b"string"
    assert sorted(r.keys("*")) == [b"k", b"s"]
    assert r.dbsize() == 2
    assert r.flushdb() is True
    assert r.dbsize() == 0


def test_errors(r):
    r.rpush("list", "a")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.get("list")
    r.set("s", "abc")
    with pytest.raises(redis.ResponseError, match="not an integer or out of range"):
        r.incr("s")
    with pytest.raises(redis.ResponseError, match="unknown command 'NOPE'"):
        r.execute_command("NOPE", "x")
    with pytest.raises(redis.ResponseError, match="wrong number of arguments for 'get'"):
        r.execute_command("GET")
    with pytest.raises(redis.ResponseError, match="syntax error"):
        r.execute_command("SET", "k", "v", "EX")
    with pytest.raises(redis.ResponseError, match="DB index is out of range"):
        r.execute_command("SELECT", "1")
    assert r.ping()  # connection still usable after errors


def test_lists(r):
    assert r.lpush("l", "a", "b", "c") == 3
    assert r.rpush("l", "d") == 4
    assert r.lrange("l", 0, -1) == [b"c", b"b", b"a", b"d"]
    assert r.lrange("l", -2, 100) == [b"a", b"d"]
    assert r.llen("l") == 4
    assert r.lpop("l") == b"c"
    assert r.rpop("l", 2) == [b"d", b"a"]
    assert r.lpop("l", 5) == [b"b"]
    assert r.exists("l") == 0
    assert r.lpop("l") is None
    assert r.lpop("l", 2) is None
    assert r.type("l") == b"none"


def test_expiry(r):
    r.set("short", "v", px=150)
    r.set("long", "v", ex=100)
    assert 0 < r.pttl("short") <= 150
    assert r.ttl("long") == 100
    assert r.ttl("nope") == -2
    r.set("plain", "v")
    assert r.ttl("plain") == -1
    assert r.expire("plain", 50) is True
    assert r.persist("plain") is True
    assert r.ttl("plain") == -1
    assert r.pexpire("plain", 100) is True
    time.sleep(0.3)
    assert r.get("short") is None
    assert r.exists("plain") == 0
    assert r.keys("*") == [b"long"]
    assert r.expire("long", 0) is True
    assert r.exists("long") == 0


def test_active_expiry_removes_untouched_keys(server, r):
    for i in range(200):
        r.set(f"tmp:{i}", "v", px=50)
    r.set("keep", "v")
    deadline = time.time() + 5
    while time.time() < deadline and len(server.server.keyspace) > 1:
        time.sleep(0.05)  # no command touches the keys meanwhile
    assert len(server.server.keyspace) == 1


def test_client_handshake_commands(r, server):
    assert r.client_setname("worker") is True
    assert r.client_getname() == "worker"
    assert r.execute_command("CLIENT", "SETINFO", "LIB-NAME", "test") == b"OK"
    assert r.execute_command("COMMAND") == {}  # redis-py turns the empty array into a dict
    named = server.client(client_name="from-pool")
    assert named.client_getname() == "from-pool"
    named.close()


def _default_client_speaks_resp2():
    """True if ``redis.Redis()`` without ``protocol=2`` can talk to a RESP2-only server.

    redis-py 7 and older default to RESP2. redis-py 8 defaults to RESP3 and
    starts with HELLO 3; from 8.2 on it falls back to RESP2 when the server
    answers "unknown command", 8.0 and 8.1 do not.
    """
    import redis.utils

    if getattr(redis.utils, "DEFAULT_RESP_VERSION", 2) == 2:
        return True
    return hasattr(redis.connection.AbstractConnection, "_fallback_to_resp2")


@pytest.mark.skipif(
    not _default_client_speaks_resp2(),
    reason="this redis-py version needs protocol=2 for RESP2-only servers",
)
def test_default_redis_py_handshake_falls_back_to_resp2(server):
    client = redis.Redis(host="127.0.0.1", port=server.port)
    assert client.set("k", "v") is True
    assert client.get("k") == b"v"
    client.close()


# --------------------------------------------------------------- pipelines


def test_pipeline(r):
    pipe = r.pipeline(transaction=False)
    for i in range(1000):
        pipe.set(f"key:{i}", i)
    pipe.incr("counter")
    pipe.get("key:999")
    pipe.lpush("list", *range(10))
    pipe.get("list")  # error inside a pipeline
    results = pipe.execute(raise_on_error=False)
    assert results[:1000] == [True] * 1000
    assert results[1000:1003] == [1, b"999", 10]
    assert isinstance(results[1003], redis.ResponseError)
    assert r.dbsize() == 1002


def test_large_value_round_trip(r):
    value = os.urandom(5 * 1024 * 1024)  # arrives split over many TCP reads
    r.set("big", value)
    assert r.get("big") == value


# -------------------------------------------------------------- concurrency


def test_many_concurrent_clients(server):
    clients, increments = 25, 200
    errors = []
    barrier = threading.Barrier(clients)

    def worker(n):
        try:
            client = server.client()
            barrier.wait()
            for i in range(increments):
                client.incr("shared")
                client.rpush("events", f"{n}:{i}")
                client.set(f"own:{n}", i)
            pipe = client.pipeline(transaction=False)
            for _ in range(increments):
                pipe.incr("shared")
            pipe.execute()
            assert client.get(f"own:{n}") == str(increments - 1).encode()
            client.close()
        except Exception as err:  # collect and fail in the main thread
            errors.append(err)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert errors == []
    r = server.client()
    assert int(r.get("shared")) == clients * increments * 2  # no lost updates
    assert r.llen("events") == clients * increments
    r.close()


# ------------------------------------------------------- raw protocol level


def test_inline_and_split_packets(server):
    assert raw_conversation(server.port, b"PING\r\n") == b"+PONG\r\n"
    with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
        payload = b"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$8\r\nZ\xc3\xbcbeyir\r\n*2\r\n$3\r\nGET\r\n$4\r\nname\r\n"
        for i in range(len(payload)):
            sock.sendall(payload[i : i + 1])
            time.sleep(0.001)
        expected = b"+OK\r\n$8\r\nZ\xc3\xbcbeyir\r\n"
        data = b""
        while len(data) < len(expected):
            data += sock.recv(1024)
        assert data == expected


def test_protocol_error_closes_connection(server, r):
    reply = raw_conversation(server.port, b"*1\r\n$4\r\nPING\r\n*abc\r\n", read_until_closed=True)
    assert reply == b"+PONG\r\n-ERR Protocol error: invalid multibulk length\r\n"
    assert r.ping()  # server unaffected


def test_quit_closes_connection(server):
    reply = raw_conversation(server.port, b"QUIT\r\nPING\r\n", read_until_closed=True)
    assert reply == b"+OK\r\n"


def test_abrupt_disconnects_do_not_crash_server(server, r):
    for i in range(100):
        sock = socket.create_connection(("127.0.0.1", server.port))
        if i % 2:
            sock.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100\r\npartial")
        # SO_LINGER 0 makes close() send a TCP RST (ConnectionResetError on the
        # server). Resetting right after connecting can also make the accept
        # itself fail (WinError 64 on Windows); the server must keep listening.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, LINGER_RESET)
        sock.close()
    assert r.ping()  # first command: opens a brand-new connection
    assert r.get("k") is None
    deadline = time.time() + 5
    while time.time() < deadline and len(server.server.clients) > 1:
        time.sleep(0.05)
    assert len(server.server.clients) == 1  # only the redis-py connection is left


# ---------------------------------------------------------- AOF over TCP


def test_restart_with_aof(tmp_path):
    path = str(tmp_path / "appendonly.aof")
    first = ServerThread(aof_path=path, appendfsync="always").start()
    r = first.client()
    r.set("name", "Zübeyir")
    r.set("session", "abc", ex=100)
    r.set("flash", "x", px=100)
    r.rpush("queue", "a", "b", "c")
    r.lpop("queue")
    r.incrby("visits", 41)
    r.incr("visits")
    r.close()
    first.stop()

    time.sleep(0.2)  # "flash" expires while the server is down
    second = ServerThread(aof_path=path).start()
    r = second.client()
    assert r.get("name").decode() == "Zübeyir"
    assert 98 <= r.ttl("session") <= 100
    assert r.get("flash") is None
    assert r.lrange("queue", 0, -1) == [b"b", b"c"]
    assert r.get("visits") == b"42"
    assert r.dbsize() == 4
    r.set("after", "restart")
    r.close()
    second.stop()

    third = ServerThread(aof_path=path).start()
    r = third.client()
    assert r.get("after") == b"restart"
    assert r.dbsize() == 5
    r.close()
    third.stop()


# ------------------------------------------------------------ entry points


def test_command_line_server_and_cli(tmp_path):
    aof = str(tmp_path / "cli.aof")
    proc = subprocess.Popen(
        [sys.executable, "-m", "miniredis", "--port", "0", "--aof", aof, "--appendfsync", "always"],
        cwd=ROOT,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        port = None
        deadline = time.time() + 15
        while port is None and time.time() < deadline:
            line = proc.stderr.readline()
            match = re.search(r"Ready to accept connections on [\d.]+:(\d+)", line)
            if match:
                port = int(match.group(1))
        assert port, "server did not report its port"

        def cli(*args):
            return subprocess.run(
                [sys.executable, "-m", "miniredis.cli", "--port", str(port), *args],
                cwd=ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=15,
            )

        assert cli("SET", "msg", "hello world").stdout.strip() == "OK"
        assert cli("GET", "msg").stdout.strip() == '"hello world"'
        assert cli("RPUSH", "l", "a", "b").stdout.strip() == "(integer) 2"
        assert cli("LRANGE", "l", "0", "-1").stdout.strip() == '1) "a"\n2) "b"'
        assert cli("GET", "nope").stdout.strip() == "(nil)"
        result = cli("GET", "l")
        assert result.stdout.startswith("(error) WRONGTYPE") and result.returncode == 1

        interactive = subprocess.run(
            [sys.executable, "-m", "miniredis.cli", "--port", str(port)],
            cwd=ROOT,
            input='SET quoted "a b"\nGET quoted\nquit\n',
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert 'OK' in interactive.stdout and '"a b"' in interactive.stdout

        r = redis.Redis(port=port, protocol=2)
        assert r.get("msg") == b"hello world"
        r.close()
    finally:
        proc.terminate()
        proc.wait(10)
        proc.stderr.close()
    with open(aof, "rb") as f:
        assert b"hello world" in f.read()


CTRL_C_CHILD = """
import signal, sys, threading
from miniredis.__main__ import main

def wait_for_stop():
    sys.stdin.readline()
    signal.raise_signal(signal.SIGINT)  # same as pressing Ctrl+C

threading.Thread(target=wait_for_stop, daemon=True).start()
sys.exit(main(sys.argv[1:]))
"""


def test_ctrl_c_shuts_down_cleanly_and_keeps_data(tmp_path):
    aof = str(tmp_path / "ctrlc.aof")
    proc = subprocess.Popen(
        [sys.executable, "-c", CTRL_C_CHILD, "--port", "0", "--aof", aof, "--appendfsync", "no"],
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        match = None
        while match is None:
            line = proc.stderr.readline()
            assert line, "server exited early"
            match = re.search(r"Ready to accept connections on [\d.]+:(\d+)", line)
        r = redis.Redis(port=int(match.group(1)), protocol=2)
        r.set("survives", "ctrl-c")
        r.close()
        proc.stdin.write("stop\n")
        proc.stdin.flush()
        assert proc.wait(15) == 0
        log = proc.stderr.read()
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.stdin.close()
        proc.stderr.close()
    assert "shutting down" in log and "bye" in log
    assert "Traceback" not in log

    srv = ServerThread(aof_path=aof).start()
    client = srv.client()
    assert client.get("survives") == b"ctrl-c"
    client.close()
    srv.stop()
