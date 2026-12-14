import pytest

from miniredis.commands import COMMANDS, ClientState, Command, CommandProcessor
from miniredis.protocol import NULL_ARRAY, OK, PONG, RespError, SimpleString
from miniredis.storage import Keyspace

WRONGTYPE = RespError("WRONGTYPE Operation against a key holding the wrong kind of value")
NOT_INT = RespError("ERR value is not an integer or out of range")
SYNTAX = RespError("ERR syntax error")
LLONG_MAX = 2**63 - 1
LLONG_MIN = -(2**63)


class RecordingAOF:
    def __init__(self):
        self.entries = []

    def append(self, args):
        self.entries.append([a.decode("latin-1") for a in args])


class Harness:
    def __init__(self, clock):
        self.clock = clock
        self.db = Keyspace(clock)
        self.aof = RecordingAOF()
        self.processor = CommandProcessor(self.db, self.aof)
        self.client = ClientState()

    def __call__(self, *args):
        raw = [a if isinstance(a, bytes) else str(a).encode() for a in args]
        return self.processor.execute(raw, self.client)


@pytest.fixture
def r(clock):
    return Harness(clock)


def arity(name):
    return RespError(f"ERR wrong number of arguments for '{name}' command")


# ----------------------------------------------------------------- dispatch


def test_command_names_are_case_insensitive(r):
    assert r("set", "k", "v") == OK
    assert r("GeT", "k") == b"v"


def test_unknown_command(r):
    reply = r("FOO", "a", "b")
    assert reply == RespError("ERR unknown command 'FOO', with args beginning with: 'a' 'b' ")
    assert reply.message.startswith("ERR unknown command 'FOO'")


@pytest.mark.parametrize(
    "args, name",
    [
        (["GET"], "get"),
        (["GET", "a", "b"], "get"),
        (["SET", "k"], "set"),
        (["DEL"], "del"),
        (["LRANGE", "k", "0"], "lrange"),
        (["PING", "a", "b"], "ping"),
        (["MSET", "a", "1", "b"], "mset"),
        (["LPOP", "k", "1", "2"], "lpop"),
        (["DBSIZE", "x"], "dbsize"),
        (["CLIENT"], "client"),
        (["CLIENT", "SETNAME"], "client|setname"),
    ],
)
def test_wrong_number_of_arguments(r, args, name):
    assert r(*args) == arity(name)


def test_every_command_has_valid_arity():
    for name, cmd in COMMANDS.items():
        assert name == name.lower()
        assert cmd.arity != 0


# --------------------------------------------------------------- connection


def test_ping_echo(r):
    assert r("PING") == PONG
    assert r("PING", "hi") == b"hi"
    assert r("ECHO", "Zübeyir") == "Zübeyir".encode()


def test_select(r):
    assert r("SELECT", "0") == OK
    assert r("SELECT", "1") == RespError("ERR DB index is out of range")
    assert r("SELECT", "x") == NOT_INT


def test_quit(r):
    assert r("QUIT") == OK
    assert r.client.close_requested


def test_client_name_and_setinfo(r):
    assert r("CLIENT", "GETNAME") is None
    assert r("CLIENT", "SETNAME", "worker-1") == OK
    assert r("client", "getname") == b"worker-1"
    assert r("CLIENT", "SETNAME", "bad name") == RespError(
        "ERR Client names cannot contain spaces, newlines or special characters."
    )
    assert r("CLIENT", "SETNAME", "") == OK
    assert r("CLIENT", "GETNAME") is None
    assert r("CLIENT", "SETINFO", "LIB-NAME", "redis-py") == OK
    assert r("CLIENT", "SETINFO", "lib-ver", "8.2.0") == OK
    assert r.client.lib_name == b"redis-py" and r.client.lib_ver == b"8.2.0"
    assert r("CLIENT", "SETINFO", "color", "red") == RespError("ERR Unrecognized option 'color'")
    assert r("CLIENT", "NOPE") == RespError("ERR unknown subcommand 'NOPE'. Try CLIENT HELP.")


def test_command_returns_empty_array(r):
    assert r("COMMAND") == []
    assert r("COMMAND", "DOCS") == []


# ------------------------------------------------------------------ generic


def test_del_exists(r):
    r("SET", "a", "1")
    r("SET", "b", "2")
    assert r("EXISTS", "a", "a", "b", "nope") == 3  # duplicates count
    assert r("DEL", "a", "b", "c") == 2
    assert r("EXISTS", "a") == 0
    assert r("DEL", "a") == 0


def test_keys(r):
    for key in ["user:1", "user:2", "user:10", "order:1", "Zübeyir"]:
        r("SET", key, "x")
    assert sorted(r("KEYS", "*")) == sorted(
        [b"user:1", b"user:2", b"user:10", b"order:1", "Zübeyir".encode()]
    )
    assert sorted(r("KEYS", "user:?")) == [b"user:1", b"user:2"]
    assert sorted(r("KEYS", "user:[1-2]*")) == [b"user:1", b"user:10", b"user:2"]
    assert r("KEYS", "Z*") == ["Zübeyir".encode()]
    assert r("KEYS", "none*") == []


def test_type(r):
    r("SET", "s", "v")
    r("RPUSH", "l", "a")
    assert r("TYPE", "s") == SimpleString("string")
    assert r("TYPE", "l") == SimpleString("list")
    assert r("TYPE", "x") == SimpleString("none")


def test_flushdb_dbsize(r):
    r("SET", "a", "1")
    r("RPUSH", "l", "x")
    assert r("DBSIZE") == 2
    assert r("FLUSHDB") == OK
    assert r("DBSIZE") == 0
    assert r("FLUSHDB", "ASYNC") == OK
    assert r("FLUSHDB", "NOW") == SYNTAX


# ------------------------------------------------------------------ strings


def test_set_get_binary_and_utf8(r):
    value = bytes(range(256))
    assert r("SET", b"bin\x00key", value) == OK
    assert r("GET", b"bin\x00key") == value
    assert r("SET", "name", "Zübeyir") == OK
    assert r("GET", "name").decode() == "Zübeyir"
    assert r("GET", "missing") is None


def test_set_nx_xx(r):
    assert r("SET", "k", "1", "XX") is None
    assert r("GET", "k") is None
    assert r("SET", "k", "1", "NX") == OK
    assert r("SET", "k", "2", "NX") is None
    assert r("GET", "k") == b"1"
    assert r("SET", "k", "3", "xx") == OK
    assert r("GET", "k") == b"3"
    assert r("SET", "k", "4", "NX", "XX") == SYNTAX


def test_set_ex_px(r, clock):
    assert r("SET", "k", "v", "EX", "10") == OK
    assert r("TTL", "k") == 10
    assert r("PTTL", "k") == 10000
    assert r("SET", "p", "v", "px", "1500") == OK
    assert r("PTTL", "p") == 1500
    clock.advance(1500)
    assert r("GET", "p") is None


def test_set_option_errors(r):
    assert r("SET", "k", "v", "EX") == SYNTAX
    assert r("SET", "k", "v", "EX", "10", "PX", "100") == SYNTAX
    assert r("SET", "k", "v", "FOO") == SYNTAX
    assert r("SET", "k", "v", "EX", "abc") == NOT_INT
    assert r("SET", "k", "v", "EX", "0") == RespError("ERR invalid expire time in 'set' command")
    assert r("SET", "k", "v", "PX", "-5") == RespError("ERR invalid expire time in 'set' command")
    assert r("SET", "k", "v", "EX", str(LLONG_MAX)) == RespError(
        "ERR invalid expire time in 'set' command"
    )
    assert r("GET", "k") is None


def test_plain_set_removes_ttl(r):
    r("SET", "k", "v", "EX", "100")
    r("SET", "k", "v2")
    assert r("TTL", "k") == -1


def test_set_overwrites_list(r):
    r("RPUSH", "k", "a")
    assert r("SET", "k", "v") == OK
    assert r("TYPE", "k") == SimpleString("string")


def test_get_wrongtype(r):
    r("LPUSH", "l", "a")
    assert r("GET", "l") == WRONGTYPE


def test_mget_mset(r):
    assert r("MSET", "a", "1", "b", "2") == OK
    r("RPUSH", "l", "x")
    assert r("MGET", "a", "missing", "b", "l") == [b"1", None, b"2", None]


def test_mset_removes_ttl(r):
    r("SET", "a", "1", "EX", "100")
    r("MSET", "a", "2")
    assert r("TTL", "a") == -1


def test_append(r):
    assert r("APPEND", "k", "Hello") == 5
    assert r("APPEND", "k", " World") == 11
    assert r("GET", "k") == b"Hello World"
    r("EXPIRE", "k", "100")
    r("APPEND", "k", "!")
    assert r("TTL", "k") == 100  # keeps TTL
    r("RPUSH", "l", "a")
    assert r("APPEND", "l", "x") == WRONGTYPE


def test_incr_decr(r):
    assert r("INCR", "n") == 1
    assert r("INCRBY", "n", "41") == 42
    assert r("DECR", "n") == 41
    assert r("DECRBY", "n", "50") == -9
    assert r("INCRBY", "n", "-1") == -10
    assert r("GET", "n") == b"-10"


def test_incr_keeps_ttl(r):
    r("SET", "n", "5", "EX", "100")
    assert r("INCR", "n") == 6
    assert r("TTL", "n") == 100


@pytest.mark.parametrize("value", ["abc", "1.5", " 1", "+1", "01", "-0", "", "99999999999999999999"])
def test_incr_rejects_non_integers(r, value):
    r("SET", "n", value)
    assert r("INCR", "n") == NOT_INT
    assert r("GET", "n") == value.encode()


def test_incr_range_limits(r):
    r("SET", "n", str(LLONG_MAX))
    assert r("INCR", "n") == RespError("ERR increment or decrement would overflow")
    r("SET", "n", str(LLONG_MIN))
    assert r("DECR", "n") == RespError("ERR increment or decrement would overflow")
    assert r("GET", "n") == str(LLONG_MIN).encode()
    assert r("INCRBY", "n", str(LLONG_MAX + 1)) == NOT_INT
    assert r("INCRBY", "n", "x") == NOT_INT
    r("SET", "m", "0")
    assert r("DECRBY", "m", str(LLONG_MIN)) == RespError("ERR decrement would overflow")


def test_incr_wrongtype(r):
    r("RPUSH", "l", "1")
    assert r("INCR", "l") == WRONGTYPE


# ------------------------------------------------------------------- expiry


def test_ttl_states(r):
    assert r("TTL", "missing") == -2
    assert r("PTTL", "missing") == -2
    r("SET", "k", "v")
    assert r("TTL", "k") == -1
    assert r("PTTL", "k") == -1


def test_expire_family(r, clock):
    r("SET", "k", "v")
    assert r("EXPIRE", "k", "10") == 1
    assert r("TTL", "k") == 10
    assert r("PEXPIRE", "k", "2500") == 1
    assert r("PTTL", "k") == 2500
    assert r("TTL", "k") == 3  # rounded like Redis
    assert r("PEXPIREAT", "k", str(clock() + 5000)) == 1
    assert r("PTTL", "k") == 5000
    assert r("EXPIRE", "missing", "10") == 0
    assert r("EXPIRE", "k", "x") == NOT_INT


@pytest.mark.parametrize("cmd, amount", [("EXPIRE", "0"), ("EXPIRE", "-1"), ("PEXPIRE", "0"), ("PEXPIRE", "-100")])
def test_expire_non_positive_deletes(r, cmd, amount):
    r("SET", "k", "v")
    assert r(cmd, "k", amount) == 1
    assert r("EXISTS", "k") == 0


def test_pexpireat_in_past_deletes(r, clock):
    r("SET", "k", "v")
    assert r("PEXPIREAT", "k", str(clock() - 1)) == 1
    assert r("GET", "k") is None


def test_expire_overflow(r):
    r("SET", "k", "v")
    assert r("EXPIRE", "k", str(LLONG_MAX)) == RespError(
        "ERR invalid expire time in 'expire' command"
    )
    assert r("PEXPIRE", "k", str(LLONG_MAX)) == RespError(
        "ERR invalid expire time in 'pexpire' command"
    )


def test_persist(r):
    r("SET", "k", "v", "EX", "100")
    assert r("PERSIST", "k") == 1
    assert r("TTL", "k") == -1
    assert r("PERSIST", "k") == 0
    assert r("PERSIST", "missing") == 0


def test_expired_key_is_invisible_to_commands(r, clock):
    r("SET", "k", "v", "PX", "100")
    r("RPUSH", "l", "a")
    r("PEXPIRE", "l", "100")
    clock.advance(100)
    assert r("GET", "k") is None
    assert r("EXISTS", "k", "l") == 0
    assert r("KEYS", "*") == []
    assert r("TYPE", "l") == SimpleString("none")
    assert r("TTL", "k") == -2
    assert r("LLEN", "l") == 0
    assert r("DBSIZE") == 0
    assert r("INCR", "k") == 1  # a fresh key, without the old TTL
    assert r("TTL", "k") == -1


# -------------------------------------------------------------------- lists


def test_lpush_rpush_order(r):
    assert r("LPUSH", "l", "a", "b", "c") == 3
    assert r("LRANGE", "l", "0", "-1") == [b"c", b"b", b"a"]
    assert r("RPUSH", "l", "x", "y") == 5
    assert r("LRANGE", "l", "0", "-1") == [b"c", b"b", b"a", b"x", b"y"]
    assert r("LLEN", "l") == 5


def test_pop_single(r):
    r("RPUSH", "l", "a", "b", "c")
    assert r("LPOP", "l") == b"a"
    assert r("RPOP", "l") == b"c"
    assert r("LPOP", "l") == b"b"
    assert r("EXISTS", "l") == 0  # empty lists are deleted
    assert r("LPOP", "l") is None
    assert r("RPOP", "l") is None


def test_pop_with_count(r):
    r("RPUSH", "l", "a", "b", "c", "d")
    assert r("LPOP", "l", "2") == [b"a", b"b"]
    assert r("RPOP", "l", "10") == [b"d", b"c"]
    assert r("EXISTS", "l") == 0
    assert r("LPOP", "l", "2") is NULL_ARRAY
    assert r("RPOP", "l", "0") is NULL_ARRAY
    r("RPUSH", "l", "a")
    assert r("LPOP", "l", "0") == []
    assert r("LPOP", "l", "-1") == RespError("ERR value is out of range, must be positive")
    assert r("LPOP", "l", "x") == NOT_INT


def test_list_wrongtype(r):
    r("SET", "s", "v")
    for args in (
        ["LPUSH", "s", "a"],
        ["RPUSH", "s", "a"],
        ["LPOP", "s"],
        ["RPOP", "s", "1"],
        ["LLEN", "s"],
        ["LRANGE", "s", "0", "-1"],
    ):
        assert r(*args) == WRONGTYPE
    assert r("GET", "s") == b"v"


@pytest.mark.parametrize(
    "start, stop, expected",
    [
        (0, -1, "abcde"),
        (0, 0, "a"),
        (1, 3, "bcd"),
        (-2, -1, "de"),
        (-100, 1, "ab"),
        (3, 100, "de"),
        (5, 10, ""),
        (3, 1, ""),
        (-1, -2, ""),
        (0, -6, ""),
        (-6, -5, "a"),
    ],
)
def test_lrange(r, start, stop, expected):
    r("RPUSH", "l", *"abcde")
    assert r("LRANGE", "l", start, stop) == [c.encode() for c in expected]


def test_lrange_missing_and_bad_index(r):
    assert r("LRANGE", "nope", "0", "-1") == []
    assert r("LRANGE", "nope", "a", "1") == NOT_INT


# --------------------------------------------------------------- AOF entries


def test_propagation_rewrites_relative_expiry(r, clock):
    now = clock()
    r("SET", "a", "1", "EX", "10")
    r("SET", "b", "1", "PX", "250", "NX")
    r("EXPIRE", "a", "20")
    r("PEXPIRE", "a", "30")
    r("EXPIRE", "b", "0")
    assert r.aof.entries == [
        ["SET", "a", "1"],
        ["PEXPIREAT", "a", str(now + 10_000)],
        ["SET", "b", "1"],
        ["PEXPIREAT", "b", str(now + 250)],
        ["PEXPIREAT", "a", str(now + 20_000)],
        ["PEXPIREAT", "a", str(now + 30)],
        ["DEL", "b"],
    ]


def test_only_successful_writes_are_propagated(r):
    r("GET", "k")
    r("SET", "k", "v", "XX")  # condition not met
    r("DEL", "missing")
    r("LPOP", "missing")
    r("EXPIRE", "missing", "10")
    r("PERSIST", "missing")
    r("SET", "k", "v", "BAD")
    r("RPUSH", "l", "a")
    r("INCR", "l")  # WRONGTYPE
    r("LPOP", "l", "0")
    assert r.aof.entries == [["RPUSH", "l", "a"]]


def test_internal_error_does_not_raise(r, monkeypatch):
    def boom(ctx, args):
        raise ZeroDivisionError

    monkeypatch.setitem(COMMANDS, b"echo", Command("echo", 2, boom, False))
    assert r("ECHO", "x") == RespError("ERR internal error")
    assert r.aof.entries == []
