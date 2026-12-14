"""Command table and handlers.

Every command is registered with its Redis arity (a positive number means an
exact argument count including the command name, a negative number means "at
least that many"). Command names are case-insensitive.

A handler receives a ``Context`` and the full argument list (``args[0]`` is the
command name) and returns a reply value (see ``protocol.encode``) or raises
``RespError``.

Write commands that changed the dataset call ``ctx.propagate(...)`` with the
command to append to the AOF. This is usually the original command, but
relative expiry times are rewritten to absolute ones (``PEXPIREAT``) so that
replaying the log later gives the same result.
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass
from itertools import islice
from typing import TYPE_CHECKING, Callable

from .protocol import NULL_ARRAY, OK, PONG, RespError, SimpleString
from .storage import Keyspace

if TYPE_CHECKING:
    from .persistence import AppendOnlyFile

__all__ = ["COMMANDS", "ClientState", "CommandProcessor", "Context"]

log = logging.getLogger(__name__)

LLONG_MAX = 2**63 - 1
LLONG_MIN = -(2**63)

ERR_WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"
ERR_SYNTAX = "ERR syntax error"
ERR_NOT_INTEGER = "ERR value is not an integer or out of range"
ERR_OVERFLOW = "ERR increment or decrement would overflow"
ERR_NOT_POSITIVE = "ERR value is out of range, must be positive"


# --------------------------------------------------------------------------
# Infrastructure
# --------------------------------------------------------------------------


class ClientState:
    """Per-connection state that commands can read or change."""

    __slots__ = ("name", "lib_name", "lib_ver", "close_requested")

    def __init__(self) -> None:
        self.name: bytes | None = None
        self.lib_name: bytes | None = None
        self.lib_ver: bytes | None = None
        self.close_requested = False  # set by QUIT


class Context:
    """What a handler gets besides its arguments."""

    __slots__ = ("db", "client", "propagated")

    def __init__(self, db: Keyspace, client: ClientState) -> None:
        self.db = db
        self.client = client
        self.propagated: list[list[bytes]] = []

    def propagate(self, *args: bytes) -> None:
        """Record a command to append to the AOF once this command succeeds."""
        self.propagated.append(list(args))


Handler = Callable[[Context, list], object]


@dataclass(frozen=True)
class Command:
    name: str
    arity: int
    handler: Handler
    write: bool


COMMANDS: dict[bytes, Command] = {}


def command(name: str, arity: int, write: bool = False) -> Callable[[Handler], Handler]:
    def register(handler: Handler) -> Handler:
        COMMANDS[name.encode()] = Command(name, arity, handler, write)
        return handler

    return register


def _arity_ok(arity: int, argc: int) -> bool:
    return argc == arity if arity >= 0 else argc >= -arity


def _arity_error(name: str) -> RespError:
    return RespError(f"ERR wrong number of arguments for '{name}' command")


def _text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def _unknown_command(args: list[bytes]) -> RespError:
    # Same wording as Redis 7: the name as sent plus the first arguments.
    shown = ""
    for arg in args[1:]:
        if len(shown) >= 128:
            break
        shown += "'%s' " % _text(arg)[: 128 - len(shown)]
    return RespError(
        "ERR unknown command '%s', with args beginning with: %s" % (_text(args[0])[:128], shown)
    )


class CommandProcessor:
    """Looks up and runs commands against one keyspace.

    The server calls ``execute`` for every request, one at a time on the event
    loop, so each command runs atomically. The AOF loader uses the same
    processor with ``aof=None`` so replayed commands are not logged again.
    """

    def __init__(self, db: Keyspace, aof: AppendOnlyFile | None = None) -> None:
        self.db = db
        self.aof = aof

    def execute(self, args: list[bytes], client: ClientState | None = None) -> object:
        cmd = COMMANDS.get(args[0].lower())
        if cmd is None:
            return _unknown_command(args)
        if not _arity_ok(cmd.arity, len(args)):
            return _arity_error(cmd.name)
        ctx = Context(self.db, client if client is not None else ClientState())
        try:
            reply = cmd.handler(ctx, args)
        except RespError as err:
            return err
        except Exception:  # a bug must not take the server down
            log.exception("internal error while running %r", cmd.name)
            return RespError("ERR internal error")
        if ctx.propagated and self.aof is not None:
            for entry in ctx.propagated:
                self.aof.append(entry)
        return reply


# --------------------------------------------------------------------------
# Argument helpers
# --------------------------------------------------------------------------


def parse_int(raw: bytes, error: str = ERR_NOT_INTEGER) -> int:
    """Parse a signed 64-bit integer with Redis' strict rules.

    No leading '+', zeros or whitespace; "-0" is rejected.
    """
    if 0 < len(raw) <= 20:
        digits = raw[1:] if raw[:1] == b"-" else raw
        if digits.isdigit() and (digits == b"0" or digits[:1] != b"0") and raw != b"-0":
            value = int(raw)
            if LLONG_MIN <= value <= LLONG_MAX:
                return value
    raise RespError(error)


def _parse_count(raw: bytes) -> int:
    count = parse_int(raw)
    if count < 0:
        raise RespError(ERR_NOT_POSITIVE)
    return count


def _get_string(db: Keyspace, key: bytes) -> bytes | None:
    value = db.get(key)
    if value is not None and not isinstance(value, bytes):
        raise RespError(ERR_WRONGTYPE)
    return value


def _get_list(db: Keyspace, key: bytes) -> deque | None:
    value = db.get(key)
    if value is not None and not isinstance(value, deque):
        raise RespError(ERR_WRONGTYPE)
    return value


def _int_bytes(value: int) -> bytes:
    return str(value).encode()


# --------------------------------------------------------------------------
# Connection
# --------------------------------------------------------------------------


@command("ping", -1)
def cmd_ping(ctx: Context, args: list[bytes]) -> object:
    if len(args) > 2:
        raise _arity_error("ping")
    return PONG if len(args) == 1 else args[1]


@command("echo", 2)
def cmd_echo(ctx: Context, args: list[bytes]) -> object:
    return args[1]


@command("select", 2)
def cmd_select(ctx: Context, args: list[bytes]) -> object:
    if parse_int(args[1]) != 0:
        raise RespError("ERR DB index is out of range")
    return OK


@command("quit", -1)
def cmd_quit(ctx: Context, args: list[bytes]) -> object:
    ctx.client.close_requested = True
    return OK


def _check_client_attr(value: bytes, what: str) -> None:
    if any(byte < 0x21 or byte > 0x7E for byte in value):
        raise RespError(f"ERR {what} cannot contain spaces, newlines or special characters.")


@command("client", -2)
def cmd_client(ctx: Context, args: list[bytes]) -> object:
    sub = args[1].lower()
    if sub == b"setname":
        if len(args) != 3:
            raise _arity_error("client|setname")
        _check_client_attr(args[2], "Client names")
        ctx.client.name = args[2] or None
        return OK
    if sub == b"getname":
        if len(args) != 2:
            raise _arity_error("client|getname")
        return ctx.client.name
    if sub == b"setinfo":
        if len(args) != 4:
            raise _arity_error("client|setinfo")
        attr = args[2].lower()
        if attr == b"lib-name":
            _check_client_attr(args[3], "lib-name")
            ctx.client.lib_name = args[3]
        elif attr == b"lib-ver":
            _check_client_attr(args[3], "lib-ver")
            ctx.client.lib_ver = args[3]
        else:
            raise RespError(f"ERR Unrecognized option '{_text(args[2])}'")
        return OK
    raise RespError(f"ERR unknown subcommand '{_text(args[1])[:128]}'. Try CLIENT HELP.")


@command("command", -1)
def cmd_command(ctx: Context, args: list[bytes]) -> object:
    # Command introspection is not implemented; clients only need a valid reply.
    return []


# --------------------------------------------------------------------------
# Generic keyspace commands
# --------------------------------------------------------------------------


@command("del", -2, write=True)
def cmd_del(ctx: Context, args: list[bytes]) -> object:
    deleted = sum(1 for key in args[1:] if ctx.db.delete(key))
    if deleted:
        ctx.propagate(*args)
    return deleted


@command("exists", -2)
def cmd_exists(ctx: Context, args: list[bytes]) -> object:
    return sum(1 for key in args[1:] if ctx.db.exists(key))


@command("keys", 2)
def cmd_keys(ctx: Context, args: list[bytes]) -> object:
    return ctx.db.keys(args[1])


@command("type", 2)
def cmd_type(ctx: Context, args: list[bytes]) -> object:
    return SimpleString(ctx.db.type_of(args[1]))


@command("flushdb", -1, write=True)
def cmd_flushdb(ctx: Context, args: list[bytes]) -> object:
    if len(args) > 2 or (len(args) == 2 and args[1].upper() not in (b"ASYNC", b"SYNC")):
        raise RespError(ERR_SYNTAX)
    ctx.db.flush()
    ctx.propagate(b"FLUSHDB")
    return OK


@command("dbsize", 1)
def cmd_dbsize(ctx: Context, args: list[bytes]) -> object:
    return ctx.db.size()


# --------------------------------------------------------------------------
# Strings
# --------------------------------------------------------------------------


def _relative_expire_to_absolute(ctx: Context, amount: int, unit_ms: int, name: str) -> int:
    """Turn EX/PX/EXPIRE/PEXPIRE amounts into an absolute ms timestamp,
    with the same overflow checks as Redis."""
    invalid = RespError(f"ERR invalid expire time in '{name}' command")
    if unit_ms == 1000 and not (-(LLONG_MAX // 1000) <= amount <= LLONG_MAX // 1000):
        raise invalid
    millis = amount * unit_ms
    now = ctx.db.now()
    if millis > LLONG_MAX - now:
        raise invalid
    return now + millis


@command("set", -3, write=True)
def cmd_set(ctx: Context, args: list[bytes]) -> object:
    key, value = args[1], args[2]
    nx = xx = False
    expire_arg: bytes | None = None
    unit_ms = 0
    i = 3
    while i < len(args):
        opt = args[i].upper()
        has_next = i + 1 < len(args)
        if opt == b"NX" and not xx:
            nx = True
        elif opt == b"XX" and not nx:
            xx = True
        elif opt == b"EX" and unit_ms != 1 and has_next:
            unit_ms, expire_arg = 1000, args[i + 1]
            i += 1
        elif opt == b"PX" and unit_ms != 1000 and has_next:
            unit_ms, expire_arg = 1, args[i + 1]
            i += 1
        else:
            raise RespError(ERR_SYNTAX)
        i += 1

    when: int | None = None
    if expire_arg is not None:
        amount = parse_int(expire_arg)
        if amount <= 0:
            raise RespError("ERR invalid expire time in 'set' command")
        when = _relative_expire_to_absolute(ctx, amount, unit_ms, "set")

    if nx or xx:
        exists = ctx.db.exists(key)
        if (nx and exists) or (xx and not exists):
            return None

    ctx.db.set(key, value)
    ctx.propagate(b"SET", key, value)
    if when is not None:
        ctx.db.set_expire(key, when)
        ctx.propagate(b"PEXPIREAT", key, _int_bytes(when))
    return OK


@command("get", 2)
def cmd_get(ctx: Context, args: list[bytes]) -> object:
    return _get_string(ctx.db, args[1])


@command("mget", -2)
def cmd_mget(ctx: Context, args: list[bytes]) -> object:
    values = (ctx.db.get(key) for key in args[1:])
    return [value if isinstance(value, bytes) else None for value in values]


@command("mset", -3, write=True)
def cmd_mset(ctx: Context, args: list[bytes]) -> object:
    if len(args) % 2 == 0:
        raise _arity_error("mset")
    for i in range(1, len(args), 2):
        ctx.db.set(args[i], args[i + 1])
    ctx.propagate(*args)
    return OK


@command("append", 3, write=True)
def cmd_append(ctx: Context, args: list[bytes]) -> object:
    key = args[1]
    current = _get_string(ctx.db, key)
    if current is None:
        new = args[2]
        ctx.db.set(key, new)
    else:
        new = current + args[2]
        ctx.db.set(key, new, keep_ttl=True)
    ctx.propagate(*args)
    return len(new)


def _incr_by(ctx: Context, args: list[bytes], delta: int) -> int:
    key = args[1]
    current = _get_string(ctx.db, key)
    number = 0 if current is None else parse_int(current)
    result = number + delta
    if not LLONG_MIN <= result <= LLONG_MAX:
        raise RespError(ERR_OVERFLOW)
    ctx.db.set(key, _int_bytes(result), keep_ttl=True)
    ctx.propagate(*args)
    return result


@command("incr", 2, write=True)
def cmd_incr(ctx: Context, args: list[bytes]) -> object:
    return _incr_by(ctx, args, 1)


@command("decr", 2, write=True)
def cmd_decr(ctx: Context, args: list[bytes]) -> object:
    return _incr_by(ctx, args, -1)


@command("incrby", 3, write=True)
def cmd_incrby(ctx: Context, args: list[bytes]) -> object:
    return _incr_by(ctx, args, parse_int(args[2]))


@command("decrby", 3, write=True)
def cmd_decrby(ctx: Context, args: list[bytes]) -> object:
    delta = parse_int(args[2])
    if delta == LLONG_MIN:
        raise RespError("ERR decrement would overflow")
    return _incr_by(ctx, args, -delta)


# --------------------------------------------------------------------------
# Expiry
# --------------------------------------------------------------------------


def _expire_at(ctx: Context, key: bytes, when: int) -> int:
    db = ctx.db
    if not db.exists(key):
        return 0
    if when <= db.now() and not db.loading:
        # A time in the past deletes the key right away (Redis does the same).
        db.delete(key)
        ctx.propagate(b"DEL", key)
        return 1
    db.set_expire(key, when)
    ctx.propagate(b"PEXPIREAT", key, _int_bytes(when))
    return 1


@command("expire", 3, write=True)
def cmd_expire(ctx: Context, args: list[bytes]) -> object:
    when = _relative_expire_to_absolute(ctx, parse_int(args[2]), 1000, "expire")
    return _expire_at(ctx, args[1], when)


@command("pexpire", 3, write=True)
def cmd_pexpire(ctx: Context, args: list[bytes]) -> object:
    when = _relative_expire_to_absolute(ctx, parse_int(args[2]), 1, "pexpire")
    return _expire_at(ctx, args[1], when)


@command("pexpireat", 3, write=True)
def cmd_pexpireat(ctx: Context, args: list[bytes]) -> object:
    return _expire_at(ctx, args[1], parse_int(args[2]))


def _ttl_ms(ctx: Context, key: bytes) -> int:
    """Remaining milliseconds; -1 if the key has no TTL, -2 if it is missing."""
    db = ctx.db
    if not db.exists(key):
        return -2
    when = db.get_expire(key)
    if when is None:
        return -1
    return max(0, when - db.now())


@command("ttl", 2)
def cmd_ttl(ctx: Context, args: list[bytes]) -> object:
    ms = _ttl_ms(ctx, args[1])
    if ms < 0:
        return ms
    return (ms + 500) // 1000


@command("pttl", 2)
def cmd_pttl(ctx: Context, args: list[bytes]) -> object:
    return _ttl_ms(ctx, args[1])


@command("persist", 2, write=True)
def cmd_persist(ctx: Context, args: list[bytes]) -> object:
    if ctx.db.persist(args[1]):
        ctx.propagate(*args)
        return 1
    return 0


# --------------------------------------------------------------------------
# Lists
# --------------------------------------------------------------------------


def _push(ctx: Context, args: list[bytes], left: bool) -> int:
    key = args[1]
    lst = _get_list(ctx.db, key)
    if lst is None:
        lst = deque()
        ctx.db.set(key, lst)
    if left:
        lst.extendleft(args[2:])  # LPUSH k a b c -> c b a
    else:
        lst.extend(args[2:])
    ctx.propagate(*args)
    return len(lst)


@command("lpush", -3, write=True)
def cmd_lpush(ctx: Context, args: list[bytes]) -> object:
    return _push(ctx, args, left=True)


@command("rpush", -3, write=True)
def cmd_rpush(ctx: Context, args: list[bytes]) -> object:
    return _push(ctx, args, left=False)


def _pop(ctx: Context, args: list[bytes], left: bool, name: str) -> object:
    if len(args) > 3:
        raise _arity_error(name)
    count = _parse_count(args[2]) if len(args) == 3 else None
    key = args[1]
    lst = _get_list(ctx.db, key)
    if lst is None:
        return NULL_ARRAY if count is not None else None
    if count == 0:
        return []
    pop = lst.popleft if left else lst.pop
    if count is None:
        result: object = pop()
    else:
        result = [pop() for _ in range(min(count, len(lst)))]
    ctx.db.delete_if_empty(key, lst)
    ctx.propagate(*args)
    return result


@command("lpop", -2, write=True)
def cmd_lpop(ctx: Context, args: list[bytes]) -> object:
    return _pop(ctx, args, left=True, name="lpop")


@command("rpop", -2, write=True)
def cmd_rpop(ctx: Context, args: list[bytes]) -> object:
    return _pop(ctx, args, left=False, name="rpop")


@command("llen", 2)
def cmd_llen(ctx: Context, args: list[bytes]) -> object:
    lst = _get_list(ctx.db, args[1])
    return 0 if lst is None else len(lst)


@command("lrange", 4)
def cmd_lrange(ctx: Context, args: list[bytes]) -> object:
    start, stop = parse_int(args[2]), parse_int(args[3])
    lst = _get_list(ctx.db, args[1])
    if lst is None:
        return []
    length = len(lst)
    if start < 0:
        start += length
    if stop < 0:
        stop += length
    if start < 0:
        start = 0
    if start > stop or start >= length:
        return []
    if stop >= length:
        stop = length - 1
    return list(islice(lst, start, stop + 1))
