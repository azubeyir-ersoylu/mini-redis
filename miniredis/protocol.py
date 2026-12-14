"""RESP2 (REdis Serialization Protocol) parsing and serialization.

Two parsers live here:

* ``RequestParser`` is used by the server. It reads client requests, which are
  either RESP arrays of bulk strings (``*2\\r\\n$3\\r\\nGET\\r\\n$1\\r\\nk\\r\\n``) or
  inline commands (``PING\\r\\n``). It is incremental: bytes can arrive in any
  split, and several pipelined commands may arrive in a single read.
* ``ReplyParser`` reads any RESP2 value. It is used by the CLI client and tests.

Values are mapped to Python like this when serializing with ``encode``:

==============================  ======================
Python value                    RESP2
==============================  ======================
``SimpleString``                ``+OK\\r\\n``
``RespError``                   ``-ERR ...\\r\\n``
``int``                         ``:1\\r\\n``
``bytes`` / ``str``             ``$3\\r\\nfoo\\r\\n``
``None``                        ``$-1\\r\\n`` (null bulk)
``list`` / ``tuple``            ``*N\\r\\n...``
``NULL_ARRAY``                  ``*-1\\r\\n``
==============================  ======================
"""

from __future__ import annotations

__all__ = [
    "MAX_BULK_LENGTH",
    "MAX_ARRAY_LENGTH",
    "MAX_INLINE_LENGTH",
    "ProtocolError",
    "SimpleString",
    "RespError",
    "NULL_ARRAY",
    "OK",
    "PONG",
    "encode",
    "encode_command",
    "RequestParser",
    "ReplyParser",
]

MAX_BULK_LENGTH = 512 * 1024 * 1024  # 512 MB, same as Redis' proto-max-bulk-len
MAX_ARRAY_LENGTH = 1024 * 1024  # 1,048,576 elements
MAX_INLINE_LENGTH = 64 * 1024  # longest line we buffer without seeing CRLF

CRLF = b"\r\n"


class ProtocolError(Exception):
    """Malformed input. The server replies ``-ERR Protocol error: <msg>`` and
    closes the connection."""


class SimpleString:
    """A RESP simple string such as ``+OK``."""

    __slots__ = ("value",)

    def __init__(self, value: str | bytes) -> None:
        self.value = value.encode() if isinstance(value, str) else bytes(value)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, SimpleString):
            return self.value == other.value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.value)

    def __repr__(self) -> str:
        return f"SimpleString({self.value!r})"


class RespError(Exception):
    """A RESP error reply such as ``-ERR syntax error``.

    It is an ``Exception`` so command handlers can ``raise`` it; it is also used
    as a plain value in reply lists and by ``ReplyParser``.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    def __eq__(self, other: object) -> bool:
        if isinstance(other, RespError):
            return self.message == other.message
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.message)

    def __repr__(self) -> str:
        return f"RespError({self.message!r})"


class _NullArray:
    """Sentinel for the RESP2 null array ``*-1``."""

    __slots__ = ()
    _instance: _NullArray | None = None

    def __new__(cls) -> _NullArray:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "NULL_ARRAY"


NULL_ARRAY = _NullArray()
OK = SimpleString(b"OK")
PONG = SimpleString(b"PONG")

# Pre-encoded replies that are sent very often.
_ENCODED_OK = b"+OK\r\n"
_ENCODED_NULL = b"$-1\r\n"
_ENCODED_NULL_ARRAY = b"*-1\r\n"
_SMALL_INTS = {i: b":%d\r\n" % i for i in range(-2, 128)}


# --------------------------------------------------------------------------
# Serialization
# --------------------------------------------------------------------------


def _clean_line(text: str) -> bytes:
    """Simple strings and errors must not contain CR or LF."""
    return text.replace("\r", " ").replace("\n", " ").encode("utf-8", "replace")


def encode(value: object) -> bytes:
    """Serialize a Python value to RESP2 bytes (see the module docstring)."""
    if value is OK:
        return _ENCODED_OK
    if isinstance(value, bytes):
        return b"$%d\r\n%s\r\n" % (len(value), value)
    if value is None:
        return _ENCODED_NULL
    if isinstance(value, bool):
        raise TypeError("bool is not a RESP type; use int")
    if isinstance(value, int):
        cached = _SMALL_INTS.get(value)
        return cached if cached is not None else b":%d\r\n" % value
    if isinstance(value, SimpleString):
        return b"+" + _clean_line(value.value.decode("utf-8", "replace")) + CRLF
    if isinstance(value, RespError):
        return b"-" + _clean_line(value.message) + CRLF
    if isinstance(value, str):
        return encode(value.encode("utf-8"))
    if isinstance(value, (list, tuple)):
        parts = [b"*%d\r\n" % len(value)]
        parts.extend(encode(item) for item in value)
        return b"".join(parts)
    if value is NULL_ARRAY:
        return _ENCODED_NULL_ARRAY
    if isinstance(value, (bytearray, memoryview)):
        return encode(bytes(value))
    raise TypeError(f"cannot encode {type(value).__name__} as RESP")


def encode_command(args: list[bytes] | tuple[bytes, ...]) -> bytes:
    """Serialize a command (array of bulk strings), as clients and the AOF do."""
    parts = [b"*%d\r\n" % len(args)]
    for arg in args:
        if isinstance(arg, str):
            arg = arg.encode("utf-8")
        elif isinstance(arg, int) and not isinstance(arg, bool):
            arg = str(arg).encode()
        parts.append(b"$%d\r\n%s\r\n" % (len(arg), arg))
    return b"".join(parts)


# --------------------------------------------------------------------------
# Parsing helpers
# --------------------------------------------------------------------------


def _parse_length(raw: bytes | bytearray) -> int | None:
    """Parse a length/integer field strictly, like Redis' string2ll.

    Returns ``None`` when the text is not a canonical signed integer
    (no '+', no leading zeros, no spaces).
    """
    if not raw or len(raw) > 20:
        return None
    text = bytes(raw)
    digits = text[1:] if text[:1] == b"-" else text
    if not digits.isdigit() or not digits.isascii():
        return None
    if len(digits) > 1 and digits[:1] == b"0":
        return None
    if text == b"-0":
        return None
    return int(text)


# --------------------------------------------------------------------------
# Server side: request parser
# --------------------------------------------------------------------------


class RequestParser:
    """Incremental parser for client requests.

    Usage::

        parser.feed(data)
        while (args := parser.next_command()) is not None:
            handle(args)  # args is a list[bytes]

    ``next_command`` raises ``ProtocolError`` on malformed input. Progress on a
    partially received array is kept between calls, so a large command split
    over many TCP reads is parsed in linear time.

    With ``allow_inline=False`` only RESP arrays are accepted (used for the AOF).
    """

    def __init__(self, allow_inline: bool = True) -> None:
        self.allow_inline = allow_inline
        self._buf = bytearray()
        self._pos = 0
        self._args: list[bytes] | None = None  # array in progress
        self._remaining = 0  # elements still missing from that array
        self._bulk_len = -1  # length of the bulk string being read, -1 = header
        self._cmd_start = 0  # absolute offset where the current command began
        self._consumed = 0  # absolute offset of self._buf[0]
        self.completed_bytes = 0  # bytes of fully parsed commands so far

    def feed(self, data: bytes) -> None:
        if self._pos:
            # Drop bytes that were already parsed before buffering new ones.
            del self._buf[: self._pos]
            self._consumed += self._pos
            self._pos = 0
        self._buf += data

    def has_partial(self) -> bool:
        """True if some bytes of an unfinished command are buffered."""
        return self._args is not None or self._pos < len(self._buf)

    def _finish(self) -> None:
        self.completed_bytes = self._consumed + self._pos
        self._cmd_start = self.completed_bytes

    def next_command(self) -> list[bytes] | None:
        """Return the next complete command, or ``None`` if more data is needed."""
        while True:
            if self._args is None:
                if self._pos >= len(self._buf):
                    return None
                if self._buf[self._pos] == 0x2A:  # '*'
                    started = self._start_array()
                    if started is None:
                        return None
                    if not started:
                        continue  # empty or null array: nothing to run
                else:
                    if not self.allow_inline:
                        raise ProtocolError(
                            "expected '*', got '%s'" % chr(self._buf[self._pos])
                        )
                    args = self._parse_inline()
                    if args is None:
                        return None
                    if not args:
                        continue  # blank line
                    return args
            args = self._continue_array()
            if args is None:
                return None
            return args

    def _read_line(self, too_long: str) -> bytes | None:
        """Return the line at the current position (without CRLF) and advance."""
        end = self._buf.find(CRLF, self._pos)
        if end == -1:
            if len(self._buf) - self._pos > MAX_INLINE_LENGTH:
                raise ProtocolError(too_long)
            return None
        line = bytes(self._buf[self._pos : end])
        self._pos = end + 2
        return line

    def _start_array(self) -> bool | None:
        """Parse ``*N``. Returns None (need more), False (empty array) or True."""
        line = self._read_line("too big mbulk count string")
        if line is None:
            return None
        count = _parse_length(line[1:])
        if count is None or count > MAX_ARRAY_LENGTH:
            raise ProtocolError("invalid multibulk length")
        if count <= 0:
            self._finish()
            return False
        self._args = []
        self._remaining = count
        self._bulk_len = -1
        return True

    def _continue_array(self) -> list[bytes] | None:
        buf = self._buf
        args = self._args
        assert args is not None
        while self._remaining:
            if self._bulk_len == -1:
                if self._pos >= len(buf):
                    return None
                if buf[self._pos] != 0x24:  # '$'
                    raise ProtocolError("expected '$', got '%s'" % chr(buf[self._pos]))
                line = self._read_line("too big bulk count string")
                if line is None:
                    return None
                length = _parse_length(line[1:])
                if length is None or length < 0 or length > MAX_BULK_LENGTH:
                    raise ProtocolError("invalid bulk length")
                self._bulk_len = length
            end = self._pos + self._bulk_len
            if len(buf) < end + 2:
                return None
            if buf[end : end + 2] != CRLF:
                raise ProtocolError("expected CRLF after bulk string")
            args.append(bytes(buf[self._pos : end]))
            self._pos = end + 2
            self._bulk_len = -1
            self._remaining -= 1
        self._args = None
        self._finish()
        return args

    def _parse_inline(self) -> list[bytes] | None:
        end = self._buf.find(b"\n", self._pos)
        if end == -1:
            if len(self._buf) - self._pos > MAX_INLINE_LENGTH:
                raise ProtocolError("too big inline request")
            return None
        line = bytes(self._buf[self._pos : end])
        self._pos = end + 1
        self._finish()
        if line.endswith(b"\r"):
            line = line[:-1]
        return line.split()


# --------------------------------------------------------------------------
# Client side: generic RESP2 value parser
# --------------------------------------------------------------------------


class _Incomplete(Exception):
    pass


class ReplyParser:
    """Incremental parser for any RESP2 value (used by clients).

    ``get()`` returns the next value or the ``ReplyParser.NEED_MORE`` sentinel.
    Errors are returned (not raised) as ``RespError`` values.
    """

    NEED_MORE = object()

    def __init__(self) -> None:
        self._buf = bytearray()
        self._pos = 0

    def feed(self, data: bytes) -> None:
        if self._pos:
            del self._buf[: self._pos]
            self._pos = 0
        self._buf += data

    def get(self) -> object:
        start = self._pos
        try:
            value, self._pos = self._parse(self._pos, depth=0)
        except _Incomplete:
            self._pos = start
            return self.NEED_MORE
        return value

    def _line(self, pos: int) -> tuple[bytes, int]:
        end = self._buf.find(CRLF, pos)
        if end == -1:
            if len(self._buf) - pos > MAX_INLINE_LENGTH:
                raise ProtocolError("line too long")
            raise _Incomplete
        return bytes(self._buf[pos:end]), end + 2

    def _parse(self, pos: int, depth: int) -> tuple[object, int]:
        if depth > 512:
            raise ProtocolError("nesting too deep")
        if pos >= len(self._buf):
            raise _Incomplete
        prefix = self._buf[pos]
        line, pos = self._line(pos + 1)
        if prefix == 0x2B:  # '+'
            return SimpleString(line), pos
        if prefix == 0x2D:  # '-'
            return RespError(line.decode("utf-8", "replace")), pos
        if prefix == 0x3A:  # ':'
            number = _parse_length(line)
            if number is None:
                raise ProtocolError("invalid integer")
            return number, pos
        if prefix == 0x24:  # '$'
            length = _parse_length(line)
            if length is None or length < -1 or length > MAX_BULK_LENGTH:
                raise ProtocolError("invalid bulk length")
            if length == -1:
                return None, pos
            end = pos + length
            if len(self._buf) < end + 2:
                raise _Incomplete
            if self._buf[end : end + 2] != CRLF:
                raise ProtocolError("expected CRLF after bulk string")
            return bytes(self._buf[pos:end]), end + 2
        if prefix == 0x2A:  # '*'
            count = _parse_length(line)
            if count is None or count < -1 or count > MAX_ARRAY_LENGTH:
                raise ProtocolError("invalid multibulk length")
            if count == -1:
                return NULL_ARRAY, pos
            items = []
            for _ in range(count):
                item, pos = self._parse(pos, depth + 1)
                items.append(item)
            return items, pos
        raise ProtocolError("unexpected type byte %r" % chr(prefix))
