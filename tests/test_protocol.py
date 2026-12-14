import re

import pytest

from miniredis.protocol import (
    MAX_ARRAY_LENGTH,
    MAX_BULK_LENGTH,
    NULL_ARRAY,
    OK,
    ProtocolError,
    ReplyParser,
    RequestParser,
    RespError,
    SimpleString,
    encode,
    encode_command,
)


def parse_all(parser):
    out = []
    while (cmd := parser.next_command()) is not None:
        out.append(cmd)
    return out


# ---------------------------------------------------------------- serializer


@pytest.mark.parametrize(
    "value, expected",
    [
        (OK, b"+OK\r\n"),
        (SimpleString("PONG"), b"+PONG\r\n"),
        (RespError("ERR syntax error"), b"-ERR syntax error\r\n"),
        (0, b":0\r\n"),
        (-2, b":-2\r\n"),
        (9223372036854775807, b":9223372036854775807\r\n"),
        (b"bar", b"$3\r\nbar\r\n"),
        (b"", b"$0\r\n\r\n"),
        (None, b"$-1\r\n"),
        ([], b"*0\r\n"),
        (NULL_ARRAY, b"*-1\r\n"),
        ([b"a", None, 1], b"*3\r\n$1\r\na\r\n$-1\r\n:1\r\n"),
        ([[b"x"], []], b"*2\r\n*1\r\n$1\r\nx\r\n*0\r\n"),
    ],
)
def test_encode(value, expected):
    assert encode(value) == expected


def test_encode_utf8_and_binary():
    assert encode("Zübeyir") == b"$8\r\nZ\xc3\xbcbeyir\r\n"
    assert encode(b"\x00\r\n\xff") == b"$4\r\n\x00\r\n\xff\r\n"


def test_encode_error_strips_newlines():
    assert encode(RespError("ERR a\r\nb")) == b"-ERR a  b\r\n"


def test_encode_rejects_unknown_types():
    with pytest.raises(TypeError):
        encode(1.5)
    with pytest.raises(TypeError):
        encode(True)


def test_encode_command():
    assert encode_command([b"SET", "k", 10]) == b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n10\r\n"


# ------------------------------------------------------------ request parser


def test_single_command():
    p = RequestParser()
    p.feed(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n")
    assert parse_all(p) == [[b"GET", b"foo"]]
    assert not p.has_partial()


def test_command_split_at_every_byte():
    raw = b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n"
    p = RequestParser()
    commands = []
    for i in range(len(raw)):
        p.feed(raw[i : i + 1])
        commands += parse_all(p)
        if i < len(raw) - 1:
            assert commands == []
            assert p.has_partial()
    assert commands == [[b"SET", b"hello", b"world"]]


def test_pipelined_commands_in_one_packet():
    raw = encode_command([b"SET", b"a", b"1"]) + encode_command([b"GET", b"a"]) + b"PING\r\n"
    p = RequestParser()
    p.feed(raw)
    assert parse_all(p) == [[b"SET", b"a", b"1"], [b"GET", b"a"], [b"PING"]]


def test_pipeline_split_across_packets():
    raw = b"".join(encode_command([b"INCR", b"n%d" % i]) for i in range(50))
    p = RequestParser()
    commands = []
    for i in range(0, len(raw), 7):
        p.feed(raw[i : i + 7])
        commands += parse_all(p)
    assert commands == [[b"INCR", b"n%d" % i] for i in range(50)]


def test_inline_commands():
    p = RequestParser()
    p.feed(b"PING\r\nSET  key   value\r\nECHO hi\n\r\n")
    assert parse_all(p) == [[b"PING"], [b"SET", b"key", b"value"], [b"ECHO", b"hi"]]


def test_inline_split():
    p = RequestParser()
    p.feed(b"PI")
    assert parse_all(p) == []
    p.feed(b"NG\r")
    assert parse_all(p) == []
    p.feed(b"\n")
    assert parse_all(p) == [[b"PING"]]


def test_binary_safe_bulk():
    value = bytes(range(256)) + b"\r\n*1\r\n"
    p = RequestParser()
    p.feed(encode_command([b"SET", b"bin", value]))
    assert parse_all(p) == [[b"SET", b"bin", value]]


def test_utf8_bulk():
    name = "Zübeyir".encode()
    p = RequestParser()
    p.feed(encode_command([b"SET", b"name", name]))
    assert parse_all(p) == [[b"SET", b"name", name]]
    assert len(name) == 8  # bulk lengths count bytes, not characters


def test_empty_and_null_arrays_are_ignored():
    p = RequestParser()
    p.feed(b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n")
    assert parse_all(p) == [[b"PING"]]


def test_empty_bulk_string():
    p = RequestParser()
    p.feed(b"*2\r\n$4\r\nECHO\r\n$0\r\n\r\n")
    assert parse_all(p) == [[b"ECHO", b""]]


def test_completed_bytes_tracks_whole_commands():
    first = encode_command([b"SET", b"a", b"1"])
    p = RequestParser(allow_inline=False)
    p.feed(first + b"*2\r\n$3\r\nGET")
    assert parse_all(p) == [[b"SET", b"a", b"1"]]
    assert p.completed_bytes == len(first)
    assert p.has_partial()


@pytest.mark.parametrize(
    "raw, message",
    [
        (b"*abc\r\n", "invalid multibulk length"),
        (b"*+1\r\n", "invalid multibulk length"),
        (b"*%d\r\n" % (MAX_ARRAY_LENGTH + 1), "invalid multibulk length"),
        (b"*1\r\n$-1\r\n", "invalid bulk length"),
        (b"*1\r\n$x\r\n", "invalid bulk length"),
        (b"*1\r\n$%d\r\n" % (MAX_BULK_LENGTH + 1), "invalid bulk length"),
        (b"*1\r\n:1\r\n", "expected '$', got ':'"),
        (b"*1\r\n$3\r\nGETXX", "expected CRLF after bulk string"),
    ],
)
def test_malformed_input(raw, message):
    p = RequestParser()
    p.feed(raw)
    with pytest.raises(ProtocolError, match=re.escape(message)):
        parse_all(p)


def test_commands_before_malformed_input_are_returned():
    p = RequestParser()
    p.feed(b"*1\r\n$4\r\nPING\r\n*x\r\n")
    assert p.next_command() == [b"PING"]
    with pytest.raises(ProtocolError):
        p.next_command()


def test_max_bulk_length_is_accepted_as_header():
    p = RequestParser()
    p.feed(b"*1\r\n$%d\r\nabc" % MAX_BULK_LENGTH)
    assert p.next_command() is None  # waiting for the body, not an error
    assert p.has_partial()


def test_too_long_inline_request():
    p = RequestParser()
    p.feed(b"A" * (64 * 1024 + 1))
    with pytest.raises(ProtocolError, match="too big inline request"):
        p.next_command()


def test_inline_disabled():
    p = RequestParser(allow_inline=False)
    p.feed(b"PING\r\n")
    with pytest.raises(ProtocolError):
        p.next_command()


# -------------------------------------------------------------- reply parser


def test_reply_parser_round_trip():
    values = [
        OK,
        RespError("WRONGTYPE Operation against a key holding the wrong kind of value"),
        42,
        -7,
        b"Z\xc3\xbcbeyir",
        b"",
        None,
        [b"a", [1, None], []],
        NULL_ARRAY,
    ]
    raw = b"".join(encode(v) for v in values)
    p = ReplyParser()
    got = []
    for i in range(len(raw)):  # byte by byte
        p.feed(raw[i : i + 1])
        while (v := p.get()) is not ReplyParser.NEED_MORE:
            got.append(v)
    assert got == values


def test_reply_parser_needs_more():
    p = ReplyParser()
    p.feed(b"*2\r\n$1\r\na\r\n")
    assert p.get() is ReplyParser.NEED_MORE
    p.feed(b":5\r\n")
    assert p.get() == [b"a", 5]


def test_reply_parser_malformed():
    p = ReplyParser()
    p.feed(b"?what\r\n")
    with pytest.raises(ProtocolError):
        p.get()
