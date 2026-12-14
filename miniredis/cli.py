"""A small interactive client, similar to redis-cli.

    python -m miniredis.cli --port 6380              # interactive prompt
    python -m miniredis.cli --port 6380 SET k v      # run one command

Arguments are split like a shell does, so quotes work: ``SET msg "hello world"``.
"""

from __future__ import annotations

import argparse
import shlex
import socket
import sys

from .protocol import NULL_ARRAY, ReplyParser, RespError, SimpleString, encode_command

__all__ = ["Client", "format_reply", "main"]


class Client:
    """Minimal blocking RESP2 client."""

    def __init__(self, host: str = "127.0.0.1", port: int = 6380, timeout: float = 10.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.parser = ReplyParser()

    def call(self, *args: bytes | str) -> object:
        self.sock.sendall(encode_command(list(args)))  # type: ignore[arg-type]
        while True:
            reply = self.parser.get()
            if reply is not ReplyParser.NEED_MORE:
                return reply
            data = self.sock.recv(65536)
            if not data:
                raise ConnectionError("server closed the connection")
            self.parser.feed(data)

    def close(self) -> None:
        self.sock.close()


def _quote(raw: bytes) -> str:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
        return '"' + "".join(c if " " <= c <= "~" else "\\x%02x" % ord(c) for c in text) + '"'
    out = []
    for c in text:
        if c in '"\\':
            out.append("\\" + c)
        elif c == "\n":
            out.append("\\n")
        elif c == "\r":
            out.append("\\r")
        elif c == "\t":
            out.append("\\t")
        elif not c.isprintable():
            out.extend("\\x%02x" % b for b in c.encode("utf-8"))
        else:
            out.append(c)
    return '"' + "".join(out) + '"'


def format_reply(value: object) -> str:
    """Render a reply the way redis-cli does."""
    if isinstance(value, SimpleString):
        return value.value.decode("utf-8", "replace")
    if isinstance(value, RespError):
        return f"(error) {value.message}"
    if isinstance(value, int):
        return f"(integer) {value}"
    if value is None or value is NULL_ARRAY:
        return "(nil)"
    if isinstance(value, bytes):
        return _quote(value)
    if isinstance(value, list):
        if not value:
            return "(empty array)"
        width = len(str(len(value)))
        lines = []
        for i, item in enumerate(value, 1):
            prefix = f"{i:>{width}}) "
            sub = format_reply(item).split("\n")
            lines.append(prefix + sub[0])
            lines.extend(" " * len(prefix) + line for line in sub[1:])
        return "\n".join(lines)
    return repr(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m miniredis.cli", description=__doc__.split("\n")[0])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("command", nargs="*", help="run a single command and exit")
    args = parser.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        # Never crash on characters the terminal encoding cannot show.
        sys.stdout.reconfigure(errors="backslashreplace")

    try:
        client = Client(args.host, args.port)
    except OSError as err:
        print(f"Could not connect to {args.host}:{args.port}: {err}", file=sys.stderr)
        return 1

    try:
        if args.command:
            reply = client.call(*args.command)
            print(format_reply(reply))
            return 1 if isinstance(reply, RespError) else 0

        prompt = f"{args.host}:{args.port}> "
        while True:
            try:
                line = input(prompt)
            except (EOFError, KeyboardInterrupt):
                print()
                return 0
            try:
                parts = shlex.split(line)
            except ValueError as err:
                print(f"(error) Invalid argument(s): {err}")
                continue
            if not parts:
                continue
            if parts[0].lower() in ("exit", "quit") and len(parts) == 1:
                client.call("QUIT")
                return 0
            print(format_reply(client.call(*parts)))
    except (ConnectionError, OSError) as err:
        print(f"Connection lost: {err}", file=sys.stderr)
        return 1
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
