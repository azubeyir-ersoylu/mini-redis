"""Append-only file (AOF) persistence.

Every write command that changed the dataset is appended to the file in RESP
format. On startup the file is replayed through the normal command handlers,
which rebuilds the dataset.

Relative expiry times are rewritten to absolute ones by the command handlers
before they reach this module (``SET k v EX 10`` is logged as ``SET k v`` plus
``PEXPIREAT k <unix ms>``), so a replay hours later still expires keys at the
right moment.

``appendfsync`` controls durability:

* ``always``   - write and fsync after every command (safest, slowest)
* ``everysec`` - write after every command, fsync once per second in a
  background task (at most ~1 second of writes lost on power failure)
* ``no``       - write after every command, never fsync; the OS decides when
  data reaches the disk
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .protocol import ProtocolError, RequestParser, RespError, encode_command

if TYPE_CHECKING:
    from .commands import CommandProcessor

__all__ = ["AppendOnlyFile", "AOFError", "LoadResult", "load_aof", "FSYNC_POLICIES"]

log = logging.getLogger(__name__)

FSYNC_POLICIES = ("always", "everysec", "no")
_READ_CHUNK = 1024 * 1024


class AOFError(Exception):
    """The AOF is corrupt (not just truncated) and cannot be loaded."""


class AppendOnlyFile:
    def __init__(self, path: str, fsync: str = "everysec") -> None:
        if fsync not in FSYNC_POLICIES:
            raise ValueError(f"appendfsync must be one of {FSYNC_POLICIES}, not {fsync!r}")
        self.path = path
        self.fsync_policy = fsync
        self._file = open(path, "ab")
        self._dirty = False  # written but not yet fsynced
        self._task: asyncio.Task | None = None
        self.closed = False

    def append(self, args: list[bytes]) -> None:
        """Append one command. The bytes are handed to the OS immediately."""
        self._file.write(encode_command(args))
        self._file.flush()
        if self.fsync_policy == "always":
            os.fsync(self._file.fileno())
        else:
            self._dirty = True

    def fsync(self) -> None:
        """Flush and fsync whatever has been written so far."""
        if self.closed:
            return
        self._file.flush()
        if self._dirty:
            os.fsync(self._file.fileno())
            self._dirty = False

    def start(self) -> None:
        """Start the once-per-second fsync task (``everysec`` only).

        Must be called from inside a running event loop.
        """
        if self.fsync_policy == "everysec" and self._task is None:
            self._task = asyncio.get_running_loop().create_task(self._fsync_every_second())

    async def _fsync_every_second(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            try:
                self.fsync()
            except OSError:
                log.exception("AOF fsync failed")

    def close(self) -> None:
        """Flush, fsync and close the file. Safe to call more than once."""
        if self.closed:
            return
        if self._task is not None:
            self._task.cancel()
            self._task = None
        try:
            self._file.flush()
            os.fsync(self._file.fileno())
        finally:
            self._file.close()
            self.closed = True


@dataclass
class LoadResult:
    commands: int = 0
    truncated: bool = False  # an incomplete last command was dropped


def load_aof(path: str, processor: CommandProcessor) -> LoadResult:
    """Replay the AOF at ``path`` through ``processor``.

    ``processor`` must not have an AOF attached, so replayed commands are not
    logged again. While loading, expiry is paused (``db.loading``); keys whose
    absolute expiry time has already passed are removed at the end.

    If the last command is incomplete (for example the server was killed in
    the middle of a write), a warning is logged, the incomplete tail is cut off
    the file and loading succeeds. Any other malformed content raises
    ``AOFError``.
    """
    result = LoadResult()
    if not os.path.exists(path):
        return result
    if processor.aof is not None:
        raise ValueError("replay must not use a processor that writes to the AOF")

    db = processor.db
    parser = RequestParser(allow_inline=False)
    db.loading = True
    try:
        with open(path, "rb") as f:
            while chunk := f.read(_READ_CHUNK):
                parser.feed(chunk)
                while True:
                    try:
                        args = parser.next_command()
                    except ProtocolError as err:
                        raise AOFError(
                            f"bad file format reading the append only file {path!r} "
                            f"near byte {parser.completed_bytes}: {err}"
                        ) from err
                    if args is None:
                        break
                    reply = processor.execute(args)
                    if isinstance(reply, RespError):
                        if reply.message.startswith("ERR unknown command"):
                            raise AOFError(f"unknown command in append only file: {reply.message}")
                        log.warning("AOF command %r failed during replay: %s", args[0], reply.message)
                    result.commands += 1
        if parser.has_partial():
            valid = parser.completed_bytes
            log.warning(
                "AOF %r ends with an incomplete command; ignoring the last %d bytes "
                "and truncating the file to %d bytes",
                path,
                os.path.getsize(path) - valid,
                valid,
            )
            os.truncate(path, valid)
            result.truncated = True
    finally:
        db.loading = False
    db.purge_expired()
    return result
