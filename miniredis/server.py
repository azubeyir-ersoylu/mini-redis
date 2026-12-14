"""The asyncio TCP server.

Each connection gets a ``ClientConnection`` protocol object. Incoming bytes are
fed to its own ``RequestParser``; every complete command is executed right
away, inside ``data_received``, on the event loop thread. Because there is
only one thread and a handler never awaits, commands from different clients
never interleave: each command is atomic, as in Redis.

Replies for all commands found in one read are joined and written with a
single ``transport.write`` call, which keeps pipelining cheap.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from typing import Callable

from .commands import ClientState, CommandProcessor
from .expiry import active_expire_loop
from .persistence import AppendOnlyFile, load_aof
from .protocol import ProtocolError, RequestParser, RespError, encode
from .storage import Keyspace

__all__ = ["MiniRedisServer", "ClientConnection", "run_server"]

log = logging.getLogger(__name__)

_DISCONNECT_ERRORS = (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)


class ClientConnection(asyncio.Protocol):
    def __init__(self, server: MiniRedisServer) -> None:
        self.server = server
        self.parser = RequestParser()
        self.state = ClientState()
        self.transport: asyncio.Transport | None = None
        self.closing = False

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        self.server.clients.add(self)

    def data_received(self, data: bytes) -> None:
        if self.closing:
            return
        self.parser.feed(data)
        execute = self.server.processor.execute
        replies = []
        try:
            while (args := self.parser.next_command()) is not None:
                replies.append(encode(execute(args, self.state)))
                if self.state.close_requested:  # QUIT
                    self.closing = True
                    break
        except ProtocolError as err:
            replies.append(encode(RespError(f"ERR Protocol error: {err}")))
            self.closing = True
            peer = self.transport.get_extra_info("peername") if self.transport else None
            log.info("protocol error from %s: %s", peer, err)
        assert self.transport is not None
        if replies:
            self.transport.write(b"".join(replies))
        if self.closing:
            self.transport.close()  # sends buffered replies first

    def connection_lost(self, exc: Exception | None) -> None:
        # exc is set for abrupt disconnects such as ConnectionResetError;
        # that is normal client behaviour, not a server error.
        self.closing = True
        self.server.clients.discard(self)

    # Back-pressure: if a client pipelines faster than it reads replies,
    # stop reading its requests until the reply buffer drains.
    def pause_writing(self) -> None:
        if self.transport is not None and not self.transport.is_closing():
            self.transport.pause_reading()

    def resume_writing(self) -> None:
        if self.transport is not None and not self.transport.is_closing():
            self.transport.resume_reading()


def _is_disconnect(exc: object) -> bool:
    # WinError 64 (ERROR_NETNAME_DELETED): the client reset the connection
    # before Windows finished accepting it.
    return isinstance(exc, _DISCONNECT_ERRORS) or getattr(exc, "winerror", None) == 64


def _exception_handler(loop: asyncio.AbstractEventLoop, context: dict) -> None:
    # On Windows the proactor loop reports clients that vanish (RST) through
    # the loop's exception handler, partly from its own internal accept tasks.
    # They are harmless: log them quietly.
    if _is_disconnect(context.get("exception")):
        log.debug("client disconnected: %s", context.get("exception"))
        return
    loop.default_exception_handler(context)


class MiniRedisServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6380,
        aof_path: str | None = None,
        appendfsync: str = "everysec",
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.host = host
        self.port = port  # replaced by the real port after start() (useful with 0)
        self.aof_path = aof_path
        self.appendfsync = appendfsync
        self.keyspace = Keyspace(clock)
        self.processor = CommandProcessor(self.keyspace)
        self.aof: AppendOnlyFile | None = None
        self.clients: set[ClientConnection] = set()
        self._listener: socket.socket | None = None
        self._accept_task: asyncio.Task | None = None
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(_exception_handler)
        if self.aof_path:
            result = load_aof(self.aof_path, self.processor)
            log.info(
                "loaded %d commands from %s (%d keys)",
                result.commands,
                self.aof_path,
                len(self.keyspace),
            )
            self.aof = AppendOnlyFile(self.aof_path, self.appendfsync)
            self.processor.aof = self.aof
            self.aof.start()
        self._listener = _make_listener(self.host, self.port)
        self.port = self._listener.getsockname()[1]
        self._accept_task = loop.create_task(self._accept_loop(self._listener))
        self._tasks.append(loop.create_task(active_expire_loop(self.keyspace)))
        log.info("Ready to accept connections on %s:%d", self.host, self.port)

    async def _accept_loop(self, listener: socket.socket) -> None:
        # An own accept loop instead of loop.create_server(): on Windows the
        # proactor loop closes the listening socket for good when a client
        # resets its connection before the accept completes (WinError 64).
        # Here a failed accept only affects that one client.
        loop = asyncio.get_running_loop()
        while True:
            try:
                conn, _addr = await loop.sock_accept(listener)
            except OSError as err:
                if listener.fileno() == -1:
                    return  # listener closed: server is shutting down
                log.debug("accept failed: %s", err)
                if not _is_disconnect(err):
                    await asyncio.sleep(0.1)  # e.g. out of file descriptors: back off
                continue
            try:
                await loop.connect_accepted_socket(lambda: ClientConnection(self), conn)
            except OSError as err:
                log.debug("could not set up client connection: %s", err)
                conn.close()

    async def serve_forever(self) -> None:
        """Serve clients until this coroutine is cancelled."""
        assert self._accept_task is not None, "call start() first"
        await self._accept_task

    async def close(self) -> None:
        """Stop accepting clients, disconnect everyone, flush and close the AOF."""
        tasks = [t for t in [self._accept_task, *self._tasks] if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._accept_task = None
        self._tasks.clear()
        if self._listener is not None:
            self._listener.close()
            self._listener = None
        for client in list(self.clients):
            if client.transport is not None:
                client.transport.close()
        await asyncio.sleep(0)  # let the transports finish closing
        if self.aof is not None:
            self.aof.close()


def _make_listener(host: str, port: int) -> socket.socket:
    family = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE)[0][0]
    # socket.create_server sets SO_REUSEADDR on POSIX only (on Windows it would
    # let another process steal the port), like asyncio does.
    listener = socket.create_server((host, port), family=family, backlog=511)
    listener.setblocking(False)
    return listener


async def run_server(server: MiniRedisServer) -> None:
    """Start ``server`` and serve until cancelled, then shut it down cleanly."""
    await server.start()
    try:
        await server.serve_forever()
    finally:
        await server.close()
