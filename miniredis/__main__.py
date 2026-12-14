"""Command-line entry point: ``python -m miniredis [options]``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from . import __version__
from .persistence import FSYNC_POLICIES, AOFError
from .server import MiniRedisServer, run_server

log = logging.getLogger("miniredis")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m miniredis",
        description="A Redis-compatible in-memory key-value server.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="address to bind (default: 127.0.0.1)")
    parser.add_argument(
        "--port", type=int, default=6380, help="TCP port, 0 picks a free one (default: 6380)"
    )
    parser.add_argument(
        "--aof", default="appendonly.aof", help="append-only file path (default: appendonly.aof)"
    )
    parser.add_argument("--no-aof", action="store_true", help="disable persistence")
    parser.add_argument(
        "--appendfsync",
        choices=FSYNC_POLICIES,
        default="everysec",
        help="when to fsync the AOF (default: everysec)",
    )
    parser.add_argument(
        "--loglevel", default="info", choices=["debug", "info", "warning", "error"]
    )
    parser.add_argument("--version", action="version", version=f"mini-redis {__version__}")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.loglevel.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    server = MiniRedisServer(
        host=args.host,
        port=args.port,
        aof_path=None if args.no_aof else args.aof,
        appendfsync=args.appendfsync,
    )
    try:
        asyncio.run(run_server(server))
    except KeyboardInterrupt:
        log.info("received Ctrl+C, shutting down")
    except AOFError as err:
        log.error("cannot load the AOF: %s", err)
        return 1
    except OSError as err:
        log.error("server error: %s", err)
        return 1
    finally:
        # run_server() closes the AOF on a normal shutdown; this covers the
        # case where Ctrl+C interrupted the loop before that cleanup ran.
        if server.aof is not None:
            server.aof.close()
    log.info("bye")
    return 0


if __name__ == "__main__":
    sys.exit(main())
