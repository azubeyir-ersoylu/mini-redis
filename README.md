# mini-redis

A Redis-compatible in-memory key-value server built from scratch in Python with asyncio, RESP2 and AOF persistence.

The official Redis client library, [redis-py](https://github.com/redis/redis-py), connects to it and runs commands unchanged. The integration test suite uses redis-py to prove it.

[![tests](../../actions/workflows/tests.yml/badge.svg)](../../actions/workflows/tests.yml)

## Features

- **RESP2 wire protocol**: simple strings, errors, integers, bulk strings, null bulk, arrays and null arrays. The incremental parser handles commands split across TCP packets, many pipelined commands in one packet, inline commands (`PING\r\n`) and binary-safe values.
- **Strings and lists** with Redis' semantics, error messages and edge cases (`SET ... EX/PX NX/XX`, 64-bit `INCR` overflow checks, negative `LRANGE` indexes, `LPOP key count`, ...).
- **Key expiry** like real Redis: lazy expiry on every access, plus an active expiry cycle that samples keys every 100 ms and never blocks the event loop for more than 25 ms.
- **AOF persistence** with `appendfsync always | everysec | no`. Relative TTLs are logged as absolute timestamps; a truncated last command (for example after a crash) is detected and ignored on startup.
- **asyncio TCP server**: many concurrent clients, each command atomic, clean shutdown on Ctrl+C, robust against clients that disconnect abruptly (also on Windows).
- **Standard library only**: the server has no third-party dependencies. pytest and redis-py are only needed for tests and the benchmark.
- Small interactive **CLI client** (`python -m miniredis.cli`).

## Supported commands

| Group | Command | Notes |
|---|---|---|
| Connection | `PING [message]` | |
| | `ECHO message` | |
| | `SELECT index` | only database 0 exists; other indexes reply `ERR DB index is out of range` |
| | `QUIT` | replies `OK`, then closes the connection |
| | `CLIENT SETNAME name` / `CLIENT GETNAME` / `CLIENT SETINFO attr value` | `SETINFO` accepts `LIB-NAME` and `LIB-VER` (sent by redis-py on connect) |
| | `COMMAND` | replies with an empty array |
| Generic | `DEL key [key ...]` | |
| | `EXISTS key [key ...]` | a key given twice is counted twice |
| | `KEYS pattern` | Redis glob rules: `*`, `?`, `[abc]`, `[^abc]`, `[a-z]`, `\` escape |
| | `TYPE key` | `string`, `list` or `none` |
| | `FLUSHDB [ASYNC\|SYNC]` | |
| | `DBSIZE` | |
| Strings | `SET key value [EX seconds \| PX milliseconds] [NX \| XX]` | a plain `SET` removes an existing TTL; unmet `NX`/`XX` replies null |
| | `GET key` / `MGET key [key ...]` | |
| | `MSET key value [key value ...]` | |
| | `APPEND key value` | keeps the TTL |
| | `INCR` / `DECR` / `INCRBY` / `DECRBY` | signed 64-bit, keep the TTL |
| Expiry | `EXPIRE key seconds` / `PEXPIRE key ms` / `PEXPIREAT key unix-ms` | a time ≤ now deletes the key |
| | `TTL key` / `PTTL key` | `-1` = no expiry, `-2` = no such key |
| | `PERSIST key` | |
| Lists | `LPUSH key value [value ...]` / `RPUSH key value [value ...]` | `LPUSH l a b c` gives `c b a` |
| | `LPOP key [count]` / `RPOP key [count]` | with a count: array reply, null array for a missing key |
| | `LLEN key` | |
| | `LRANGE key start stop` | negative and out-of-range indexes as in Redis |

Command names are case-insensitive. Errors use Redis' wording, for example:

```
ERR unknown command 'FOO', with args beginning with: 'bar'
ERR wrong number of arguments for 'get' command
WRONGTYPE Operation against a key holding the wrong kind of value
ERR value is not an integer or out of range
ERR syntax error
```

## Architecture

```mermaid
flowchart LR
    C[Client<br/>redis-py / CLI] -->|TCP| S[server.py<br/>asyncio protocol]
    S -->|bytes| P[protocol.py<br/>RESP2 parser]
    P -->|command args| H[commands.py<br/>command table + handlers]
    H <-->|read / write| K[(storage.py<br/>keyspace + TTLs)]
    H -->|successful writes| A[persistence.py<br/>AOF]
    X[expiry.py<br/>lazy + active expiry] --> K
    H -->|reply value| E[protocol.py<br/>RESP2 serializer]
    E -->|reply bytes| C
```

| File | Purpose |
|---|---|
| `miniredis/protocol.py` | RESP2 serializer, incremental request parser (arrays and inline commands), generic reply parser |
| `miniredis/storage.py` | `Keyspace` (keys and values are `bytes`, lists are `collections.deque`) and the expiry table |
| `miniredis/glob.py` | Redis glob matcher on bytes, used by `KEYS` |
| `miniredis/commands.py` | command table with arity checks, all handlers, AOF propagation |
| `miniredis/expiry.py` | lazy expiry and the active expiry cycle |
| `miniredis/persistence.py` | AOF writer with fsync policies and the replay on startup |
| `miniredis/server.py` | asyncio TCP server and per-client protocol |
| `miniredis/__main__.py` | command-line entry point |
| `miniredis/cli.py` | interactive client |
| `benchmark.py` | throughput benchmark with redis-py |

## Quick start

Requires Python 3.10 or newer. The server itself needs nothing else.

```bash
python -m miniredis --port 6380 --aof appendonly.aof --appendfsync everysec
```

Options:

| Option | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | address to bind |
| `--port` | `6380` | TCP port (`0` picks a free one); 6380 avoids clashing with a real Redis on 6379 |
| `--aof` | `appendonly.aof` | append-only file |
| `--appendfsync` | `everysec` | `always`, `everysec` or `no` |
| `--no-aof` | | run purely in memory |
| `--loglevel` | `info` | `debug`, `info`, `warning`, `error` |

Stop the server with Ctrl+C; the AOF is flushed and closed.

For the tests, the benchmark and the redis-py examples, install the development requirements into a virtual environment:

```bash
python -m venv .venv
# Windows
.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
# Linux / macOS
.venv/bin/python -m pip install -r requirements-dev.txt
```

## Example session

### With redis-py

```python
import redis

r = redis.Redis(host="localhost", port=6380, protocol=2, decode_responses=True)
print(r.ping())                                # True
print(r.set("user:1:name", "Zübeyir"))         # True
print(r.get("user:1:name"))                    # Zübeyir
print(r.set("session", "abc123", ex=60))       # True
print(r.ttl("session"))                        # 60
print(r.rpush("queue", "job1", "job2", "job3"))  # 3
print(r.lpop("queue"))                         # job1
print(r.lrange("queue", 0, -1))                # ['job2', 'job3']
print(r.incr("visits"))                        # 1

pipe = r.pipeline(transaction=False)
for i in range(3):
    pipe.incr("visits")
print(pipe.execute())                          # [2, 3, 4]
print(r.keys("*"))                             # ['user:1:name', 'session', 'queue', 'visits']
```

Two redis-py settings matter:

- `protocol=2`: redis-py 8 starts every connection with `HELLO 3` (RESP3). mini-redis speaks RESP2 only and answers `HELLO` with "unknown command". redis-py 8.2 and newer then fall back to RESP2 automatically but log a warning; 8.0 and 8.1 give up. Passing `protocol=2` avoids both. redis-py 7 and older use RESP2 by default.
- `pipeline(transaction=False)`: by default redis-py wraps pipelines in `MULTI`/`EXEC`, which mini-redis does not implement. Plain pipelining works.

### With the CLI

```text
$ python -m miniredis.cli --port 6380
127.0.0.1:6380> SET greeting "hello world"
OK
127.0.0.1:6380> GET greeting
"hello world"
127.0.0.1:6380> RPUSH colors red green blue
(integer) 3
127.0.0.1:6380> LRANGE colors 0 -1
1) "red"
2) "green"
3) "blue"
127.0.0.1:6380> EXPIRE greeting 100
(integer) 1
127.0.0.1:6380> TTL greeting
(integer) 100
127.0.0.1:6380> INCR greeting
(error) ERR value is not an integer or out of range
127.0.0.1:6380> GET nope
(nil)
127.0.0.1:6380> quit
```

A single command also works: `python -m miniredis.cli --port 6380 DBSIZE`.

## Running the tests

```bash
python -m pytest            # use the venv's python, e.g. .venv\Scripts\python.exe -m pytest
```

The suite has about 200 tests:

- **Unit tests**: RESP parser (packets split at every byte, pipelining, inline commands, binary data, UTF-8 such as `Zübeyir`, malformed input and size limits), glob matcher, every command and its edge cases and error replies, lazy and active expiry (with a fake clock), AOF writing, fsync policies and replay (restart with TTLs, truncated last command, corrupt file).
- **Integration tests**: a fixture starts the server on port 0 in a background thread and reads the real port. The tests then use redis-py for strings, lists, errors, pipelines, a 5 MB value, expiry, 25 concurrent clients incrementing a shared counter (no lost updates), raw protocol errors, abrupt TCP resets, a restart with the AOF, and the command-line server, CLI and Ctrl+C shutdown in subprocesses.

GitHub Actions runs the suite on Ubuntu and Windows with Python 3.10, 3.11 and 3.12 (`.github/workflows/tests.yml`).

## Benchmark

`benchmark.py` starts the server in a subprocess and measures SET and GET with one redis-py client over 127.0.0.1: 20,000 plain requests (one round trip each) and 200,000 pipelined requests (batches of 100). Each test runs 3 times and the median is reported.

```bash
python benchmark.py                 # in memory (--no-aof)
python benchmark.py --aof everysec  # with AOF persistence
```

Measured on 2026-12-14:

- CPU: AMD Ryzen 7 8845HS w/ Radeon 780M Graphics (laptop)
- OS: Windows 11 (10.0.26300)
- Python: 3.14.4 (CPython), redis-py 8.2.1

| Command | Mode | ops/sec, no AOF | ops/sec, AOF everysec |
|---|---|---:|---:|
| SET | plain | 5,123 | 6,056 |
| GET | plain | 5,386 | 5,452 |
| SET | pipelined (100/batch) | 39,792 | 28,302 |
| GET | pipelined (100/batch) | 49,454 | 50,125 |

The numbers vary between runs on this laptop. An earlier no-AOF run on the same day and machine measured 9,546 (SET plain), 10,519 (GET plain), 58,387 (SET pipelined) and 73,653 (GET pipelined) ops/sec. Plain requests are bound by the round-trip time and by the pure-Python client; pipelining removes most of that. With the AOF, every write is also encoded and handed to the OS, so pipelined SET is slower while GET is unchanged. A real Redis is much faster; the point of this project is correctness and clarity, not speed.

## Design notes

### Single-threaded atomicity

All client connections are served by one asyncio event loop. When bytes arrive, the connection's parser extracts every complete command and each one is executed right away in `data_received`, synchronously, before control returns to the event loop. A handler never awaits, so two commands can never interleave: every command is atomic, as in Redis, without locks. Replies for all commands from one read are joined and sent with a single write, which makes pipelining cheap. If a client sends faster than it reads, the server pauses reading from that client until its reply buffer drains (back-pressure).

On Windows, asyncio's `loop.create_server` closes the listening socket for good if a client resets its connection before the accept completes (`WinError 64`). mini-redis therefore runs its own accept loop with `loop.sock_accept` and `loop.connect_accepted_socket`, where a failed accept only affects that one client.

### Expiry

TTLs are stored as absolute Unix times in milliseconds, in a separate table from the values.

- **Lazy expiry**: every key lookup first checks the TTL and deletes the key if it has passed. No command (`GET`, `EXISTS`, `KEYS`, `TYPE`, `TTL`, `DBSIZE`, ...) can see an expired key.
- **Active expiry**: keys that are never read again would stay in memory forever, so every 100 ms a background task samples up to 20 random keys that have a TTL and deletes the expired ones. If more than 25% of the sample was expired, it samples again; one cycle stops after 25 ms at the latest so clients are never blocked for long. The expiry table keeps a list of its keys next to the dict (swap-remove on delete), so drawing a random sample is O(sample size) instead of O(keys).

### AOF persistence

- Only write commands that ran successfully and changed something are appended, in RESP format, after the command finished.
- Relative times become absolute: `SET k v EX 10` is logged as `SET k v` + `PEXPIREAT k <unix-ms>`, `EXPIRE`/`PEXPIRE` as `PEXPIREAT`, and an `EXPIRE` with a time ≤ now as `DEL`. Replaying the file later expires keys at the original moment.
- `appendfsync always` fsyncs after every write. `everysec` writes every command to the OS immediately, and a background task fsyncs once per second. `no` never fsyncs and leaves flushing to the OS.
- On startup the file is replayed through the same command handlers, without logging again. During the replay expiry is paused (as in Redis), so every command is applied to exactly the state it was logged against. For example, an `INCR` on a key that had a TTL at the time is not turned into a new key without a TTL. Afterwards all keys whose time has passed are deleted, so expired keys stay deleted.
- If the last command in the file is incomplete (the process died mid-write), a warning is logged, the incomplete tail is cut off the file and the server starts normally. Any other corruption stops the startup with an error instead of silently losing data.

## Limitations compared to real Redis

- Only strings and lists; no hashes, sets, sorted sets, streams, bitmaps or HyperLogLogs.
- Only RESP2. `HELLO` is not implemented (see the redis-py notes above).
- No transactions (`MULTI`/`EXEC`/`WATCH`), pub/sub, Lua scripting, blocking commands (`BLPOP`) or `SCAN`.
- A single database (0); `SELECT` with another index fails.
- No authentication, ACLs, TLS, replication or cluster mode.
- No RDB snapshots and no AOF rewrite, so the AOF only grows.
- `EXPIRE` options (`NX`, `XX`, `GT`, `LT`) and `SET` options other than `EX`/`PX`/`NX`/`XX` (`KEEPTTL`, `GET`, `EXAT`, `PXAT`) are not supported.
- `COMMAND` returns an empty array instead of command metadata.
- Inline commands are split on whitespace only; quoting inside inline commands is not supported. Inline lines are limited to 64 KB.
- `DBSIZE` never counts expired keys, while Redis may count expired keys that have not been reclaimed yet.
- No memory limit or eviction policy.
- Much lower throughput than Redis (pure Python, one thread).

## License

MIT, see [LICENSE](LICENSE).

Not affiliated with Redis Ltd. Redis is a registered trademark of Redis Ltd.; it is used here only to describe protocol compatibility.
