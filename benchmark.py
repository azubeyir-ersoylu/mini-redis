"""Measure SET/GET throughput of mini-redis with the redis-py client.

The script starts the server in a subprocess on a free port, runs each test a
few times and prints the median as a Markdown table, together with the CPU,
OS and Python version it ran on.

    python benchmark.py                 # in-memory only (--no-aof)
    python benchmark.py --aof everysec  # with AOF persistence
"""

from __future__ import annotations

import argparse
import os
import platform
import re
import statistics
import subprocess
import sys
import threading
import time

import redis

ROOT = os.path.dirname(os.path.abspath(__file__))
AOF_PATH = os.path.join(ROOT, "benchmark.aof")  # kept inside the project, removed afterwards


def cpu_name() -> str:
    if sys.platform == "win32":
        try:
            import winreg

            key = winreg.OpenKey(
                winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
            )
            return winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
        except OSError:
            pass
    elif sys.platform.startswith("linux"):
        try:
            with open("/proc/cpuinfo", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("model name"):
                        return line.split(":", 1)[1].strip()
        except OSError:
            pass
    elif sys.platform == "darwin":
        try:
            return subprocess.check_output(
                ["sysctl", "-n", "machdep.cpu.brand_string"], text=True
            ).strip()
        except (OSError, subprocess.CalledProcessError):
            pass
    return platform.processor() or "unknown"


def remove_with_retry(path: str) -> None:
    # Windows may keep the file locked for a moment after the server exits.
    for _ in range(50):
        try:
            os.remove(path)
            return
        except FileNotFoundError:
            return
        except PermissionError:
            time.sleep(0.1)


def start_server(aof: str | None) -> tuple[subprocess.Popen, int]:
    cmd = [sys.executable, "-m", "miniredis", "--port", "0"]
    if aof:
        cmd += ["--aof", AOF_PATH, "--appendfsync", aof]
    else:
        cmd += ["--no-aof"]
    proc = subprocess.Popen(cmd, cwd=ROOT, stderr=subprocess.PIPE, text=True)
    assert proc.stderr is not None
    for line in proc.stderr:  # the server logs its real port on startup
        match = re.search(r"Ready to accept connections on [\d.]+:(\d+)", line)
        if match:
            # Keep draining the log so the server never blocks on a full pipe.
            threading.Thread(target=proc.stderr.read, daemon=True).start()
            return proc, int(match.group(1))
    proc.kill()
    raise RuntimeError("server did not start")


def bench_plain(r: redis.Redis, op: str, n: int) -> float:
    keys = [f"key:{i}" for i in range(n)]
    start = time.perf_counter()
    if op == "SET":
        for key in keys:
            r.set(key, "value")
    else:
        for key in keys:
            r.get(key)
    return n / (time.perf_counter() - start)


def bench_pipeline(r: redis.Redis, op: str, n: int, batch: int) -> float:
    start = time.perf_counter()
    for base in range(0, n, batch):
        pipe = r.pipeline(transaction=False)
        if op == "SET":
            for i in range(base, base + batch):
                pipe.set(f"key:{i}", "value")
        else:
            for i in range(base, base + batch):
                pipe.get(f"key:{i}")
        pipe.execute()
    return n / (time.perf_counter() - start)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--requests", type=int, default=20_000, help="ops per plain run")
    parser.add_argument("--pipeline-requests", type=int, default=200_000, help="ops per pipelined run")
    parser.add_argument("--batch", type=int, default=100, help="commands per pipeline")
    parser.add_argument("--runs", type=int, default=3, help="runs per test; the median is reported")
    parser.add_argument("--aof", choices=["always", "everysec", "no"], help="enable AOF with this fsync policy")
    args = parser.parse_args()

    if os.path.exists(AOF_PATH):
        os.remove(AOF_PATH)
    proc, port = start_server(args.aof)
    try:
        r = redis.Redis(host="127.0.0.1", port=port, protocol=2)
        for i in range(1000):  # warm up
            r.set(f"warm:{i}", "v")
        tests = [
            ("SET", "plain", lambda: bench_plain(r, "SET", args.requests)),
            ("GET", "plain", lambda: bench_plain(r, "GET", args.requests)),
            (
                "SET",
                f"pipelined ({args.batch}/batch)",
                lambda: bench_pipeline(r, "SET", args.pipeline_requests, args.batch),
            ),
            (
                "GET",
                f"pipelined ({args.batch}/batch)",
                lambda: bench_pipeline(r, "GET", args.pipeline_requests, args.batch),
            ),
        ]
        rows = []
        for op, mode, fn in tests:
            results = [fn() for _ in range(args.runs)]
            rows.append((op, mode, statistics.median(results)))
            print(f"  {op} {mode}: " + ", ".join(f"{x:,.0f}" for x in results), file=sys.stderr)
        r.close()
    finally:
        proc.terminate()
        proc.wait(10)
        remove_with_retry(AOF_PATH)

    print()
    print(f"CPU: {cpu_name()}")
    print(f"OS: {platform.system()} {platform.release()} ({platform.version()})")
    print(f"Python: {platform.python_version()} ({platform.python_implementation()})")
    print(f"redis-py: {redis.__version__}")
    print(f"Persistence: {'AOF, appendfsync ' + args.aof if args.aof else 'none (--no-aof)'}")
    print(f"Single client, 127.0.0.1, median of {args.runs} runs")
    print()
    print("| Command | Mode | ops/sec |")
    print("|---|---|---:|")
    for op, mode, ops in rows:
        print(f"| {op} | {mode} | {ops:,.0f} |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
