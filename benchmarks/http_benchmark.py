"""Benchmark a private MemKV process on loopback using the Python standard library."""

import argparse
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
import math
import multiprocessing
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


KEYS = 64
WARMUP = 100
HEADERS = {"Content-Type": "application/json"}
GETS = [f"/get?key=bench-{i}" for i in range(KEYS)]
SETS = [json.dumps({"key": f"bench-{i}", "value": i}).encode() for i in range(KEYS)]


def request(connection, method, path, body=None):
    connection.request(method, path, body, HEADERS)
    response = connection.getresponse()
    payload = response.read()
    if response.status != 200:
        raise RuntimeError(f"{method} {path} returned HTTP {response.status}: {payload!r}")
    return json.loads(payload)


def client(port, worker, count, mixed, barrier):
    latencies = []
    with closing(HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
        for index in range(WARMUP):
            request(connection, "GET", GETS[index % KEYS])
        barrier.wait()
        start = time.perf_counter_ns()
        for index in range(count):
            key = (worker + index) % KEYS
            write = mixed and (index + worker) % 5 == 0
            before = time.perf_counter_ns()
            if write:
                result = request(connection, "POST", "/set", SETS[key])
            else:
                result = request(connection, "GET", GETS[key])
            latencies.append(time.perf_counter_ns() - before)
            if result.get("status") != "ok" or (not write and result.get("value") != key):
                raise RuntimeError(f"Unexpected response: {result}")
        end = time.perf_counter_ns()
    return start, end, latencies


def measure(port, clients, requests, mixed):
    with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        for body in SETS:
            request(connection, "POST", "/set", body)

    # Separate processes let each client make progress independently of Python's GIL.
    with multiprocessing.Manager() as manager, ProcessPoolExecutor(clients) as pool:
        barrier = manager.Barrier(clients, timeout=20)
        jobs = [pool.submit(client, port, i, requests // clients, mixed, barrier)
                for i in range(clients)]
        runs = [job.result() for job in jobs]

    with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        stats = request(connection, "GET", "/metrics")
    reads = requests * 4 // 5 if mixed else requests
    if stats["hits"] != reads + WARMUP * clients or stats["misses"] or stats["size"] != KEYS:
        raise RuntimeError(f"Unexpected cache counters: {stats}")

    elapsed = max(end for _, end, _ in runs) - min(start for start, _, _ in runs)
    samples = sorted(latency for _, _, times in runs for latency in times)
    percentiles = [samples[math.ceil(p * len(samples) / 100) - 1] / 1e6 for p in (50, 95, 99)]
    return requests * 1e9 / elapsed, *percentiles


def benchmark(server, clients, requests, mixed):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as directory:
        env = dict(os.environ, PORT=str(port), MEMKV_CAPACITY="100", MEMKV_MAX_BYTES="0",
                   MEMKV_WAL_SYNC="async", MEMKV_WAL_QUEUE_BYTES="8388608",
                   MEMKV_LFU_DECAY_SECONDS="60")
        process = subprocess.Popen([server], cwd=directory, env=env,
                                   stdout=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("Benchmark server exited during startup")
                try:
                    with closing(HTTPConnection("127.0.0.1", port, timeout=3)) as connection:
                        request(connection, "GET", "/health")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise RuntimeError("Benchmark server failed to become ready")
            return measure(port, clients, requests, mixed)
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path, help="Path to the cache_server executable")
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4, 8])
    parser.add_argument("--requests", type=int, default=10000, help="Total requests per row")
    args = parser.parse_args()
    for clients in args.clients:
        if clients < 1 or args.requests <= 0 or args.requests % (5 * clients):
            parser.error("Use positive counts with --requests divisible by 5 times each client count")

    print("workload    clients   requests     req/s   p50(ms)   p95(ms)   p99(ms)")
    for mixed in (False, True):
        for clients in args.clients:
            rate, p50, p95, p99 = benchmark(args.server.resolve(), clients, args.requests, mixed)
            label = "80/20" if mixed else "GET"
            print(f"{label:<10} {clients:8} {args.requests:10} {rate:9.0f}"
                  f" {p50:9.3f} {p95:9.3f} {p99:9.3f}", flush=True)


if __name__ == "__main__":
    main()
