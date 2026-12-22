"""Exercise the HTTP API and POSIX shutdown signals against an isolated server."""

from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import resource
import signal
import socket
import subprocess
import sys
import tempfile
import time


SERVER = Path(sys.argv[1]).resolve()
for name in ("MEMKV_WAL_SYNC", "MEMKV_WAL_QUEUE_BYTES", "MEMKV_CAPACITY", "MEMKV_MAX_BYTES",
             "MEMKV_LFU_DECAY_SECONDS"):
    os.environ.pop(name, None)


def request(port, method, path, expected, body=None):
    connection = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        if body is not None and not isinstance(body, bytes):
            body = json.dumps(body)
        connection.request(method, path, body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        data = json.loads(response.read())
        assert response.status == expected, (method, path, response.status, data)
        return data
    finally:
        connection.close()


def cache_metrics(port):
    # The asynchronous writer can advance between successive requests.
    return {k: v for k, v in request(port, "GET", "/metrics", 200).items() if not k.startswith("wal_")}


@contextmanager
def running_server(directory, port, stop_signal, max_bytes=0, capacity=None, preexec_fn=None, **settings):
    env = dict(os.environ, PORT=str(port), MEMKV_MAX_BYTES=str(max_bytes))
    env.pop("MEMKV_CAPACITY", None)
    if capacity is not None:
        env["MEMKV_CAPACITY"] = str(capacity)
    env.update(settings)
    process = subprocess.Popen([SERVER], cwd=directory, env=env, preexec_fn=preexec_fn)
    try:
        for _ in range(100):
            if process.poll() is not None:
                raise RuntimeError("Server exited during startup")
            try:
                request(port, "GET", "/health", 200)
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            raise RuntimeError("Server failed to become ready")
        yield
        process.send_signal(stop_signal)
        assert process.wait(timeout=5) == (-signal.SIGKILL if stop_signal == signal.SIGKILL else 0)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def check_server(directory, port):
    invalid = subprocess.run([SERVER], cwd=directory, env=dict(os.environ, PORT="8080oops"),
                             capture_output=True, timeout=4)
    assert invalid.returncode == 1 and b"PORT" in invalid.stderr

    with running_server(directory, port, signal.SIGINT):
        initial = cache_metrics(port)
        assert initial == {"hits": 0, "misses": 0, "hit_ratio": 0, "evictions": 0,
                           "expirations": 0, "size": 0, "capacity": 100,
                           "lfu_decay_seconds": 60, "lfu_decays": 0,
                           "used_bytes": 0, "max_bytes": 0}
        with tempfile.TemporaryDirectory() as other:
            duplicate = subprocess.run([SERVER], cwd=other, env=dict(os.environ, PORT=str(port)),
                                       capture_output=True, timeout=4)
            assert duplicate.returncode == 1 and b"Cannot bind" in duplicate.stderr

        request(port, "POST", "/set", 400, b"{")
        request(port, "POST", "/set", 400, {"key": "missing-value"})
        request(port, "GET", "/get", 400)
        request(port, "GET", "/get", 400, {"key": 42})
        request(port, "DELETE", "/delete?key=", 400)
        for ttl in [0, -1, 1.5, True, None, "30", 2**31]:
            request(port, "POST", "/set", 400, {"key": "bad", "value": 1, "ttl_seconds": ttl})
        request(port, "GET", "/get?key=bad", 404)

        request(port, "POST", "/set", 200, {"key": "a b", "value": None})
        assert request(port, "GET", "/get?key=a%20b", 200)["value"] is None
        request(port, "GET", "/get", 200, {"key": "a b"})
        request(port, "DELETE", "/delete?key=a%20b", 200)
        request(port, "DELETE", "/delete?key=a%20b", 404)

        request(port, "POST", "/set", 200, {"key": "refreshed", "value": 1, "ttl_seconds": 1})
        request(port, "POST", "/set", 200, {"key": "refreshed", "value": 2})
        request(port, "POST", "/set", 200, {"key": "short", "value": 1, "ttl_seconds": 1})
        request(port, "GET", "/get?key=short", 200)
        time.sleep(1.1)
        request(port, "GET", "/get?key=short", 404)
        request(port, "DELETE", "/delete?key=short", 404)
        assert request(port, "GET", "/get?key=refreshed", 200)["value"] == 2
        request(port, "DELETE", "/delete", 200, {"key": "refreshed"})
        request(port, "POST", "/set", 200, {"key": "long", "value": 2, "ttl_seconds": 600})
        stats = cache_metrics(port)
        assert stats == dict(initial, hits=4, misses=2, hit_ratio=4 / 6,
                             expirations=1, size=1, used_bytes=5)
        assert cache_metrics(port) == stats

    last = json.loads((Path(directory) / "wal.log").read_text().splitlines()[-1])
    assert last["key"] == "long" and last["expires_at_ms"] > (time.time() + 590) * 1000
    with running_server(directory, port, signal.SIGTERM):
        assert cache_metrics(port) == dict(initial, size=1, used_bytes=5)
        request(port, "GET", "/get?key=a%20b", 404)
        request(port, "GET", "/get?key=short", 404)
        assert request(port, "GET", "/get?key=long", 200)["value"] == 2
        for index in range(initial["capacity"]):
            request(port, "POST", "/set", 200, {"key": str(index), "value": index})
        stats = cache_metrics(port)
        # The hot 'long' key survives and LFU evicts '0'.
        expected_bytes = 5 + sum(2 * len(str(i)) for i in range(1, 100))
        assert stats == dict(initial, hits=1, misses=2, hit_ratio=1 / 3, size=100,
                             evictions=1, used_bytes=expected_bytes)


def check_capacity(directory, port):
    for value in ["0", "-1", "12x", "", str(2**64)]:
        result = subprocess.run([SERVER], cwd=directory, env=dict(os.environ, MEMKV_CAPACITY=value),
                                capture_output=True, timeout=4)
        assert result.returncode == 1 and b"MEMKV_CAPACITY" in result.stderr

    with running_server(directory, port, signal.SIGTERM, capacity=2):
        for key in "abc":
            request(port, "POST", "/set", 200, {"key": key, "value": 1})
        stats = cache_metrics(port)
        assert stats["capacity"] == stats["size"] == 2 and stats["evictions"] == 1
        request(port, "GET", "/get?key=a", 404)
    with running_server(directory, port, signal.SIGTERM, capacity=1):
        stats = cache_metrics(port)
        assert stats["capacity"] == stats["size"] == 1
        request(port, "GET", "/get?key=c", 200)


def check_byte_limit(directory, port):
    invalid = subprocess.run([SERVER], cwd=directory, env=dict(os.environ, MEMKV_MAX_BYTES="-1"),
                             capture_output=True, timeout=4)
    assert invalid.returncode == 1 and b"MEMKV_MAX_BYTES" in invalid.stderr

    with running_server(directory, port, signal.SIGTERM, max_bytes=12):
        for key in "abcd":
            request(port, "POST", "/set", 200, {"key": key, "value": 11})
        request(port, "GET", "/get?key=c", 200)
        # Growing the coldest key must protect it and evict the next two.
        request(port, "POST", "/set", 200, {"key": "a", "value": "123456"})
        stats = cache_metrics(port)
        assert stats["used_bytes"] == stats["max_bytes"] == 12
        assert stats["evictions"] == 2 and stats["size"] == 2
        request(port, "POST", "/set", 413, {"key": "a", "value": "1234567890"})
        assert cache_metrics(port) == stats

    records = (Path(directory) / "wal.log").read_text().splitlines()
    assert len(records) == 5 and json.loads(records[-1])["evicted"] == ["b", "d"]
    with running_server(directory, port, signal.SIGTERM, max_bytes=12):
        assert request(port, "GET", "/get?key=a", 200)["value"] == "123456"
        request(port, "GET", "/get?key=c", 200)
        for key in "bd":
            request(port, "GET", f"/get?key={key}", 404)
        assert cache_metrics(port)["evictions"] == 0
        request(port, "POST", "/set", 200, {"key": "a", "value": 1})
        request(port, "DELETE", "/delete?key=c", 200)
        request(port, "POST", "/set", 200, {"key": "é", "value": "é"})
        assert cache_metrics(port)["used_bytes"] == 8


def check_lfu_aging(directory, port):
    for value in ("", "-1", "2s", str(2**31)):
        result = subprocess.run([SERVER], cwd=directory,
                                env=dict(os.environ, MEMKV_LFU_DECAY_SECONDS=value),
                                capture_output=True, timeout=4)
        assert result.returncode == 1 and b"MEMKV_LFU_DECAY_SECONDS" in result.stderr

    with running_server(directory, port, signal.SIGTERM, capacity=2, MEMKV_LFU_DECAY_SECONDS="1"):
        request(port, "POST", "/set", 200, {"key": "old", "value": 1})
        request(port, "GET", "/get?key=old", 200)
        request(port, "POST", "/set", 200, {"key": "recent", "value": 2})
        # The cleaner alone must age the old key, without refreshing its recency.
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            stats = cache_metrics(port)
            if stats["lfu_decays"]:
                break
            time.sleep(0.05)
        assert stats["lfu_decay_seconds"] == stats["lfu_decays"] == 1
        assert stats["hits"] == 1 and stats["size"] == 2 and not stats["expirations"]
        request(port, "POST", "/set", 200, {"key": "next", "value": 3})
        request(port, "GET", "/get?key=old", 404)
        request(port, "GET", "/get?key=recent", 200)

    with running_server(directory, port, signal.SIGTERM, capacity=2, MEMKV_LFU_DECAY_SECONDS="0"):
        assert cache_metrics(port)["lfu_decay_seconds"] == 0
        request(port, "GET", "/get?key=recent", 200)
        request(port, "POST", "/set", 200, {"key": "newer", "value": 4})
        time.sleep(1.1)
        request(port, "POST", "/set", 200, {"key": "final", "value": 5})
        request(port, "GET", "/get?key=newer", 404)
        request(port, "GET", "/get?key=recent", 200)
        assert cache_metrics(port)["lfu_decays"] == 0


def check_wal(directory, port):
    for name, value in [("MEMKV_WAL_SYNC", "sometimes"), ("MEMKV_WAL_QUEUE_BYTES", "0"),
                        ("MEMKV_WAL_QUEUE_BYTES", "-2"), ("MEMKV_WAL_QUEUE_BYTES", "1MB")]:
        result = subprocess.run([SERVER], cwd=directory, env={**os.environ, name: value},
                                capture_output=True, timeout=4)
        assert result.returncode == 1 and name.encode() in result.stderr

    with running_server(directory, port, signal.SIGKILL, capacity=1,
                        MEMKV_WAL_QUEUE_BYTES="128", MEMKV_WAL_SYNC="always"):
        request(port, "POST", "/set", 200, {"key": "first", "value": 1})
        for key in ("first", "second"):
            error = request(port, "POST", "/set", 413, {"key": key, "value": "x" * 128})
            assert "MEMKV_WAL_QUEUE_BYTES" in error["message"]
        assert request(port, "GET", "/get?key=first", 200)["value"] == 1
        stats = request(port, "GET", "/metrics", 200)
        assert not stats["evictions"] and not stats["wal_failed"]
        assert stats["wal_pending_bytes"] == stats["wal_waits"] == 0
        assert 0 < stats["wal_peak_bytes"] <= 128
        request(port, "DELETE", "/delete?key=first", 200)
        request(port, "POST", "/set", 200, {"key": "last", "value": 2})

    with running_server(directory, port, signal.SIGTERM):
        request(port, "GET", "/get?key=first", 404)
        assert request(port, "GET", "/get?key=last", 200)["value"] == 2


def check_wal_failure(directory, port):
    def deny_file_growth():
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))

    # Only this child is unable to grow its log. Waiting writers must wake on failure.
    with running_server(directory, port, signal.SIGTERM, MEMKV_WAL_SYNC="always",
                        preexec_fn=deny_file_growth):
        for key in ("first", "second"):
            request(port, "POST", "/set", 500, {"key": key, "value": 1})
            request(port, "GET", "/get?key=" + key, 404)
        assert request(port, "GET", "/metrics", 200)["wal_failed"]


if __name__ == "__main__":
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as directory:
        check_server(directory, port)
    with tempfile.TemporaryDirectory() as directory:
        check_capacity(directory, port)
    with tempfile.TemporaryDirectory() as directory:
        check_byte_limit(directory, port)
    with tempfile.TemporaryDirectory() as directory:
        check_lfu_aging(directory, port)
    with tempfile.TemporaryDirectory() as directory:
        check_wal(directory, port)
    with tempfile.TemporaryDirectory() as directory:
        check_wal_failure(directory, port)
