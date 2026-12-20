"""Exercise the HTTP API and POSIX shutdown signals against an isolated server."""

from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time


SERVER = Path(sys.argv[1]).resolve()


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


@contextmanager
def running_server(directory, port, stop_signal):
    env = dict(os.environ, PORT=str(port))
    process = subprocess.Popen([SERVER], cwd=directory, env=env)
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
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def check_server(directory, port):
    invalid = subprocess.run([SERVER], cwd=directory, env=dict(os.environ, PORT="8080oops"),
                             capture_output=True, timeout=4)
    assert invalid.returncode == 1 and b"PORT" in invalid.stderr

    with running_server(directory, port, signal.SIGINT):
        initial = request(port, "GET", "/metrics", 200)
        assert initial == {"hits": 0, "misses": 0, "hit_ratio": 0, "evictions": 0,
                           "expirations": 0, "size": 0, "capacity": 100}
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
        stats = request(port, "GET", "/metrics", 200)
        assert stats == dict(initial, hits=4, misses=2, hit_ratio=4 / 6, expirations=1, size=1)
        assert request(port, "GET", "/metrics", 200) == stats

    last = json.loads((Path(directory) / "wal.log").read_text().splitlines()[-1])
    assert last["key"] == "long" and last["expires_at_ms"] > (time.time() + 590) * 1000
    with running_server(directory, port, signal.SIGTERM):
        assert request(port, "GET", "/metrics", 200) == dict(initial, size=1)
        request(port, "GET", "/get?key=a%20b", 404)
        request(port, "GET", "/get?key=short", 404)
        assert request(port, "GET", "/get?key=long", 200)["value"] == 2
        for index in range(initial["capacity"]):
            request(port, "POST", "/set", 200, {"key": str(index), "value": index})
        stats = request(port, "GET", "/metrics", 200)
        assert stats == dict(initial, hits=1, misses=2, hit_ratio=1 / 3, size=100, evictions=1)


if __name__ == "__main__":
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as directory:
        check_server(directory, port)
