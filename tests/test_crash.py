"""Kills the real process with SIGKILL while it delivers, starts it again, and counts what arrived."""

import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

from .conftest import DATABASE_URL


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_nothing_accepted_is_lost_when_the_kit_is_killed(sql):
    arrived: Counter[str] = Counter()

    class Target(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            time.sleep(0.2)  # slow enough that 100 events cannot finish before the kill
            arrived[self.headers["Idempotency-Key"]] += 1
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *_):
            pass

    target = ThreadingHTTPServer(("127.0.0.1", 0), Target)
    threading.Thread(target=target.serve_forever, daemon=True).start()
    port = free_port()
    env = os.environ | {
        "RKIT_DATABASE_URL": DATABASE_URL,
        "RKIT_INGEST_TOKEN": "ingest-token-for-tests",
        "RKIT_WORKFLOW_TOKEN": "workflow-token-for-tests",
        "RKIT_ADMIN_TOKEN": "admin-token-for-tests",
        "RKIT_ROUTES": json.dumps({"orders": {"url": f"http://127.0.0.1:{target.server_port}", "timeout_seconds": 1}}),
    }

    def start() -> subprocess.Popen:
        process = subprocess.Popen(
            [sys.executable, "-m", "reliability_kit.cli", "serve", "--port", str(port)],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            try:
                if httpx.get(f"http://127.0.0.1:{port}/healthz").is_success:
                    return process
            except httpx.HTTPError:
                time.sleep(0.1)
        raise AssertionError("the kit did not start")

    # Before the start: the kit would deliver what an earlier test left behind.
    sql("DROP TABLE IF EXISTS attempts, events, steps, failures, alerts")
    process = start()
    try:
        for n in range(100):
            headers = {"Authorization": "Bearer ingest-token-for-tests", "Idempotency-Key": f"k{n}"}
            assert httpx.post(f"http://127.0.0.1:{port}/in/orders", json={}, headers=headers).status_code == 202
        deadline = time.monotonic() + 20
        while not arrived and time.monotonic() < deadline:
            time.sleep(0.01)
        process.kill()
        process.wait()
        assert 0 < len(arrived) < 100, "the kill must land in the middle of the work"
        process = start()
        deadline = time.monotonic() + 40  # leases of the killed process end after 16 s
        while time.monotonic() < deadline and sql("SELECT 1 FROM events WHERE status <> 'delivered' LIMIT 1"):
            time.sleep(0.5)
        assert sql("SELECT status, count(*) FROM events GROUP BY 1") == [("delivered", 100)]
        assert set(arrived) == {f"k{n}" for n in range(100)}
        # At least once: only the deliveries in progress at the kill may arrive twice. Steps absorb those.
        assert sum(arrived.values()) - 100 <= 4
    finally:
        process.kill()
        target.shutdown()
