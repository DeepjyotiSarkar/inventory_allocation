"""Integration fixtures: a real Postgres, a payment mock and TWO API replica processes.

Replicas are separate OS processes so that `kill -9` (SIGKILL) in tests is the real thing.
Timings are shortened via env (5-minute TTL -> 3 s, 10 s lease -> 2 s) — same code paths.
"""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import asyncpg
import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
BASE_DSN = os.getenv("TEST_DATABASE_ADMIN_URL", "postgresql://postgres:postgres@localhost:5432/postgres")
TEST_DB = os.getenv("TEST_DATABASE_NAME", "inventory_test")
DSN = BASE_DSN.rsplit("/", 1)[0] + "/" + TEST_DB
PAY_PORT, R1_PORT, R2_PORT = 19000, 18001, 18002
HOLD_TTL = float(os.getenv("TEST_HOLD_TTL", "3"))  # override to stress timing
LEASE = 2.0

ENV = {
    "DATABASE_URL": DSN, "PAYMENT_URL": f"http://127.0.0.1:{PAY_PORT}",
    "HOLD_TTL_SECONDS": str(HOLD_TTL), "SWEEP_INTERVAL_SECONDS": "0.3",
    "SAGA_LEASE_SECONDS": str(LEASE), "RECOVERY_INTERVAL_SECONDS": "0.3",
    "PAYMENT_TIMEOUT_SECONDS": "1", "PAYMENT_UNKNOWN_GRACE_SECONDS": "1", "MAX_BACKOFF_SECONDS": "1",
    "FAULT_INJECTION": "1", "DB_POOL_MAX": "20",
    "TIMEOUT_DELAY_SECONDS": "2.5",  # payment mock: slower than the 1 s client timeout
}


def _spawn(module: str, port: int, extra: dict) -> subprocess.Popen:
    env = {**os.environ, **ENV, **extra}
    log = open(f"/tmp/test_{module.split('.')[0]}_{port}.log", "ab")
    return subprocess.Popen([sys.executable, "-m", "uvicorn", module, "--port", str(port), "--log-level", "warning",
                             "--timeout-keep-alive", "30"],
                            cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)


def _wait_healthy(port: int, timeout: float = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/health", timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"service on {port} did not become healthy")


async def _ensure_db() -> None:
    conn = await asyncpg.connect(BASE_DSN)
    try:
        if not await conn.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", TEST_DB):
            await conn.execute(f'CREATE DATABASE "{TEST_DB}"')
    finally:
        await conn.close()


class Stack:
    def __init__(self) -> None:
        self.procs: dict[str, subprocess.Popen] = {}
        self.ports = {"r1": R1_PORT, "r2": R2_PORT}

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{self.ports[name]}"

    pay = f"http://127.0.0.1:{PAY_PORT}"

    def start(self, name: str) -> None:
        self.procs[name] = _spawn("app.main:app", self.ports[name], {"REPLICA_ID": name})
        _wait_healthy(self.ports[name])

    def kill9(self, name: str) -> None:
        self.procs[name].send_signal(signal.SIGKILL)
        self.procs[name].wait()

    def ensure_up(self) -> None:
        for name in ("r1", "r2"):
            p = self.procs.get(name)
            if p is None or p.poll() is not None:
                self.start(name)

    def stop_all(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in self.procs.values():
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()


@pytest.fixture(scope="session")
def stack():
    asyncio.run(_ensure_db())
    s = Stack()
    s.procs["pay"] = _spawn("payment_mock.main:app", PAY_PORT, {})
    _wait_healthy(PAY_PORT)
    s.start("r1")
    s.start("r2")
    yield s
    s.stop_all()


@pytest.fixture
def api(stack):
    stack.ensure_up()
    return stack


# ------------------------------------------------------------------ helpers used by tests
def key() -> str:
    return f"t-{uuid.uuid4()}"


def reset(stack: Stack, data: dict | None = None, scenario: str = "flash_sale", **kw) -> dict:
    httpx.post(f"{stack.pay}/reset").raise_for_status()
    body = {"scenario": scenario, **kw}
    if data:
        body["data"] = data
    r = httpx.post(f"{stack.url('r1')}/admin/reset", json=body, headers={"Idempotency-Key": key()}, timeout=60)
    r.raise_for_status()
    return r.json()


def live(stack: Stack) -> str:
    """A replica that is currently running (tests kill one with SIGKILL)."""
    return next(n for n in ("r1", "r2") if stack.procs.get(n) and stack.procs[n].poll() is None)


def invariants(stack: Stack, replica: str | None = None) -> dict:
    r = httpx.get(f"{stack.url(replica or live(stack))}/admin/invariants", timeout=30)
    r.raise_for_status()
    return r.json()


def stock(stack: Stack, sku: str, replica: str | None = None) -> dict:
    return httpx.get(f"{stack.url(replica or live(stack))}/stock/{sku}", timeout=10).json()


def wait_until(pred, timeout: float = 20, interval: float = 0.2):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s (last={last!r})")
