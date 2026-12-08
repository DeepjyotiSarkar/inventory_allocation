"""Runtime configuration, all from environment variables (12-factor)."""
from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field


def _f(name: str, default: str) -> float:
    return float(os.getenv(name, default))


def _i(name: str, default: str) -> int:
    return int(os.getenv(name, default))


def _b(name: str, default: str) -> bool:
    return os.getenv(name, default).lower() in ("1", "true", "yes", "on")


@dataclass
class Settings:
    database_url: str = field(default_factory=lambda: os.getenv(
        "DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/inventory"))
    replica_id: str = field(default_factory=lambda: os.getenv("REPLICA_ID", socket.gethostname()))

    # Reservations
    hold_ttl_s: float = field(default_factory=lambda: _f("HOLD_TTL_SECONDS", "300"))
    sweep_interval_s: float = field(default_factory=lambda: _f("SWEEP_INTERVAL_SECONDS", "1"))
    reserve_attempts: int = field(default_factory=lambda: _i("RESERVE_ATTEMPTS", "6"))
    reserve_skip_locked_attempts: int = field(default_factory=lambda: _i("RESERVE_SKIP_LOCKED_ATTEMPTS", "1"))

    # Saga
    lease_s: float = field(default_factory=lambda: _f("SAGA_LEASE_SECONDS", "10"))
    recovery_interval_s: float = field(default_factory=lambda: _f("RECOVERY_INTERVAL_SECONDS", "1"))
    recovery_batch: int = field(default_factory=lambda: _i("RECOVERY_BATCH", "25"))
    unknown_grace_s: float = field(default_factory=lambda: _f("PAYMENT_UNKNOWN_GRACE_SECONDS", "5"))
    max_backoff_s: float = field(default_factory=lambda: _f("MAX_BACKOFF_SECONDS", "30"))
    replay_wait_s: float = field(default_factory=lambda: _f("IDEMPOTENCY_REPLAY_WAIT_SECONDS", "30"))

    # Payments
    payment_url: str = field(default_factory=lambda: os.getenv("PAYMENT_URL", "http://localhost:9000"))
    payment_timeout_s: float = field(default_factory=lambda: _f("PAYMENT_TIMEOUT_SECONDS", "2"))

    # Allocation search bound
    alloc_max_expansions: int = field(default_factory=lambda: _i("ALLOC_MAX_EXPANSIONS", "20000"))
    alloc_time_budget_ms: float = field(default_factory=lambda: _f("ALLOC_TIME_BUDGET_MS", "50"))
    reoptimise_at_allocation: bool = field(default_factory=lambda: _b("REOPTIMISE_AT_ALLOCATION", "1"))

    # Infra
    pool_min: int = field(default_factory=lambda: _i("DB_POOL_MIN", "5"))
    pool_max: int = field(default_factory=lambda: _i("DB_POOL_MAX", "30"))
    workers_enabled: bool = field(default_factory=lambda: _b("WORKERS_ENABLED", "1"))
    fault_injection: bool = field(default_factory=lambda: _b("FAULT_INJECTION", "0"))
    admin_enabled: bool = field(default_factory=lambda: _b("ADMIN_ENABLED", "1"))


settings = Settings()
