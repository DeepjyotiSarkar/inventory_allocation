"""Tiny per-replica metrics registry, exposed at GET /metrics."""
from __future__ import annotations

import threading
from collections import defaultdict


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, int] = defaultdict(int)
        self._timings: dict[str, list[float]] = defaultdict(list)

    def inc(self, name: str, by: int = 1) -> None:
        with self._lock:
            self._counters[name] += by

    def observe(self, name: str, value_ms: float) -> None:
        with self._lock:
            bucket = self._timings[name]
            bucket.append(value_ms)
            if len(bucket) > 5000:
                del bucket[: len(bucket) - 5000]

    def snapshot(self) -> dict:
        with self._lock:
            timings = {}
            for name, vals in self._timings.items():
                if not vals:
                    continue
                s = sorted(vals)
                timings[name] = {
                    "count": len(s),
                    "p50_ms": round(s[len(s) // 2], 3),
                    "p99_ms": round(s[min(len(s) - 1, int(len(s) * 0.99))], 3),
                    "max_ms": round(s[-1], 3),
                }
            return {"counters": dict(self._counters), "timings": timings}

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._timings.clear()


metrics = Metrics()
