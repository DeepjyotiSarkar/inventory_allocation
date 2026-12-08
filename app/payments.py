"""Client for the payment provider.

The provider idempotency key is the order_id, so charge / query / void / refund are all safe to
repeat from any replica, any number of times. A transport timeout is mapped to UNKNOWN — never
to success or failure — and the saga resolves it later by query-then-void (see saga.reconcile).
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

import httpx

from .config import settings
from .metrics import metrics


class ChargeResult(str, Enum):
    APPROVED = "APPROVED"
    DECLINED = "DECLINED"
    UNKNOWN = "UNKNOWN"


class PaymentClient:
    def __init__(self, base_url: str, timeout_s: float) -> None:
        self._client = httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(timeout_s),
                                         limits=httpx.Limits(max_connections=200, max_keepalive_connections=50))

    async def close(self) -> None:
        await self._client.aclose()

    async def charge(self, key: str, amount_minor: int, token: str) -> ChargeResult:
        try:
            r = await self._client.post("/charges", json={"idempotency_key": key, "amount_minor": amount_minor,
                                                          "token": token})
        except (httpx.TimeoutException, httpx.TransportError):
            metrics.inc("payment_unknown")
            return ChargeResult.UNKNOWN  # the provider may or may not have charged
        if r.status_code == 200 and r.json().get("status") == "CHARGED":
            metrics.inc("payment_approved")
            return ChargeResult.APPROVED
        if r.status_code in (200, 402) and r.json().get("status") == "DECLINED":
            metrics.inc("payment_declined")
            return ChargeResult.DECLINED
        metrics.inc("payment_unknown")
        return ChargeResult.UNKNOWN  # 5xx, VOIDED race, garbage: do not guess

    async def query(self, key: str) -> Optional[str]:
        """CHARGED | DECLINED | VOIDED | REFUNDED | NOT_FOUND, or None if unreachable."""
        try:
            r = await self._client.get(f"/charges/{key}")
        except (httpx.TimeoutException, httpx.TransportError):
            return None
        if r.status_code == 404:
            return "NOT_FOUND"
        return r.json().get("status") if r.status_code == 200 else None

    async def void(self, key: str) -> Optional[str]:
        """Tombstone the key so a late-arriving charge can never land. Returns VOIDED, or CHARGED
        if the charge won the race (then we keep the money and continue), or None if unreachable."""
        try:
            r = await self._client.post(f"/charges/{key}/void")
        except (httpx.TimeoutException, httpx.TransportError):
            return None
        return r.json().get("status") if r.status_code == 200 else None

    async def refund(self, key: str) -> Optional[str]:
        try:
            r = await self._client.post(f"/charges/{key}/refund")
        except (httpx.TimeoutException, httpx.TransportError):
            return None
        return r.json().get("status") if r.status_code == 200 else None


def make_client() -> PaymentClient:
    return PaymentClient(settings.payment_url, settings.payment_timeout_s)
