"""Domain errors. Each maps to one stable HTTP status + machine-readable code."""
from __future__ import annotations


class DomainError(Exception):
    status = 400
    code = "BAD_REQUEST"

    def __init__(self, message: str = "", **details):
        super().__init__(message or self.code)
        self.message = message or self.code
        self.details = details

    def body(self) -> dict:
        return {"error": self.code, "message": self.message, **self.details}


class OutOfStock(DomainError):
    status, code = 409, "OUT_OF_STOCK"


class Contention(Exception):
    """Planned stock was taken between snapshot and lock; re-plan and retry (internal only)."""


class UnknownSku(DomainError):
    status, code = 422, "UNKNOWN_SKU"


class IdempotencyKeyMissing(DomainError):
    status, code = 400, "IDEMPOTENCY_KEY_REQUIRED"


class IdempotencyKeyReused(DomainError):
    status, code = 422, "IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_BODY"


class StillProcessing(DomainError):
    status, code = 409, "REQUEST_STILL_PROCESSING"


class NotFound(DomainError):
    status, code = 404, "NOT_FOUND"


class LeaseLost(Exception):
    """Another replica took over this saga (fencing token moved on). Stop immediately."""


class AllocationFailed(Exception):
    pass
