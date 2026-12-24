"""Fail-closed startup and pre-entry reconciliation for the isolated Live runtime."""
from __future__ import annotations

from typing import Any


async def reconcile_live_runtime(order_service: Any) -> dict[str, Any]:
    """Reconcile the durable Live ledger against Binance before Live may start.

    The service implementation is read/limited-cancel reconciliation only. This
    wrapper deliberately never clears the kill switch or enables submissions.
    """
    reconcile = getattr(order_service, "reconcile_persisted_state", None)
    if not callable(reconcile):
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "attempted": False,
            "failures": ["LIVE_RECONCILIATION_SERVICE_UNAVAILABLE"],
            "live_order_submission_allowed": False,
        }
    try:
        result = await reconcile()
        if not isinstance(result, dict):
            raise TypeError("Live reconciliation returned a non-object result.")
        complete = result.get("complete") is True
        return {
            **result,
            "status": "COMPLETE" if complete else "INCOMPLETE",
            "complete": complete,
            "live_order_submission_allowed": False,
        }
    except Exception as exc:
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "attempted": True,
            "failures": [f"LIVE_RECONCILIATION_FAILED:{type(exc).__name__}"],
            "live_order_submission_allowed": False,
        }
