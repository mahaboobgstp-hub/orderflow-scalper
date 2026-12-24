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
        latch_persisted = None
        if not complete:
            ledger = getattr(order_service, "risk_ledger", None)
            set_kill_switch = getattr(ledger, "set_kill_switch", None)
            if callable(set_kill_switch):
                try:
                    set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
                    latch_persisted = True
                except Exception:
                    latch_persisted = False
        failures = list(result.get("failures") or [])
        if latch_persisted is False:
            failures.append("LIVE_RECONCILIATION_KILL_SWITCH_PERSIST_FAILED")
        return {
            **result,
            "failures": failures,
            "status": "COMPLETE" if complete else "INCOMPLETE",
            "complete": complete,
            "kill_switch_latch_persisted": latch_persisted,
            "live_order_submission_allowed": False,
        }
    except Exception as exc:
        latch_persisted = None
        ledger = getattr(order_service, "risk_ledger", None)
        set_kill_switch = getattr(ledger, "set_kill_switch", None)
        if callable(set_kill_switch):
            try:
                set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
                latch_persisted = True
            except Exception:
                latch_persisted = False
        failures = [f"LIVE_RECONCILIATION_FAILED:{type(exc).__name__}"]
        if latch_persisted is False:
            failures.append("LIVE_RECONCILIATION_KILL_SWITCH_PERSIST_FAILED")
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "attempted": True,
            "failures": failures,
            "kill_switch_latch_persisted": latch_persisted,
            "live_order_submission_allowed": False,
        }
