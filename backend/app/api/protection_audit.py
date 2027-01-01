"""Authenticated one-shot Binance Demo protection compatibility audit control."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Header, HTTPException

from app.services.operator_control import _auth as control_auth
from scripts.binance_bulk_protection_audit import run_audit

router = APIRouter(prefix="/api/protection-audit", tags=["protection-audit"])
logger = logging.getLogger(__name__)
_lock = asyncio.Lock()
_task: asyncio.Task | None = None
_state: dict[str, Any] = {
    "status": "IDLE",
    "started_at_utc": None,
    "completed_at_utc": None,
    "summary": None,
    "error": None,
    "report": None,
}


async def _run() -> None:
    global _state
    _state.update(status="RUNNING", started_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  completed_at_utc=None, summary=None, error=None, report=None)
    try:
        report = await run_audit()
        output = Path(os.getenv("PROTECTION_AUDIT_OUTPUT", "binance_bulk_protection_audit.json"))
        output.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        _state.update(status="COMPLETED", completed_at_utc=report.get("completed_at_utc"),
                      summary=report.get("summary"), report=report)
    except Exception as exc:
        logger.exception("Authenticated bulk protection audit failed")
        _state.update(status="FAILED", completed_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                      error=f"{type(exc).__name__}: {str(exc)[:500]}")
    finally:
        async with _lock:
            pass


@router.post("/start")
async def start_protection_audit(x_control_token: str | None = Header(default=None)):
    """Start a single protection-only scan. Existing account credentials stay server-side."""
    control_auth(x_control_token)
    global _task
    async with _lock:
        if _task is not None and not _task.done():
            return {"status": "RUNNING", "message": "A bulk protection audit is already running."}
        _task = asyncio.create_task(_run(), name="binance-bulk-protection-audit")
    return {
        "status": "STARTED",
        "scope": "BINANCE_USDM_FUTURES_DEMO",
        "market_entries_submitted": 0,
        "message": "Audit started. Poll GET /api/protection-audit/status for progress.",
    }


@router.get("/status")
async def protection_audit_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    report = _state.get("report")
    completed = (_state.get("summary") or {}).get("completed", 0)
    return {
        "status": _state["status"], "started_at_utc": _state["started_at_utc"],
        "completed_at_utc": _state["completed_at_utc"], "summary": _state["summary"],
        "error": _state["error"], "universe_count": report.get("universe_count") if report else None,
        "symbols_processed": completed, "remaining": max(0, (report.get("universe_count") or 0) - completed) if report else None,
        "current_symbol": _state.get("current_symbol"), "symbols": report.get("symbols", []) if report else [],
        "market_entries_submitted": 0,
    }


@router.get("/report")
async def protection_audit_report(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if _state["status"] != "COMPLETED" or not isinstance(_state.get("report"), dict):
        raise HTTPException(409, "A completed audit report is not available.")
    return _state["report"]
