"""Authenticated resumable Binance Demo protection compatibility audit control."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Query

from app.services.operator_control import _auth as control_auth
from scripts.binance_bulk_protection_audit import run_audit
from scripts.binance_entry_protection_relationship_audit import run_relationship_audit

router = APIRouter(prefix="/api/protection-audit", tags=["protection-audit"])
logger = logging.getLogger(__name__)
_lock = asyncio.Lock()
_task: asyncio.Task | None = None
_state: dict[str, Any] = {"status": "IDLE", "started_at_utc": None, "completed_at_utc": None, "summary": None, "error": None, "report": None, "current_symbol": None}

def _output_path() -> Path:
    return Path(os.getenv("PROTECTION_AUDIT_OUTPUT", "binance_bulk_protection_audit.json"))

def _write_checkpoint(report: dict[str, Any]) -> None:
    output = _output_path()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(output.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(temporary, output)

def _load_checkpoint() -> dict[str, Any] | None:
    try:
        value = json.loads(_output_path().read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None

async def _run() -> None:
    global _state
    previous = _load_checkpoint()
    _state.update(status="RUNNING", started_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), completed_at_utc=None, error=None, current_symbol=None, report=previous, summary=(previous or {}).get("summary"))
    async def checkpoint(report: dict[str, Any]) -> None:
        _write_checkpoint(report)
        _state.update(report=report, summary=report.get("summary"), current_symbol=report.get("current_symbol"), status="RUNNING")
    try:
        report = await run_audit(resume_report=previous, progress_callback=checkpoint)
        _write_checkpoint(report)
        _state.update(status="COMPLETED", completed_at_utc=report.get("completed_at_utc"), summary=report.get("summary"), report=report, current_symbol=None)
    except Exception as exc:
        logger.exception("Authenticated bulk protection audit failed")
        current = _state.get("report") or {}
        current["status"] = "FAILED"
        current["error"] = f"{type(exc).__name__}: {str(exc)[:500]}"
        try:
            _write_checkpoint(current)
        except OSError:
            logger.exception("Could not persist failed protection audit checkpoint")
        _state.update(status="FAILED", completed_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), error=current["error"], report=current, summary=current.get("summary"))

@router.post("/start")
async def start_protection_audit(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    global _task
    async with _lock:
        if _task is not None and not _task.done():
            return {"status": "RUNNING", "message": "A bulk protection audit is already running."}
        _task = asyncio.create_task(_run(), name="binance-bulk-protection-audit")
    return {"status": "STARTED", "scope": "BINANCE_USDM_FUTURES_DEMO", "market_entries_submitted": 0, "message": "Audit started/resumed. Poll GET /api/protection-audit/status for live progress."}

async def _run_single_symbol(symbol: str) -> None:
    global _state
    _state.update(status="RUNNING", started_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), completed_at_utc=None, error=None, current_symbol=symbol, report={"scope":"SINGLE_SYMBOL","symbol":symbol,"symbols":[],"summary":None})
    try:
        report = await run_audit(symbol_filter=symbol)
        report["scope"] = "SINGLE_SYMBOL"
        _state.update(status="COMPLETED", completed_at_utc=report.get("completed_at_utc"), summary=report.get("summary"), report=report, current_symbol=None, error=None)
    except Exception as exc:
        logger.exception("Single-symbol protection check failed for %s", symbol)
        _state.update(status="FAILED", completed_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), error=f"{type(exc).__name__}: {str(exc)[:500]}", current_symbol=None)
        _state["report"] = {"scope":"SINGLE_SYMBOL","symbol":symbol,"status":"FAILED","error":_state["error"],"symbols":[]}

@router.post("/check")
async def check_single_symbol_protection(symbol: str = Query(..., min_length=5, max_length=30), x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    normalized = symbol.strip().upper()
    if not normalized.isalnum() or not normalized.endswith("USDT"):
        raise HTTPException(422, "Enter a valid USDT perpetual symbol, for example BTCUSDT.")
    global _task
    async with _lock:
        if _task is not None and not _task.done():
            raise HTTPException(409, "Another protection audit/check is already running. Wait for it to finish.")
        _task = asyncio.create_task(_run_single_symbol(normalized), name=f"protection-check-{normalized}")
    return {"status":"STARTED","scope":"SINGLE_SYMBOL","symbol":normalized,"market_entries_submitted":0}

@router.get("/relationship")
async def entry_protection_relationship_audit(
    symbol: str | None = Query(default=None, min_length=5, max_length=30),
    history_hours: int = Query(default=24, ge=1, le=168),
    x_control_token: str | None = Header(default=None),
):
    """Read-only exchange audit of Flow entry IDs against SL/TP Algo IDs."""
    control_auth(x_control_token)
    normalized = symbol.strip().upper() if symbol else None
    if normalized and (not normalized.isalnum() or not normalized.endswith("USDT")):
        raise HTTPException(422, "Enter a valid USDT perpetual symbol, for example MAGMAUSDT.")
    try:
        return await run_relationship_audit(symbol_filter=normalized, history_hours=history_hours)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except Exception as exc:
        logger.exception("Read-only entry/protection relationship audit failed")
        raise HTTPException(502, f"Binance Demo relationship audit failed: {type(exc).__name__}: {str(exc)[:250]}") from exc


@router.get("/status")
async def protection_audit_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    report = _state.get("report") or {}
    summary = _state.get("summary") or report.get("summary") or {}
    universe = report.get("universe_count")
    completed = summary.get("completed", 0)
    return {"status": _state["status"], "started_at_utc": _state["started_at_utc"], "completed_at_utc": _state["completed_at_utc"], "summary": summary, "error": _state["error"], "universe_count": universe, "symbols_processed": completed, "remaining": max(0, universe - completed) if isinstance(universe, int) else None, "current_symbol": _state.get("current_symbol"), "symbols": report.get("symbols", []), "market_entries_submitted": 0}

@router.get("/report")
async def protection_audit_report(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    report = _state.get("report")
    if not isinstance(report, dict):
        report = _load_checkpoint()
    if not isinstance(report, dict):
        raise HTTPException(409, "No protection audit checkpoint is available.")
    return report
