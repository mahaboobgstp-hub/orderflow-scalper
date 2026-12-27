"""Authenticated API surface for independent exit plugins; no engine coupling."""
from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from typing import Any
from io import BytesIO, StringIO
import csv
from app.services.independent_exit_suite import suite

router = APIRouter(prefix="/api/independent-exits", tags=["independent-exits"])


def _auth(token: str | None):
    # Uses the existing control-token validator without importing engine state.
    from app.services.operator_control import _auth as validate_control_token
    validate_control_token(token)


@router.get("/status")
async def status(request: Request, x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    result = suite.status()
    executor = getattr(request.app.state, "percentage_executor", None)
    if executor is not None:
        result["percentage_executor"] = executor.status()
    momentum_executor = getattr(request.app.state, "momentum_survival_executor", None)
    if momentum_executor is not None:
        result["momentum_survival_executor"] = momentum_executor.status()
    flow_engine = getattr(request.app.state, "independent_flow_engine", None)
    timer_executor = getattr(flow_engine, "exchange_timer_executor", None)
    if timer_executor is not None:
        result["exchange_timer_executor"] = timer_executor.status()
    reversal_executor = getattr(request.app.state, "early_reversal_executor", None)
    if reversal_executor is not None:
        result["early_reversal_executor"] = reversal_executor.status()
    return result


@router.post("/config/{mechanism}")
async def configure(mechanism: str, payload: dict[str, Any], request: Request,
                    x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        if mechanism == "momentum" and payload.get("enabled") is True:
            flow_engine = getattr(request.app.state, "independent_flow_engine", None)
            if flow_engine is None or flow_engine.status().get("running") is not True:
                raise ValueError("Momentum Survival can only be enabled while the Flow engine is running.")
        result = {} if mechanism == "early_reversal" else suite.configure(mechanism, payload)
        if mechanism == "percentage":
            executor = getattr(request.app.state, "percentage_executor", None)
            if executor is not None:
                executor.configure(enabled=payload.get("enabled"),
                                   target_progress_pct=payload.get("target_progress_pct"))
                result["percentage_executor"] = executor.status()
        if mechanism == "momentum":
            executor = getattr(request.app.state, "momentum_survival_executor", None)
            if executor is not None and "enabled" in payload:
                enabled = payload["enabled"]
                if not isinstance(enabled, bool):
                    raise ValueError("enabled must be boolean")
                result["momentum_survival_executor"] = executor.configure(enabled=enabled)
                if enabled:
                    executor.start()
                else:
                    await executor.stop()
                result["momentum_survival_executor"] = executor.status()
        if mechanism == "time":
            executor = getattr(request.app.state.independent_flow_engine, "exchange_timer_executor", None)
            if executor is not None:
                executor.configure(
                    enabled=payload.get("enabled"),
                    duration_seconds=payload.get("duration_seconds"),
                )
                result["exchange_timer_executor"] = executor.status()
        if mechanism == "early_reversal":
            executor = getattr(request.app.state, "early_reversal_executor", None)
            if executor is None:
                raise ValueError("Early Reversal Exit executor is unavailable")
            return executor.configure(enabled=payload.get("enabled"))
        return result
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions")
async def register_position(payload: dict[str, Any],
                            x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.register_position(payload)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions/{trade_id}/observe")
async def observe(trade_id: str, payload: dict[str, Any],
                  x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.observe(trade_id, payload)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions/{trade_id}/exchange-closed")
async def exchange_closed(trade_id: str, payload: dict[str, Any],
                          x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.mark_closed(trade_id, payload["exit_price"],
                                 payload["exit_time_ms"], payload.get("exchange_order_id"))
    except (KeyError, ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/ledger/run/start")
async def start_ledger_run(x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.start_ledger_run()
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc))


@router.post("/ledger/run/stop")
async def stop_ledger_run(x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    return suite.stop_ledger_run()


@router.get("/ledger/runs")
async def ledger_runs(x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    return suite.ledger_runs()


@router.get("/ledger")
async def ledger(trade_id: str | None = None, run_id: str | None = None,
                 x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    return suite.ledger(trade_id, run_id)


def _ledger_rows(run_id: str | None = None):
    snapshot = suite.ledger(run_id=run_id)
    rows = []
    for event in snapshot.get("events", []):
        if event.get("event") == "TRADE_CLOSED":
            base = {k: v for k, v in event.items() if k != "ticks"}
            for tick in event.get("ticks", []):
                rows.append({**base, "record_type": "TICK", **tick})
            if not event.get("ticks"):
                rows.append({"record_type": "TRADE_SUMMARY", **base})
        else:
            rows.append({"record_type": "EVENT", **event})
    for trade_id in snapshot.get("open_trade_ids", []):
        open_data = suite.ledger(trade_id, run_id)
        position = open_data.get("position") or {}
        for tick in open_data.get("ticks", []):
            rows.append({"record_type": "OPEN_TRADE_TICK", **position, **tick})
    return rows


@router.get("/ledger/export")
async def export_ledger(output: str = "csv", run_id: str | None = None,
                        x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    if output not in {"csv", "xlsx"}:
        raise HTTPException(status_code=422, detail="output must be csv or xlsx")
    rows = _ledger_rows(run_id)
    columns = sorted({key for row in rows for key, value in row.items()
                      if not isinstance(value, (dict, list))})
    if not columns:
        columns = ["record_type", "trade_id", "symbol", "timestamp_ms", "price"]
    if output == "csv":
        stream = StringIO()
        writer = csv.DictWriter(stream, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in columns})
        payload = stream.getvalue().encode("utf-8-sig")
        return StreamingResponse(iter([payload]), media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="independent_trade_ledger.csv"'})
    try:
        from openpyxl import Workbook
        from openpyxl.utils import get_column_letter
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="Excel export dependency is unavailable") from exc
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Trade Ledger"
    sheet.append(columns)
    for row in rows:
        sheet.append([row.get(k, "") if not isinstance(row.get(k), (dict, list)) else str(row.get(k)) for k in columns])
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions
    for index, column in enumerate(sheet.columns, start=1):
        width = min(36, max(12, max(len(str(cell.value or "")) for cell in column) + 2))
        sheet.column_dimensions[get_column_letter(index)].width = width
    output_buffer = BytesIO()
    workbook.save(output_buffer)
    output_buffer.seek(0)
    return StreamingResponse(iter([output_buffer.getvalue()]),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": 'attachment; filename="independent_trade_ledger.xlsx"'})
