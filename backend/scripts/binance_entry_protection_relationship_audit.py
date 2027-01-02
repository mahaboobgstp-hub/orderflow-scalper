"""Read-only Binance Demo entry-to-protection relationship audit.

No orders are submitted, cancelled, or modified by this module.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


def _client_id(row: dict[str, Any]) -> str:
    return str(row.get("clientOrderId") or row.get("clientAlgoId") or "")


def _flow_identity(client_id: str, symbol: str) -> tuple[str, str] | None:
    """Return (kind, shared attempt suffix) for IDs emitted by Flow."""
    value = str(client_id or "")
    symbol_part = symbol[:8].upper()
    for prefix, kind in (("flowv1", "ENTRY"), ("flowxsl", "SL"), ("flowxtp", "TP")):
        expected = prefix + symbol_part
        if value.startswith(expected) and len(value) > len(expected):
            suffix = value[len(expected):]
            if suffix.isdigit():
                return kind, suffix
    return None


def _status(row: dict[str, Any]) -> str:
    return str(row.get("status") or row.get("orderStatus") or row.get("algoStatus") or "").upper()


async def run_relationship_audit(*, symbol_filter: str | None = None, history_hours: int = 24) -> dict[str, Any]:
    """Inspect live positions and Flow order history without mutating exchange state."""
    if not 1 <= int(history_hours) <= 168:
        raise ValueError("history_hours must be between 1 and 168")
    client = BinanceDemoClient()
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - int(history_hours) * 60 * 60 * 1000
    try:
        positions = await client.get_position_risk(symbol=symbol_filter)
        open_regular = await client.get_open_orders(symbol=symbol_filter) if symbol_filter else await client.get_all_open_orders()
        open_algo = [x for x in open_regular if x.get("isAlgoOrder") or x.get("algoId") is not None]
        active_positions = [
            p for p in positions
            if abs(float(p.get("positionAmt") or 0)) > 0
        ]
        symbols = {str(p.get("symbol") or "").upper() for p in active_positions}
        for row in open_algo:
            sym = str(row.get("symbol") or "").upper()
            if _flow_identity(_client_id(row), sym) and sym:
                symbols.add(sym)
        if symbol_filter:
            symbols = {symbol_filter.upper()}
        reports = []
        matched_algo_ids: set[tuple[str, str]] = set()
        for symbol in sorted(symbols):
            position_rows = [p for p in active_positions if str(p.get("symbol") or "").upper() == symbol]
            symbol_open_algo = [x for x in open_algo if str(x.get("symbol") or "").upper() == symbol]
            standard_history = await client.get_all_orders(
                symbol=symbol, start_time_ms=start_ms, end_time_ms=now_ms, limit=1000
            )
            algo_history = await client.get_all_algo_orders(
                symbol=symbol, start_time_ms=start_ms, end_time_ms=now_ms, limit=1000
            )
            if len(standard_history) >= 1000 or len(algo_history) >= 1000:
                reports.append({
                    "symbol": symbol, "status": "UNVERIFIABLE",
                    "reason": "Order history reached the 1000-row limit; relationship cannot be proven from a potentially truncated window.",
                    "positions": position_rows, "entries": [], "protections": [],
                })
                continue
            entries: dict[str, dict[str, Any]] = {}
            protections: dict[str, dict[str, list[dict[str, Any]]]] = {}
            for row in standard_history:
                identity = _flow_identity(_client_id(row), symbol)
                if identity and identity[0] == "ENTRY":
                    entries.setdefault(identity[1], row)
            for row in algo_history:
                identity = _flow_identity(_client_id(row), symbol)
                if identity and identity[0] in {"SL", "TP"}:
                    protections.setdefault(identity[1], {"SL": [], "TP": []})[identity[0]].append(row)
            active_by_id = {_client_id(x): x for x in symbol_open_algo}
            attempt_reports = []
            for suffix, entry in entries.items():
                pair = protections.get(suffix, {"SL": [], "TP": []})
                sl_rows, tp_rows = pair["SL"], pair["TP"]
                sl_live = [x for x in sl_rows if _client_id(x) in active_by_id]
                tp_live = [x for x in tp_rows if _client_id(x) in active_by_id]
                entry_side = str(entry.get("side") or "").upper()
                close_side = "SELL" if entry_side == "BUY" else "BUY" if entry_side == "SELL" else ""
                checks = {
                    "entry_filled": _status(entry) == "FILLED",
                    "one_stop_loss": len(sl_rows) == 1,
                    "one_take_profit": len(tp_rows) == 1,
                    "stop_side": len(sl_rows) == 1 and str(sl_rows[0].get("side") or "").upper() == close_side,
                    "take_profit_side": len(tp_rows) == 1 and str(tp_rows[0].get("side") or "").upper() == close_side,
                    "stop_live": len(sl_live) == 1,
                    "take_profit_live": len(tp_live) == 1,
                }
                if all(checks.values()):
                    state = "MATCHED"
                elif not checks["entry_filled"] and not sl_live and not tp_live:
                    state = "CLOSED_OR_CANCELLED"
                else:
                    state = "MISMATCHED"
                for row in sl_live + tp_live:
                    matched_algo_ids.add((symbol, _client_id(row)))
                attempt_reports.append({
                    "attempt_suffix": suffix, "entry": entry,
                    "stop_loss": sl_rows, "take_profit": tp_rows,
                    "live_stop_loss": sl_live, "live_take_profit": tp_live,
                    "checks": checks, "status": state,
                })
            orphan = []
            for row in symbol_open_algo:
                cid = _client_id(row)
                identity = _flow_identity(cid, symbol)
                if identity and (symbol, cid) not in matched_algo_ids:
                    orphan.append(row)
            active_position = position_rows
            if active_position:
                # A position needs exactly one live SL and TP with the correct
                # close side and matching entry attempt. No symbol-only guess.
                linked = [x for x in attempt_reports if x["status"] == "MATCHED"]
                position_state = "PROTECTED" if len(linked) == len(active_position) == 1 else "UNPROTECTED_OR_AMBIGUOUS"
            else:
                position_state = "NO_OPEN_POSITION"
            status = "FAIL" if orphan or any(x["status"] == "MISMATCHED" for x in attempt_reports) or position_state == "UNPROTECTED_OR_AMBIGUOUS" else "PASS"
            reports.append({
                "symbol": symbol, "status": status, "position_status": position_state,
                "positions": position_rows, "attempts": attempt_reports,
                "orphan_open_flow_protections": orphan,
                "open_flow_protection_count": sum(1 for x in symbol_open_algo if _flow_identity(_client_id(x), symbol)),
            })
        summary = {
            "symbols_checked": len(reports),
            "passed": sum(x["status"] == "PASS" for x in reports),
            "failed": sum(x["status"] == "FAIL" for x in reports),
            "unverifiable": sum(x["status"] == "UNVERIFIABLE" for x in reports),
            "open_positions": sum(len(x.get("positions", [])) for x in reports),
            "orphan_protection_legs": sum(len(x.get("orphan_open_flow_protections", [])) for x in reports),
        }
        return {
            "scope": "BINANCE_USDM_FUTURES_DEMO_READ_ONLY",
            "started_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "history_hours": int(history_hours), "market_entries_submitted": 0,
            "orders_cancelled": 0, "orders_modified": 0,
            "summary": summary, "symbols": reports,
        }
    finally:
        await client.aclose()
