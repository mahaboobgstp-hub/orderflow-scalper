"""Best-effort 72-hour decision audit store on Render's ephemeral filesystem."""
from __future__ import annotations
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

RETENTION_MS = 72 * 60 * 60 * 1000
DB_PATH = os.getenv("DECISION_HISTORY_DB_PATH", "/tmp/orderflow-decision-history.sqlite3")
_lock = threading.RLock()
_initialized = False

def _connect():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn

def _initialize():
    global _initialized
    with _lock:
        if _initialized:
            return
        with _connect() as conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS decisions (
                decision_id TEXT PRIMARY KEY,
                evaluated_at_ms INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                decision TEXT,
                side TEXT,
                score REAL,
                candidate_id TEXT,
                entry_order_id TEXT,
                execution_status TEXT,
                payload_json TEXT NOT NULL
            )""")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_decisions_time ON decisions(evaluated_at_ms DESC)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_decisions_symbol_time ON decisions(symbol,evaluated_at_ms DESC)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_decisions_candidate ON decisions(candidate_id)")
        _initialized = True

def record_decision(snapshot: dict[str, Any]) -> None:
    """Persist the original evaluation snapshot; diagnostic failure never affects execution."""
    _initialize()
    payload = dict(snapshot)
    decision_id = str(payload.get("decision_id") or uuid.uuid4().hex)
    timestamp = payload.get("evaluated_at_ms") or int(time.time() * 1000)
    symbol = str(payload.get("symbol") or "").upper()
    candidate = payload.get("signal_to_trade", {}).get("candidate") if isinstance(payload.get("signal_to_trade"), dict) else {}
    candidate_id = candidate.get("candidate_id") if isinstance(candidate, dict) else None
    execution = payload.get("demo_execution") if isinstance(payload.get("demo_execution"), dict) else {}
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=str)
    with _lock, _connect() as conn:
        conn.execute("""INSERT OR REPLACE INTO decisions
            (decision_id,evaluated_at_ms,symbol,decision,side,score,candidate_id,entry_order_id,execution_status,payload_json)
            VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (decision_id, int(timestamp), symbol, payload.get("decision"), payload.get("side"),
             payload.get("score"), candidate_id, payload.get("entry_order_id"),
             execution.get("status"), encoded))
        conn.execute("DELETE FROM decisions WHERE evaluated_at_ms < ?", (int(time.time()*1000)-RETENTION_MS,))

def list_decisions(start_ms: int | None = None, end_ms: int | None = None, symbol: str | None = None, limit: int = 500):
    _initialize()
    now = int(time.time() * 1000)
    start = max(now - RETENTION_MS, int(start_ms or now - RETENTION_MS))
    end = min(now, int(end_ms or now))
    # Only confirmed filled entries belong in Decision Snapshot. Keep pending and
    # failed evaluation records internally so their execution outcome can be updated,
    # but never expose them through the history list or its Excel export.
    clauses = ["evaluated_at_ms >= ?", "evaluated_at_ms <= ?", "UPPER(COALESCE(decision,'')) IN ('BUY','SELL')", "UPPER(COALESCE(execution_status,'')) = 'FILLED'"]
    args: list[Any] = [start, end]
    if symbol:
        clauses.append("symbol = ?")
        args.append(symbol.upper())
    args.append(max(1, min(2000, int(limit))))
    with _lock, _connect() as conn:
        rows = conn.execute("SELECT decision_id,evaluated_at_ms,symbol,decision,side,score,candidate_id,entry_order_id,execution_status FROM decisions WHERE " + " AND ".join(clauses) + " ORDER BY evaluated_at_ms DESC LIMIT ?", args).fetchall()
    return [dict(row) for row in rows]

def get_decision(decision_id: str):
    _initialize()
    with _lock, _connect() as conn:
        row = conn.execute("SELECT payload_json FROM decisions WHERE decision_id=?", (decision_id,)).fetchone()
    return json.loads(row["payload_json"]) if row else None

def store_status():
    _initialize()
    now = int(time.time() * 1000)
    with _lock, _connect() as conn:
        conn.execute("DELETE FROM decisions WHERE evaluated_at_ms < ?", (now-RETENTION_MS,))
        count = conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        oldest = conn.execute("SELECT MIN(evaluated_at_ms) FROM decisions").fetchone()[0]
    return {"storage":"RENDER_EPHEMERAL_SQLITE","retention_hours":72,"decision_count":count,
            "oldest_decision_at_ms":oldest,"durability":"BEST_EFFORT_UNTIL_RENDER_RESTART_OR_REDEPLOY",
            "persistent_disk":False}

def update_decision_execution(decision_id: str, execution: dict[str, Any]) -> None:
    """Attach the final Stage 4 outcome to the original immutable decision record."""
    _initialize()
    with _lock, _connect() as conn:
        row = conn.execute("SELECT payload_json FROM decisions WHERE decision_id=?", (decision_id,)).fetchone()
        if not row:
            return
        payload = json.loads(row["payload_json"])
        payload["demo_execution"] = dict(execution)
        def _entry_id(value):
            if not isinstance(value, dict):
                return None
            for key in ("entry_order_id", "exchange_order_id", "order_id", "orderId"):
                candidate = value.get(key)
                if candidate not in (None, "", 0, "0"):
                    return str(candidate)
            for key in ("execution", "reservation", "risk_reservation", "entry_order", "order", "result"):
                candidate = _entry_id(value.get(key))
                if candidate:
                    return candidate
            return None
        entry_order_id = _entry_id(execution)
        if entry_order_id:
            payload["entry_order_id"] = entry_order_id
        conn.execute("UPDATE decisions SET execution_status=?,entry_order_id=?,payload_json=? WHERE decision_id=?",
                     (execution.get("status"), str(entry_order_id) if entry_order_id else None,
                      json.dumps(payload,separators=(",",":"),ensure_ascii=False,default=str), decision_id))


def find_decision_by_entry_order(entry_order_id: str, symbol: str | None = None, side: str | None = None):
    """Return the decision linked by the exact Binance entry order ID; never guess by symbol/time."""
    _initialize()
    if not entry_order_id:
        return None
    clauses = ["entry_order_id = ?"]
    args: list[Any] = [str(entry_order_id)]
    if symbol:
        clauses.append("symbol = ?")
        args.append(symbol.upper())
    if side:
        normalized = side.upper()
        accepted = ("LONG", "BUY") if normalized in {"LONG", "BUY"} else ("SHORT", "SELL") if normalized in {"SHORT", "SELL"} else (normalized,)
        clauses.append("UPPER(COALESCE(side,'')) IN (" + ",".join("?" for _ in accepted) + ")")
        args.extend(accepted)
    args.append(int(time.time() * 1000) - RETENTION_MS)
    with _lock, _connect() as conn:
        row = conn.execute(
            "SELECT decision_id,evaluated_at_ms,symbol,decision,side,score,entry_order_id,payload_json "
            "FROM decisions WHERE " + " AND ".join(clauses) + " AND evaluated_at_ms >= ? "
            "ORDER BY evaluated_at_ms DESC LIMIT 1", args
        ).fetchone()
    if not row:
        return None
    return {"decision_id": row["decision_id"], "evaluated_at_ms": row["evaluated_at_ms"],
            "symbol": row["symbol"], "decision": row["decision"], "side": row["side"],
            "score": row["score"], "entry_order_id": row["entry_order_id"]}
