"""Diagnostic-only rolling audit trail for every Independent Flow symbol evaluation."""
from __future__ import annotations
import json, os, sqlite3, threading, time, uuid
from pathlib import Path
from typing import Any

DB_PATH = os.getenv("FLOW_ENTRY_AUDIT_DB_PATH", "/tmp/orderflow-entry-audit.sqlite3")
RETENTION_MS = 72 * 60 * 60 * 1000
_lock = threading.RLock()
_ready = False
_last_write: dict[str, int] = {}

def _connect():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=5)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA busy_timeout=5000")
    return c

def _init():
    global _ready
    with _lock:
        if _ready: return
        with _connect() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS flow_entry_audits (
                audit_id TEXT PRIMARY KEY, evaluated_at_ms INTEGER NOT NULL,
                symbol TEXT NOT NULL, side TEXT, stage TEXT NOT NULL,
                rejection_reasons_json TEXT NOT NULL, payload_json TEXT NOT NULL)""")
            c.execute("CREATE INDEX IF NOT EXISTS idx_flow_audit_time ON flow_entry_audits(evaluated_at_ms DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_flow_audit_symbol_time ON flow_entry_audits(symbol,evaluated_at_ms DESC)")
        _ready = True

def record_flow_entry_audit(payload: dict[str, Any], *, min_interval_ms: int = 1000) -> bool:
    """Store at most one diagnostic snapshot/second/symbol; never gates execution."""
    _init()
    now = int(payload.get("evaluated_at_ms") or time.time()*1000)
    symbol = str(payload.get("symbol") or "").upper()
    if not symbol: return False
    with _lock:
        if now - _last_write.get(symbol, 0) < min_interval_ms: return False
        _last_write[symbol] = now
        stage = str(payload.get("stage") or "UNKNOWN")
        reasons = payload.get("rejection_reasons") or []
        with _connect() as c:
            c.execute("INSERT INTO flow_entry_audits VALUES (?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, now, symbol, payload.get("side"), stage,
                 json.dumps(reasons, separators=(",",":")),
                 json.dumps(payload, separators=(",",":"), default=str)))
            c.execute("DELETE FROM flow_entry_audits WHERE evaluated_at_ms < ?", (int(time.time()*1000)-RETENTION_MS,))
    return True

def list_flow_entry_audits(start_ms=None, end_ms=None, symbol=None, limit=500):
    _init(); now=int(time.time()*1000)
    start=max(now-RETENTION_MS, int(start_ms or now-RETENTION_MS))
    end=min(now, int(end_ms or now))
    clauses=["evaluated_at_ms>=?","evaluated_at_ms<=?"]; args=[start,end]
    if symbol: clauses.append("symbol=?"); args.append(str(symbol).upper())
    args.append(max(1,min(5000,int(limit))))
    with _lock, _connect() as c:
        rows=c.execute("SELECT payload_json FROM flow_entry_audits WHERE "+" AND ".join(clauses)+" ORDER BY evaluated_at_ms DESC LIMIT ?",args).fetchall()
    return [json.loads(r["payload_json"]) for r in rows]

def flow_entry_audit_status():
    _init(); now=int(time.time()*1000)
    with _lock, _connect() as c:
        c.execute("DELETE FROM flow_entry_audits WHERE evaluated_at_ms < ?",(now-RETENTION_MS,))
        count=c.execute("SELECT COUNT(*) FROM flow_entry_audits").fetchone()[0]
        oldest=c.execute("SELECT MIN(evaluated_at_ms) FROM flow_entry_audits").fetchone()[0]
    return {"storage":"RENDER_EPHEMERAL_SQLITE","retention_hours":72,"evaluation_count":count,
            "oldest_evaluation_at_ms":oldest,"sampling":"MAX_ONE_RECORD_PER_SYMBOL_PER_SECOND",
            "durability":"BEST_EFFORT_UNTIL_RENDER_RESTART_OR_REDEPLOY"}
