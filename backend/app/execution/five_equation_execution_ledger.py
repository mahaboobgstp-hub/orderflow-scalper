"""SQLite journal for Five-Equation Demo execution and paired protection state.

Set FIVE_EQUATION_LEDGER_PATH to a Render persistent-disk path (for example
/var/data/five-equation-ledger.sqlite3). The default is local ./data for dev.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any


class FiveEquationExecutionLedger:
    def __init__(self, path: str | None = None):
        self.path = path or os.getenv(
            "FIVE_EQUATION_LEDGER_PATH",
            "data/five-equation-ledger.sqlite3",
        )
        Path(self.path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS five_equation_positions (
                    symbol TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    updated_ms INTEGER NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS five_equation_protection_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_ms INTEGER NOT NULL
                )
            """)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        return db

    def save_position(self, *, symbol: str, order_id: str, state: dict[str, Any]) -> None:
        payload = json.dumps(state, separators=(",", ":"), default=str, allow_nan=False)
        now = int(time.time() * 1000)
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                INSERT INTO five_equation_positions(symbol,order_id,state_json,updated_ms)
                VALUES(?,?,?,?)
                ON CONFLICT(symbol) DO UPDATE SET
                  order_id=excluded.order_id,
                  state_json=excluded.state_json,
                  updated_ms=excluded.updated_ms
            """, (symbol.upper(), str(order_id), payload, now))
            db.execute("""
                INSERT INTO five_equation_protection_events(symbol,event_type,payload_json,created_ms)
                VALUES(?,?,?,?)
            """, (symbol.upper(), "STATE_CHECKPOINT", payload, now))
            db.commit()

    def load_positions(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT symbol,order_id,state_json,updated_ms FROM five_equation_positions ORDER BY updated_ms"
            ).fetchall()
        result = []
        for row in rows:
            try:
                result.append({
                    "symbol": row["symbol"], "order_id": row["order_id"],
                    "state": json.loads(row["state_json"]), "updated_ms": row["updated_ms"],
                })
            except (TypeError, ValueError):
                continue
        return result

    def delete_position(self, symbol: str) -> None:
        with self._lock, self._connect() as db:
            db.execute("DELETE FROM five_equation_positions WHERE symbol=?", (symbol.upper(),))

    def record_event(self, *, symbol: str, event_type: str, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, separators=(",", ":"), default=str, allow_nan=False)
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT INTO five_equation_protection_events(symbol,event_type,payload_json,created_ms) VALUES(?,?,?,?)",
                (symbol.upper(), event_type, encoded, int(time.time() * 1000)),
            )
