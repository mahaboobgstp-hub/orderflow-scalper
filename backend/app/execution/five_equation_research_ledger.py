"""Local Five-Equation prediction-vs-market tick research ledger.

Supabase is deliberately not used. Configure FLOW_RESEARCH_LEDGER_PATH to a
persistent mounted volume to retain records across Render instance replacement.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import tempfile
import time
from pathlib import Path
from typing import Any


class FiveEquationResearchLedger:
    def __init__(self, path: str | None = None):
        self.path = path or os.getenv("FLOW_RESEARCH_LEDGER_PATH", os.path.join(tempfile.gettempdir(), "orderflow_five_equation_research.sqlite3"))
        self._lock = threading.RLock()
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS predictions (
                trade_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL,
                entry_time_ms INTEGER NOT NULL, entry_price REAL NOT NULL,
                predicted_target REAL, predicted_duration_ms INTEGER,
                predicted_reversal_ms INTEGER, stop_loss REAL, take_profit REAL,
                status TEXT NOT NULL DEFAULT 'OPEN', metadata_json TEXT NOT NULL DEFAULT '{}'
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS actual_ticks (
                trade_id TEXT NOT NULL, tick_no INTEGER NOT NULL, exchange_time_ms INTEGER,
                received_time_ms INTEGER NOT NULL, price REAL NOT NULL,
                quantity REAL, aggressor TEXT, trade_id_exchange TEXT,
                PRIMARY KEY(trade_id, tick_no)
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS idx_actual_ticks_trade_time ON actual_ticks(trade_id, exchange_time_ms)")

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    def open_prediction(self, *, trade_id: str, symbol: str, side: str, entry_time_ms: int,
                        entry_price: float, predicted_target: float | None,
                        predicted_duration_ms: int | None, predicted_reversal_ms: int | None,
                        stop_loss: float | None, take_profit: float | None,
                        metadata: dict[str, Any] | None = None):
        with self._lock, self._connect() as db:
            db.execute("""INSERT OR REPLACE INTO predictions
                (trade_id,symbol,side,entry_time_ms,entry_price,predicted_target,
                 predicted_duration_ms,predicted_reversal_ms,stop_loss,take_profit,status,metadata_json)
                 VALUES (?,?,?,?,?,?,?,?,?,?, 'OPEN', ?)""",
                (trade_id, symbol, side, int(entry_time_ms), float(entry_price),
                 predicted_target, predicted_duration_ms, predicted_reversal_ms,
                 stop_loss, take_profit, json.dumps(metadata or {}, default=str)))

    def record_tick(self, *, symbol: str, price: float, exchange_time_ms: int,
                    received_time_ms: int, quantity: float | None = None,
                    aggressor: str | None = None, exchange_trade_id: str | None = None):
        if price <= 0:
            return
        with self._lock, self._connect() as db:
            rows = db.execute("SELECT trade_id FROM predictions WHERE symbol=? AND status='OPEN'", (symbol.upper(),)).fetchall()
            for row in rows:
                trade_id = row["trade_id"]
                next_no = db.execute("SELECT COALESCE(MAX(tick_no),0)+1 FROM actual_ticks WHERE trade_id=?", (trade_id,)).fetchone()[0]
                db.execute("""INSERT OR IGNORE INTO actual_ticks
                    (trade_id,tick_no,exchange_time_ms,received_time_ms,price,quantity,aggressor,trade_id_exchange)
                    VALUES (?,?,?,?,?,?,?,?)""",
                    (trade_id, next_no, int(exchange_time_ms), int(received_time_ms),
                     float(price), quantity, aggressor, exchange_trade_id))

    def close_prediction(self, trade_id: str, *, exit_time_ms: int, exit_price: float, exit_reason: str):
        with self._lock, self._connect() as db:
            db.execute("UPDATE predictions SET status='CLOSED', metadata_json=json_set(metadata_json,'$.exit_time_ms',?,'$.exit_price',?,'$.exit_reason',?) WHERE trade_id=?",
                       (int(exit_time_ms), float(exit_price), str(exit_reason), trade_id))

    def snapshot(self, trade_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as db:
            row = db.execute("SELECT * FROM predictions WHERE trade_id=?", (trade_id,)).fetchone()
            if row is None:
                return None
            ticks = [dict(x) for x in db.execute("SELECT * FROM actual_ticks WHERE trade_id=? ORDER BY tick_no", (trade_id,))]
            result = dict(row)
            result["metadata"] = json.loads(result.pop("metadata_json") or "{}")
            result["ticks"] = ticks
            favourable = [x["price"] for x in ticks if (x["price"]-row["entry_price"])*(1 if row["side"]=="BUY" else -1) > 0]
            adverse = [x["price"] for x in ticks if (x["price"]-row["entry_price"])*(1 if row["side"]=="BUY" else -1) < 0]
            result["tick_count"] = len(ticks)
            result["max_favourable_price"] = (max(favourable) if row["side"]=="BUY" else min(favourable)) if favourable else row["entry_price"]
            result["max_adverse_price"] = (min(adverse) if row["side"]=="BUY" else max(adverse)) if adverse else row["entry_price"]
            direction = 1 if row["side"] == "BUY" else -1
            best = float(row["entry_price"])
            first_favourable = None
            first_reversal = None
            target_tick = None
            target = row["predicted_target"]
            for tick in ticks:
                price = float(tick["price"])
                favourable_move = (price - float(row["entry_price"])) * direction
                if favourable_move > 0 and first_favourable is None:
                    first_favourable = tick
                if target is not None and ((price >= float(target)) if direction == 1 else (price <= float(target))):
                    target_tick = tick
                    break
                improved = price > best if direction == 1 else price < best
                if improved:
                    best = price
                elif first_favourable is not None and first_reversal is None and ((price < best) if direction == 1 else (price > best)):
                    first_reversal = tick
            result["first_favourable_tick"] = first_favourable
            result["first_reversal_tick"] = first_reversal
            result["target_reached_tick"] = target_tick
            result["ticks_until_first_favourable"] = first_favourable["tick_no"] if first_favourable else None
            result["ticks_survived_before_first_reversal"] = first_reversal["tick_no"] - 1 if first_reversal else None
            result["milliseconds_until_first_reversal"] = (
                first_reversal["exchange_time_ms"] - row["entry_time_ms"]
                if first_reversal else None
            )
            result["target_reached"] = target_tick is not None
            result["ticks_until_target"] = target_tick["tick_no"] if target_tick else None
            return result
