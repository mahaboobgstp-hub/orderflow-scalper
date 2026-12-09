"""Durable, atomic risk reservations for Binance Futures Demo execution.

The ledger is fail-closed: every mutating operation is a SQLite transaction,
and any database error must be treated by callers as a rejected trade.
"""
from __future__ import annotations

from contextlib import contextmanager

import json
import math
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ACTIVE_STATES = ("RESERVED", "SUBMITTED", "UNKNOWN", "OPEN")


class RiskLedgerError(RuntimeError):
    """Base class for risk-ledger failures."""


class ReservationRejected(RiskLedgerError):
    """A reservation was denied by risk policy or state."""


@dataclass(frozen=True)
class RiskLimits:
    max_daily_loss_pct: float = 2.0
    max_total_exposure_pct: float = 25.0
    max_position_notional_pct: float = 25.0
    max_total_open_risk_pct: float = 3.0
    max_trades_per_day: int = 20
    max_open_positions: int = 10
    same_symbol_cooldown_seconds: int = 120
    max_consecutive_losses: int = 3
    max_leverage: float = 5.0
    max_risk_per_trade_pct: float = 0.5

    def __post_init__(self):
        percent_limits = {
            "max_daily_loss_pct": (self.max_daily_loss_pct, 0.01, 100.0),
            "max_total_exposure_pct": (self.max_total_exposure_pct, 0.01, 500.0),
            "max_position_notional_pct": (self.max_position_notional_pct, 0.01, 100.0),
            "max_total_open_risk_pct": (self.max_total_open_risk_pct, 0.01, 100.0),
            "max_risk_per_trade_pct": (self.max_risk_per_trade_pct, 0.01, 5.0),
            "max_leverage": (self.max_leverage, 1.0, 20.0),
        }
        for name, (value, minimum, maximum) in percent_limits.items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)) or not minimum <= float(value) <= maximum:
                raise ValueError(f"{name} must be between {minimum} and {maximum}.")
        for name, value in {
            "max_trades_per_day": self.max_trades_per_day,
            "max_open_positions": self.max_open_positions,
            "max_consecutive_losses": self.max_consecutive_losses,
        }.items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or int(value) != value or int(value) < 1:
                raise ValueError(f"{name} must be a positive integer.")
        cooldown = self.same_symbol_cooldown_seconds
        if isinstance(cooldown, bool) or not isinstance(cooldown, (int, float)) or int(cooldown) != cooldown or not 0 <= int(cooldown) <= 3600:
            raise ValueError("same_symbol_cooldown_seconds must be an integer between 0 and 3600.")


def _finite_positive(value: Any, label: str, allow_zero: bool = False) -> float:
    if isinstance(value, bool):
        raise ReservationRejected(f"{label} must be numeric and finite.")
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ReservationRejected(f"{label} must be numeric and finite.") from exc
    if not math.isfinite(parsed) or (parsed < 0 if allow_zero else parsed <= 0):
        raise ReservationRejected(f"{label} must be {'non-negative' if allow_zero else 'positive'} and finite.")
    return parsed


class SQLiteRiskLedger:
    """SQLite risk ledger with BEGIN IMMEDIATE atomic exposure reservations.

    Use a database path on a persistent mounted volume in deployment. A path on
    ephemeral container storage survives process restart but not instance loss.
    """

    def __init__(self, db_path: str | Path | None = None):
        requested_path = str(db_path or os.getenv("ORDERFLOW_RISK_DB", "data/orderflow-risk.sqlite3"))
        self._is_memory = requested_path == ":memory:"
        if self._is_memory:
            self.db_path = f"file:orderflow-risk-{id(self)}?mode=memory&cache=shared"
            self._anchor = sqlite3.connect(self.db_path, timeout=10, isolation_level=None, uri=True)
        else:
            self.db_path = str(Path(requested_path).expanduser())
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10, isolation_level=None, uri=self._is_memory)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA foreign_keys=ON")
        if not self._is_memory:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
        return conn

    @contextmanager
    def _connection(self):
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _active_totals(row) -> tuple[float, float]:
        status = row["status"]
        if status == "OPEN":
            return float(row["filled_notional"]), float(row["filled_risk_cash"])
        if status in ("PARTIAL", "UNKNOWN") and float(row["filled_quantity"]) > 0:
            remaining = max(0.0, float(row["quantity"]) - float(row["filled_quantity"]))
            remaining_notional = remaining * float(row["entry_price"])
            remaining_risk = remaining * abs(float(row["entry_price"]) - float(row["stop_loss_price"])) + remaining * (float(row["entry_price"]) + float(row["stop_loss_price"])) * float(row["fee_rate"])
            return float(row["filled_notional"]) + remaining_notional, float(row["filled_risk_cash"]) + remaining_risk
        return float(row["notional"]), float(row["risk_cash"])

    def _initialize(self) -> None:
        with self._connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS risk_reservations (
                    idempotency_key TEXT PRIMARY KEY,
                    client_order_id TEXT NOT NULL UNIQUE,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity REAL NOT NULL,
                    entry_price REAL NOT NULL,
                    stop_loss_price REAL NOT NULL,
                    fee_rate REAL NOT NULL,
                    equity REAL NOT NULL,
                    max_daily_loss_cash REAL NOT NULL,
                    max_total_exposure_cash REAL NOT NULL,
                    max_total_open_risk_cash REAL NOT NULL,
                    max_position_notional_cash REAL NOT NULL,
                    max_risk_per_trade_cash REAL NOT NULL,
                    max_consecutive_losses INTEGER NOT NULL,
                    risk_breach_reason TEXT,
                    notional REAL NOT NULL,
                    risk_cash REAL NOT NULL,
                    filled_quantity REAL NOT NULL DEFAULT 0,
                    filled_notional REAL NOT NULL DEFAULT 0,
                    filled_risk_cash REAL NOT NULL DEFAULT 0,
                    leverage REAL NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN','RELEASED','CLOSED')),
                    exchange_order_id TEXT UNIQUE,
                    created_ms INTEGER NOT NULL,
                    updated_ms INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS risk_closed_trades (
                    idempotency_key TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    net_pnl REAL NOT NULL,
                    closed_ms INTEGER NOT NULL,
                    FOREIGN KEY(idempotency_key) REFERENCES risk_reservations(idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS risk_manual_close_events (
                    close_client_order_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
                    close_order_id TEXT NOT NULL,
                    reservation_keys TEXT NOT NULL,
                    net_pnl REAL NOT NULL,
                    closed_ms INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS risk_fill_events (
                    fill_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL,
                    quantity REAL NOT NULL,
                    notional REAL NOT NULL,
                    risk_cash REAL NOT NULL,
                    created_ms INTEGER NOT NULL,
                    FOREIGN KEY(idempotency_key) REFERENCES risk_reservations(idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS risk_reconciliation_events (
                    reconciliation_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL,
                    client_order_id TEXT NOT NULL,
                    exchange_status TEXT NOT NULL,
                    order_id TEXT,
                    filled_quantity REAL NOT NULL,
                    filled_notional REAL NOT NULL,
                    filled_risk_cash REAL NOT NULL,
                    created_ms INTEGER NOT NULL,
                    FOREIGN KEY(idempotency_key) REFERENCES risk_reservations(idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS risk_protective_orders (
                    protection_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL,
                    role TEXT NOT NULL CHECK(role IN ('STOP_LOSS','TAKE_PROFIT')),
                    side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
                    trigger_price REAL NOT NULL,
                    client_order_id TEXT NOT NULL UNIQUE,
                    exchange_order_id TEXT UNIQUE,
                    exchange_symbol TEXT, exchange_side TEXT, exchange_type TEXT,
                    exchange_trigger_price REAL, exchange_status TEXT,
                    verified_at_ms INTEGER, verified_position_quantity REAL,
                    status TEXT NOT NULL CHECK(status IN ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN','CANCELED','FAILED','TRIGGERED')),
                    failure_reason TEXT,
                    created_ms INTEGER NOT NULL,
                    updated_ms INTEGER NOT NULL,
                    UNIQUE(idempotency_key,role),
                    FOREIGN KEY(idempotency_key) REFERENCES risk_reservations(idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS risk_protection_reconciliation_events (
                    reconciliation_id TEXT PRIMARY KEY,
                    protection_id TEXT NOT NULL,
                    client_order_id TEXT NOT NULL,
                    exchange_status TEXT NOT NULL,
                    exchange_order_id TEXT,
                    created_ms INTEGER NOT NULL,
                    FOREIGN KEY(protection_id) REFERENCES risk_protective_orders(protection_id)
                );
                CREATE TABLE IF NOT EXISTS risk_control_state (
                    singleton_id INTEGER PRIMARY KEY CHECK(singleton_id=1),
                    kill_switch_active INTEGER NOT NULL DEFAULT 1,
                    kill_switch_reason TEXT,
                    updated_ms INTEGER NOT NULL
                );
                INSERT OR IGNORE INTO risk_control_state(singleton_id,kill_switch_active,kill_switch_reason,updated_ms)
                VALUES(1,1,'SAFE_DEFAULT_UNINITIALIZED',0);
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS risk_breach_resolutions (
                    idempotency_key TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    breach_reason TEXT NOT NULL,
                    resolution_status TEXT NOT NULL CHECK(resolution_status='RESOLVED'),
                    resolution_notes TEXT NOT NULL,
                    exchange_snapshot TEXT NOT NULL,
                    resolved_by TEXT NOT NULL,
                    resolved_at_ms INTEGER NOT NULL,
                    FOREIGN KEY(idempotency_key) REFERENCES risk_reservations(idempotency_key)
                )
            """)
            required_columns = {
                "risk_reservations": {"idempotency_key","client_order_id","symbol","side","quantity","entry_price","stop_loss_price","fee_rate","equity","max_daily_loss_cash","max_total_exposure_cash","max_total_open_risk_cash","max_position_notional_cash","max_risk_per_trade_cash","max_consecutive_losses","risk_breach_reason","notional","risk_cash","filled_quantity","filled_notional","filled_risk_cash","leverage","status","exchange_order_id","created_ms","updated_ms"},
                "risk_closed_trades": {"idempotency_key","symbol","net_pnl","closed_ms"},
                "risk_fill_events": {"fill_id","idempotency_key","quantity","notional","risk_cash","created_ms"},
                "risk_reconciliation_events": {"reconciliation_id","idempotency_key","client_order_id","exchange_status","order_id","filled_quantity","filled_notional","filled_risk_cash","created_ms"},
                "risk_protective_orders": {"protection_id","idempotency_key","role","side","trigger_price","client_order_id","exchange_order_id","status","failure_reason","created_ms","updated_ms"},
                "risk_protection_reconciliation_events": {"reconciliation_id","protection_id","client_order_id","exchange_status","exchange_order_id","created_ms"},
                "risk_control_state": {"singleton_id","kill_switch_active","kill_switch_reason","updated_ms"},
            }
            missing = {}
            for table, required in required_columns.items():
                actual = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
                absent = required - actual
                if absent:
                    missing[table] = sorted(absent)
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if version > 7:
                raise RiskLedgerError(f"Risk ledger schema version {version} is newer than this code; fail closed.")
            if missing:
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason='SCHEMA_MIGRATION_REQUIRED',updated_ms=? WHERE singleton_id=1",(self._now_ms(),))
                conn.commit()
                raise RiskLedgerError(f"Existing risk ledger schema is incompatible; manual migration and reconciliation required. Missing columns: {missing}")
            reservation_columns = {row["name"] for row in conn.execute("PRAGMA table_info(risk_reservations)").fetchall()}
            if "execution_mode" not in reservation_columns:
                conn.execute("ALTER TABLE risk_reservations ADD COLUMN execution_mode TEXT NOT NULL DEFAULT 'AUTONOMOUS_DEMO' CHECK(execution_mode IN ('AUTONOMOUS_DEMO','MANUAL_DEMO'))")
            protection_columns = {row["name"] for row in conn.execute("PRAGMA table_info(risk_protective_orders)").fetchall()}
            for name, sql_type in (("exchange_symbol","TEXT"),("exchange_side","TEXT"),("exchange_type","TEXT"),("exchange_trigger_price","REAL"),("exchange_status","TEXT"),("verified_at_ms","INTEGER"),("verified_position_quantity","REAL")):
                if name not in protection_columns:
                    conn.execute("ALTER TABLE risk_protective_orders ADD COLUMN " + name + " " + sql_type)
            reservation_columns = {row["name"] for row in conn.execute("PRAGMA table_info(risk_reservations)").fetchall()}
            if "submission_started" not in reservation_columns:
                conn.execute("ALTER TABLE risk_reservations ADD COLUMN submission_started INTEGER")
                conn.execute("UPDATE risk_reservations SET submission_started=1 WHERE submission_started IS NULL")
            if "submission_started_ms" not in reservation_columns:
                conn.execute("ALTER TABLE risk_reservations ADD COLUMN submission_started_ms INTEGER")
            conn.execute("PRAGMA user_version=7")

    @staticmethod
    def _utc_day_start_ms(now_ms: int) -> int:
        dt = datetime.fromtimestamp(now_ms / 1000, timezone.utc)
        start = datetime(dt.year, dt.month, dt.day, tzinfo=timezone.utc)
        return int(start.timestamp() * 1000)

    def _now_ms(self) -> int:
        return int(time.time() * 1000)

    def set_kill_switch(self, active: bool, reason: str = "OPERATOR_HALT", now_ms: int | None = None) -> dict[str, Any]:
        ts = int(now_ms if now_ms is not None else self._now_ms())
        clean_reason = (str(reason)[:160] if active else None)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE risk_control_state SET kill_switch_active=?,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",
                (int(bool(active)), clean_reason, ts),
            )
            conn.commit()
        return {"active": bool(active), "reason": clean_reason, "updated_ms": ts}

    def kill_switch_status(self) -> dict[str, Any]:
        with self._connection() as conn:
            row = conn.execute("SELECT kill_switch_active,kill_switch_reason,updated_ms FROM risk_control_state WHERE singleton_id=1").fetchone()
        if row is None:
            raise RiskLedgerError("Risk control state missing; fail closed.")
        return {"active": bool(row["kill_switch_active"]), "reason": row["kill_switch_reason"], "updated_ms": row["updated_ms"]}

    def reserve_entry(
        self,
        *,
        idempotency_key: str,
        client_order_id: str,
        symbol: str,
        side: str,
        quantity: float,
        entry_price: float,
        stop_loss_price: float,
        leverage: float,
        equity: float,
        fee_rate: float = 0.0004,
        limits: RiskLimits = RiskLimits(),
        now_ms: int | None = None,
        execution_mode: str = "AUTONOMOUS_DEMO",
    ) -> dict[str, Any]:
        """Reserve risk using independently calculated notional and stop risk."""
        key = str(idempotency_key or "").strip()
        sym = str(symbol or "").strip().upper()
        direction = str(side or "").strip().upper()
        mode = str(execution_mode or "AUTONOMOUS_DEMO").strip().upper()
        if mode not in {"AUTONOMOUS_DEMO", "MANUAL_DEMO"}:
            raise ReservationRejected("INVALID_EXECUTION_MODE")
        client_id = str(client_order_id or "").strip()
        if not key or len(key) > 128:
            raise ReservationRejected("A 1-128 character idempotency key is required.")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id):
            raise ReservationRejected("A valid 1-36 character client order ID is required.")
        if not sym or not sym.isalnum() or len(sym) > 30:
            raise ReservationRejected("Invalid symbol.")
        if direction not in {"BUY", "SELL"}:
            raise ReservationRejected("Side must be BUY or SELL.")
        qty = _finite_positive(quantity, "quantity")
        entry = _finite_positive(entry_price, "entry_price")
        stop = _finite_positive(stop_loss_price, "stop_loss_price")
        lev = _finite_positive(leverage, "leverage")
        account_equity = _finite_positive(equity, "equity")
        fees = _finite_positive(fee_rate, "fee_rate", allow_zero=True)
        if fees > 0.05:
            raise ReservationRejected("fee_rate must be at most 0.05.")
        if (direction == "BUY" and stop >= entry) or (direction == "SELL" and stop <= entry):
            raise ReservationRejected("Stop loss is not on the protective side of entry.")
        exposure = qty * entry
        risk = qty * abs(entry - stop) + qty * (entry + stop) * fees
        if not math.isfinite(exposure) or not math.isfinite(risk) or exposure <= 0 or risk <= 0:
            raise ReservationRejected("Calculated notional or stop risk is invalid.")

        ts = int(now_ms if now_ms is not None else self._now_ms())
        day_start = self._utc_day_start_ms(ts)
        daily_limit = account_equity * limits.max_daily_loss_pct / 100
        single_notional_limit = account_equity * limits.max_position_notional_pct / 100
        total_exposure_limit = account_equity * limits.max_total_exposure_pct / 100
        open_risk_limit = account_equity * limits.max_total_open_risk_pct / 100
        per_trade_risk_limit = account_equity * limits.max_risk_per_trade_pct / 100

        if risk > per_trade_risk_limit:
            raise ReservationRejected("PER_TRADE_RISK_LIMIT_EXCEEDED")
        if exposure > single_notional_limit:
            raise ReservationRejected("SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED")
        if lev > limits.max_leverage:
            raise ReservationRejected("MAX_LEVERAGE_EXCEEDED")

        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            kill = conn.execute("SELECT kill_switch_active,kill_switch_reason FROM risk_control_state WHERE singleton_id=1").fetchone()
            if kill is None or (mode != "MANUAL_DEMO" and bool(kill["kill_switch_active"])):
                conn.rollback()
                raise ReservationRejected("RISK_KILL_SWITCH_ACTIVE_OR_UNINITIALIZED")
            existing = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if existing is not None:
                same = (existing["execution_mode"] == mode and existing["client_order_id"] == client_id and existing["symbol"] == sym and existing["side"] == direction and
                         math.isclose(existing["quantity"], qty) and math.isclose(existing["entry_price"], entry) and
                         math.isclose(existing["stop_loss_price"], stop) and math.isclose(existing["fee_rate"], fees) and
                         math.isclose(existing["notional"], exposure) and math.isclose(existing["risk_cash"], risk) and
                         math.isclose(existing["leverage"], lev))
                conn.rollback()
                if same:
                    return dict(existing)
                raise ReservationRejected("IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_ORDER")

            active = conn.execute(
                "SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')"
            ).fetchall()
            same_symbol = [row for row in active if row["symbol"] == sym]
            if same_symbol:
                eligible_manual_add = (
                    mode == "MANUAL_DEMO"
                    and all(row["execution_mode"] == "MANUAL_DEMO"
                            and row["status"] == "OPEN"
                            and row["side"] == direction for row in same_symbol)
                )
                if not eligible_manual_add:
                    conn.rollback()
                    raise ReservationRejected("SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")
            if mode != "MANUAL_DEMO":
                cooldown_ms = int(limits.same_symbol_cooldown_seconds) * 1000
                if cooldown_ms > 0:
                    recent_entry = conn.execute(
                        "SELECT MAX(created_ms) FROM risk_reservations WHERE symbol=? AND status!='RELEASED'",
                        (sym,),
                    ).fetchone()[0]
                    recent_close = conn.execute(
                        """SELECT MAX(c.closed_ms)
                           FROM risk_closed_trades c
                           JOIN risk_reservations r ON r.idempotency_key=c.idempotency_key
                           WHERE r.symbol=?""",
                        (sym,),
                    ).fetchone()[0]
                    recent_values = [int(value) for value in (recent_entry, recent_close) if value is not None]
                    recent = max(recent_values) if recent_values else None
                    if recent is not None and ts - recent < cooldown_ms:
                        conn.rollback()
                        remaining = max(0, cooldown_ms - (ts - recent))
                        raise ReservationRejected(f"SAME_SYMBOL_ENTRY_COOLDOWN_ACTIVE:{remaining}")
            if mode == "MANUAL_DEMO":
                same_symbol_notional = sum(
                    float(row["filled_notional"]) if row["status"] == "OPEN"
                    else self._active_totals(row)[0]
                    for row in same_symbol
                )
                if same_symbol_notional + exposure > single_notional_limit:
                    conn.rollback()
                    raise ReservationRejected("AGGREGATE_POSITION_NOTIONAL_LIMIT_EXCEEDED")
                same_symbol_risk = sum(self._active_totals(row)[1] for row in same_symbol)
                if same_symbol_risk + risk > open_risk_limit:
                    conn.rollback()
                    raise ReservationRejected("AGGREGATE_POSITION_RISK_LIMIT_EXCEEDED")
            active_notional = sum(self._active_totals(row)[0] for row in active)
            active_risk = sum(self._active_totals(row)[1] for row in active)
            active_symbols = {row["symbol"] for row in active}
            if active_notional + exposure > total_exposure_limit:
                conn.rollback()
                raise ReservationRejected("TOTAL_EXPOSURE_LIMIT_EXCEEDED")
            if active_risk + risk > open_risk_limit:
                conn.rollback()
                raise ReservationRejected("TOTAL_OPEN_RISK_LIMIT_EXCEEDED")
            if len(active_symbols) + 1 > limits.max_open_positions:
                conn.rollback()
                raise ReservationRejected("MAX_OPEN_POSITIONS_REACHED")

            closed_today = conn.execute(
                "SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=?",
                (day_start, ts),
            ).fetchall()
            daily_net = sum(float(row["net_pnl"]) for row in closed_today)
            daily_loss = max(0.0, -daily_net)
            if daily_loss >= daily_limit or daily_loss + active_risk + risk > daily_limit:
                conn.rollback()
                raise ReservationRejected("DAILY_LOSS_RISK_BUDGET_EXCEEDED")

            daily_entries = conn.execute(
                "SELECT COUNT(*) FROM risk_reservations WHERE created_ms>=? AND created_ms<=? AND status!='RELEASED'",
                (day_start, ts),
            ).fetchone()[0]
            if daily_entries >= limits.max_trades_per_day:
                conn.rollback()
                raise ReservationRejected("DAILY_TRADE_LIMIT_REACHED")

            losses = conn.execute(
                "SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=? ORDER BY closed_ms DESC,idempotency_key DESC",
                (day_start, ts),
            ).fetchall()
            consecutive = 0
            for row in losses:
                if float(row["net_pnl"]) < 0:
                    consecutive += 1
                else:
                    break
            if consecutive >= limits.max_consecutive_losses:
                conn.rollback()
                raise ReservationRejected("CONSECUTIVE_LOSS_LIMIT_REACHED")

            try:
                conn.execute(
                    """INSERT INTO risk_reservations
                    (idempotency_key,client_order_id,symbol,side,quantity,entry_price,stop_loss_price,fee_rate,equity,max_daily_loss_cash,max_total_exposure_cash,max_total_open_risk_cash,max_position_notional_cash,max_risk_per_trade_cash,max_consecutive_losses,notional,risk_cash,leverage,status,created_ms,updated_ms,execution_mode)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (key,client_id,sym,direction,qty,entry,stop,fees,account_equity,daily_limit,total_exposure_limit,open_risk_limit,single_notional_limit,per_trade_risk_limit,limits.max_consecutive_losses,exposure,risk,lev,"RESERVED",ts,ts,mode),
                )
            except sqlite3.IntegrityError as exc:
                conn.rollback()
                raise ReservationRejected("CLIENT_ORDER_ID_ALREADY_USED_OR_RESERVATION_CONFLICT") from exc
            conn.commit()
            return {"idempotency_key":key,"client_order_id":client_id,"symbol":sym,"side":direction,"quantity":qty,"entry_price":entry,"stop_loss_price":stop,"fee_rate":fees,"notional":exposure,"risk_cash":risk,"leverage":lev,"status":"RESERVED","created_ms":ts,"updated_ms":ts,"execution_mode":mode}

    def _transition(self, key: str, allowed: tuple[str, ...], target: str, *, order_id: str | None = None, now_ms: int | None = None, quantity: float | None = None, notional: float | None = None, risk_cash: float | None = None) -> dict[str, Any]:
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None or row["status"] not in allowed:
                conn.rollback()
                raise ReservationRejected(f"INVALID_RESERVATION_TRANSITION_TO_{target}")
            safe_quantity = _finite_positive(quantity,"fill quantity") if quantity is not None else None
            safe_notional = _finite_positive(notional,"fill notional") if notional is not None else None
            safe_risk_cash = _finite_positive(risk_cash,"fill risk",allow_zero=True) if risk_cash is not None else None
            try:
                conn.execute(
                    """UPDATE risk_reservations
                    SET status=?,updated_ms=?,exchange_order_id=COALESCE(?,exchange_order_id),
                        quantity=COALESCE(?,quantity),notional=COALESCE(?,notional),
                        risk_cash=COALESCE(?,risk_cash)
                    WHERE idempotency_key=?""",
                    (target,ts,order_id,safe_quantity,safe_notional,safe_risk_cash,key),
                )
                conn.commit()
            except sqlite3.IntegrityError as exc:
                conn.rollback()
                raise ReservationRejected("EXCHANGE_ORDER_ID_ALREADY_USED") from exc
            return dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone())

    def mark_submission_started(self, key: str, now_ms: int | None = None) -> dict[str, Any]:
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if (row is None or row["status"] != "RESERVED" or row["submission_started"]
                    or float(row["filled_quantity"]) != 0 or float(row["filled_notional"]) != 0
                    or row["exchange_order_id"] is not None):
                conn.rollback()
                raise ReservationRejected("INVALID_SUBMISSION_START_TRANSITION")
            conn.execute(
                "UPDATE risk_reservations SET submission_started=1,submission_started_ms=?,updated_ms=? WHERE idempotency_key=? AND status='RESERVED' AND submission_started IS NULL",
                (ts, ts, key),
            )
            if conn.total_changes < 1:
                conn.rollback()
                raise ReservationRejected("SUBMISSION_START_RACE")
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone())

    def release_pre_submission(self, key: str, *, reason: str, preflight_completed: bool,
                               submission_not_started: bool, now_ms: int | None = None) -> dict[str, Any]:
        if preflight_completed is not True or submission_not_started is not True or not str(reason or "").strip():
            raise ReservationRejected("PRE_SUBMISSION_RELEASE_PROOF_REQUIRED")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None:
                conn.rollback()
                raise ReservationRejected("UNKNOWN_RESERVATION_KEY")
            if (row["status"] != "RESERVED" or bool(row["submission_started"])
                    or row["submission_started_ms"] is not None
                    or float(row["filled_quantity"]) != 0 or float(row["filled_notional"]) != 0
                    or float(row["filled_risk_cash"]) != 0 or row["exchange_order_id"] is not None):
                conn.rollback()
                raise ReservationRejected("PRE_SUBMISSION_RELEASE_STATE_NOT_PROVEN")
            conn.execute(
                "UPDATE risk_reservations SET status='RELEASED',updated_ms=? WHERE idempotency_key=? AND status='RESERVED' AND submission_started IS NULL AND exchange_order_id IS NULL AND filled_quantity=0 AND filled_notional=0 AND filled_risk_cash=0",
                (ts, key),
            )
            if conn.total_changes < 1:
                conn.rollback()
                raise ReservationRejected("PRE_SUBMISSION_RELEASE_RACE")
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone())

    def mark_submitted(self, key: str, order_id: str, now_ms: int | None = None) -> dict[str, Any]:
        if not str(order_id or "").strip():
            raise ReservationRejected("Exchange order ID is required.")
        return self._transition(key,("RESERVED",),"SUBMITTED",order_id=str(order_id),now_ms=now_ms)

    def mark_unknown(self, key: str, now_ms: int | None = None) -> dict[str, Any]:
        # Unknown exchange outcome is a global halt until authoritative reconciliation.
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone()
            if row is None or row["status"] not in ("RESERVED","SUBMITTED","PARTIAL"):
                conn.rollback()
                raise ReservationRejected("INVALID_UNKNOWN_ORDER_TRANSITION")
            conn.execute("UPDATE risk_reservations SET status='UNKNOWN',updated_ms=? WHERE idempotency_key=?",(ts,key))
            if row["execution_mode"] != "MANUAL_DEMO":
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"UNKNOWN_EXCHANGE_ORDER:{key}"[:160],ts))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone())

    def confirm_fill(self, key: str, *, quantity: float, notional: float, order_id: str | None = None, now_ms: int | None = None, fill_id: str | None = None) -> dict[str, Any]:
        # Compatibility wrapper for a single complete fill. Multi-fill orders call record_fill.
        return self.record_fill(key, fill_id=fill_id or f"FULL:{key}", quantity=quantity, notional=notional, order_id=order_id, now_ms=now_ms)

    def record_fill(self, key: str, *, fill_id: str, quantity: float, notional: float, order_id: str | None = None, now_ms: int | None = None) -> dict[str, Any]:
        fill_key = str(fill_id or "").strip()
        if not fill_key or len(fill_key) > 128:
            raise ReservationRejected("A 1-128 character fill ID is required.")
        fill_qty = _finite_positive(quantity, "fill quantity")
        fill_notional = _finite_positive(notional, "fill notional")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None:
                conn.rollback()
                raise ReservationRejected("UNKNOWN_RESERVATION_KEY")
            fill_price = fill_notional / fill_qty
            fill_risk = fill_qty * abs(fill_price - float(row["stop_loss_price"])) + fill_qty * (fill_price + float(row["stop_loss_price"])) * float(row["fee_rate"])
            existing = conn.execute("SELECT * FROM risk_fill_events WHERE fill_id=?", (fill_key,)).fetchone()
            if existing is not None:
                same = (existing["idempotency_key"] == key and math.isclose(existing["quantity"],fill_qty) and math.isclose(existing["notional"],fill_notional) and math.isclose(existing["risk_cash"],fill_risk))
                conn.rollback()
                if same:
                    replay = dict(row)
                    replay["risk_breach"] = (row["risk_breach_reason"] or "").split(",") if row["risk_breach_reason"] else []
                    return replay
                raise ReservationRejected("FILL_ID_REUSED_WITH_DIFFERENT_PAYLOAD")
            if row["status"] not in ("RESERVED","SUBMITTED","UNKNOWN","PARTIAL"):
                conn.rollback()
                raise ReservationRejected("INVALID_FILL_STATE")
            total_qty = float(row["filled_quantity"]) + fill_qty
            tolerance = max(1e-12, float(row["quantity"]) * 1e-9)
            overfill = total_qty > float(row["quantity"]) + tolerance
            total_notional = float(row["filled_notional"]) + fill_notional
            total_risk = float(row["filled_risk_cash"]) + fill_risk
            is_complete = total_qty >= float(row["quantity"]) - tolerance
            new_status = "OPEN" if is_complete else "PARTIAL"
            conn.execute("INSERT INTO risk_fill_events(fill_id,idempotency_key,quantity,notional,risk_cash,created_ms) VALUES(?,?,?,?,?,?)",(fill_key,key,fill_qty,fill_notional,fill_risk,ts))
            conn.execute(
                """UPDATE risk_reservations
                SET filled_quantity=?,filled_notional=?,filled_risk_cash=?,status=?,updated_ms=?,
                    quantity=CASE WHEN ? THEN ? ELSE quantity END,
                    entry_price=CASE WHEN ? THEN ? ELSE entry_price END,
                    notional=CASE WHEN ? THEN ? ELSE notional END,
                    risk_cash=CASE WHEN ? THEN ? ELSE risk_cash END,
                    exchange_order_id=COALESCE(?,exchange_order_id)
                WHERE idempotency_key=?""",
                (
                    total_qty,total_notional,total_risk,new_status,ts,
                    is_complete,total_qty,is_complete,total_notional/total_qty,
                    is_complete,total_notional,is_complete,total_risk,
                    order_id,key,
                ),
            )
            updated = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone()
            active_rows = conn.execute("SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')").fetchall()
            active_totals = [self._active_totals(r) for r in active_rows]
            active_exposure = sum(v[0] for v in active_totals)
            active_risk = sum(v[1] for v in active_totals)
            current_totals = self._active_totals(updated)
            other_exposure = active_exposure - current_totals[0]
            other_risk = active_risk - current_totals[1]
            daily_start = self._utc_day_start_ms(ts)
            closed_today = conn.execute("SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=?",(daily_start,ts)).fetchall()
            daily_net = sum(float(r["net_pnl"]) for r in closed_today)
            daily_loss = max(0.0,-daily_net)
            breaches = []
            if overfill:
                breaches.append("OVERFILL_EXCEEDS_RESERVED_QUANTITY")
            if (row["side"]=="BUY" and fill_price <= float(row["stop_loss_price"])) or (row["side"]=="SELL" and fill_price >= float(row["stop_loss_price"])):
                breaches.append("FILL_CROSSED_PROTECTIVE_STOP")
            if total_risk > float(row["max_risk_per_trade_cash"]):
                breaches.append("PER_TRADE_RISK_LIMIT_BREACHED_AFTER_FILL")
            if total_notional > float(row["max_position_notional_cash"]):
                breaches.append("POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_FILL")
            if active_exposure > min(float(r["max_total_exposure_cash"]) for r in active_rows):
                breaches.append("TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL")
            if active_risk > min(float(r["max_total_open_risk_cash"]) for r in active_rows):
                breaches.append("TOTAL_OPEN_RISK_LIMIT_BREACHED_AFTER_FILL")
            if daily_loss + active_risk > min(float(r["max_daily_loss_cash"]) for r in active_rows):
                breaches.append("DAILY_LOSS_RISK_BUDGET_BREACHED_AFTER_FILL")
            if breaches:
                reason = ",".join(breaches)[:150]
                conn.execute("UPDATE risk_reservations SET risk_breach_reason=? WHERE idempotency_key=?",(reason,key))
                if row["execution_mode"] != "MANUAL_DEMO":
                    conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",("POST_FILL_RISK_BREACH:"+reason,ts))
            conn.commit()
            result = dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone())
            result["risk_breach"] = breaches
            return result

    def release_confirmed(
        self,
        key: str,
        *,
        reason: str,
        exchange_status: str,
        client_order_id: str,
        reconciliation_id: str,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Release only after a terminal exchange cancellation/rejection is reconciled.

        Caller-supplied prose is not proof of cancellation. The exchange terminal
        status, persisted client order ID, and reconciliation event are mandatory.
        Partially filled orders retain the filled position as OPEN.
        """
        status = str(exchange_status or "").strip().upper()
        client_id = str(client_order_id or "").strip()
        recon_id = str(reconciliation_id or "").strip()
        if status not in {"CANCELED", "REJECTED", "EXPIRED"}:
            raise ReservationRejected("CONFIRMED_RELEASE_REQUIRES_CANCELED_REJECTED_OR_EXPIRED")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id):
            raise ReservationRejected("A valid client order ID is required for confirmed release.")
        if not recon_id or len(recon_id) > 128:
            raise ReservationRejected("A 1-128 character reconciliation ID is required.")
        if not str(reason or "").strip():
            raise ReservationRejected("A confirmed release reason is required.")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None:
                conn.rollback()
                raise ReservationRejected("UNKNOWN_RESERVATION_KEY")
            if row["client_order_id"] != client_id:
                conn.rollback()
                raise ReservationRejected("CLIENT_ORDER_ID_MISMATCH")
            previous = conn.execute(
                "SELECT * FROM risk_reconciliation_events WHERE reconciliation_id=?", (recon_id,)
            ).fetchone()
            if previous is not None:
                same = (
                    previous["idempotency_key"] == key
                    and previous["client_order_id"] == client_id
                    and previous["exchange_status"] == status
                    and math.isclose(previous["filled_quantity"], float(row["filled_quantity"]))
                    and math.isclose(previous["filled_notional"], float(row["filled_notional"]))
                )
                conn.rollback()
                if same and row["status"] in ("RELEASED", "OPEN"):
                    return dict(row)
                if same:
                    return dict(row)
                raise ReservationRejected("RECONCILIATION_ID_REUSED_WITH_DIFFERENT_PAYLOAD")
            if row["status"] not in ("RESERVED", "SUBMITTED", "PARTIAL"):
                conn.rollback()
                raise ReservationRejected("INVALID_CONFIRMED_RELEASE_STATE")
            if float(row["filled_quantity"]) > 0:
                target = "OPEN"
                quantity = float(row["filled_quantity"])
                notional = float(row["filled_notional"])
                risk_cash = float(row["filled_risk_cash"])
                entry_price = notional / quantity
            else:
                target = "RELEASED"
                quantity = float(row["quantity"])
                notional = float(row["notional"])
                risk_cash = float(row["risk_cash"])
                entry_price = float(row["entry_price"])
            conn.execute(
                """INSERT INTO risk_reconciliation_events
                (reconciliation_id,idempotency_key,client_order_id,exchange_status,order_id,
                 filled_quantity,filled_notional,filled_risk_cash,created_ms)
                VALUES(?,?,?,?,?,?,?,?,?)""",
                (recon_id,key,client_id,status,row["exchange_order_id"],
                 float(row["filled_quantity"]),float(row["filled_notional"]),
                 float(row["filled_risk_cash"]),ts),
            )
            conn.execute(
                """UPDATE risk_reservations SET status=?,quantity=?,entry_price=?,notional=?,
                risk_cash=?,updated_ms=? WHERE idempotency_key=?""",
                (target,quantity,entry_price,notional,risk_cash,ts,key),
            )
            conn.commit()
            return dict(conn.execute(
                "SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)
            ).fetchone())

    def resolve_unknown(self, key: str, *, reconciliation_id: str, exchange_status: str, client_order_id: str, order_id: str | None = None, filled_quantity: float, filled_notional: float, now_ms: int | None = None) -> dict[str, Any]:
        """Resolve an UNKNOWN order by exchange ID or its persisted client ID."""
        recon_key = str(reconciliation_id or "").strip()
        status = str(exchange_status or "").strip().upper()
        client_id = str(client_order_id or "").strip()
        oid = str(order_id or "").strip() or None
        if not recon_key or len(recon_key) > 128:
            raise ReservationRejected("A 1-128 character reconciliation ID is required.")
        if status not in {"CANCELED","REJECTED","EXPIRED","FILLED"}:
            raise ReservationRejected("RECONCILIATION_REQUIRES_TERMINAL_EXCHANGE_STATUS")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id):
            raise ReservationRejected("A valid client order ID is required for reconciliation.")
        qty = _finite_positive(filled_quantity, "cumulative filled quantity", allow_zero=True)
        notional = _finite_positive(filled_notional, "cumulative filled notional", allow_zero=True)
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None:
                conn.rollback()
                raise ReservationRejected("UNKNOWN_RESERVATION_KEY")
            if client_id != row["client_order_id"]:
                conn.rollback()
                raise ReservationRejected("CLIENT_ORDER_ID_MISMATCH")
            resolved_order_id = oid or row["exchange_order_id"]
            previous = conn.execute("SELECT * FROM risk_reconciliation_events WHERE reconciliation_id=?", (recon_key,)).fetchone()
            if previous is not None:
                same = (previous["idempotency_key"] == key and previous["client_order_id"] == client_id and previous["exchange_status"] == status and previous["order_id"] == resolved_order_id and math.isclose(previous["filled_quantity"],qty) and math.isclose(previous["filled_notional"],notional))
                conn.rollback()
                if same:
                    replay = dict(row)
                    replay["risk_breach"] = (row["risk_breach_reason"] or "").split(",") if row["risk_breach_reason"] else []
                    return replay
                raise ReservationRejected("RECONCILIATION_ID_REUSED_WITH_DIFFERENT_PAYLOAD")
            if row["status"] != "UNKNOWN":
                conn.rollback()
                raise ReservationRejected("ONLY_UNKNOWN_RESERVATIONS_CAN_BE_RECONCILED")
            if row["exchange_order_id"] and oid and row["exchange_order_id"] != oid:
                conn.rollback()
                raise ReservationRejected("EXCHANGE_ORDER_ID_MISMATCH")
            tolerance = max(1e-12, float(row["quantity"]) * 1e-9)
            if qty + tolerance < float(row["filled_quantity"]):
                conn.rollback()
                raise ReservationRejected("RECONCILIATION_WOULD_DISCARD_KNOWN_FILLS")
            if notional + 1e-8 < float(row["filled_notional"]):
                conn.rollback()
                raise ReservationRejected("RECONCILIATION_WOULD_REDUCE_KNOWN_FILL_VALUES")
            if qty == 0 and notional != 0:
                conn.rollback()
                raise ReservationRejected("ZERO_FILL_MUST_HAVE_ZERO_NOTIONAL")
            if qty > 0:
                average_price = notional / qty
                stop = float(row["stop_loss_price"])
                crossed_stop = (row["side"]=="BUY" and average_price <= stop) or (row["side"]=="SELL" and average_price >= stop)
                risk = qty * abs(average_price - stop) + qty * (average_price + stop) * float(row["fee_rate"])
            else:
                average_price = float(row["entry_price"])
                risk = 0.0
                crossed_stop = False
            if risk + 1e-8 < float(row["filled_risk_cash"]):
                conn.rollback()
                raise ReservationRejected("RECONCILIATION_WOULD_REDUCE_KNOWN_FILL_RISK")
            if status == "FILLED" and qty + tolerance < float(row["quantity"]):
                conn.rollback()
                raise ReservationRejected("FILLED_STATUS_REQUIRES_FULL_RESERVED_QUANTITY")
            overfill = qty > float(row["quantity"]) + tolerance
            new_state = "OPEN" if qty > 0 else "RELEASED"
            conn.execute("INSERT INTO risk_reconciliation_events(reconciliation_id,idempotency_key,client_order_id,exchange_status,order_id,filled_quantity,filled_notional,filled_risk_cash,created_ms) VALUES(?,?,?,?,?,?,?,?,?)",(recon_key,key,client_id,status,resolved_order_id,qty,notional,risk,ts))
            conn.execute("UPDATE risk_reservations SET quantity=?,entry_price=?,notional=?,risk_cash=?,filled_quantity=?,filled_notional=?,filled_risk_cash=?,status=?,exchange_order_id=?,updated_ms=? WHERE idempotency_key=?",(qty,average_price,notional,risk,qty,notional,risk,new_state,resolved_order_id,ts,key))
            updated = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone()
            active_rows = conn.execute("SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')").fetchall()
            active_totals = [self._active_totals(r) for r in active_rows]
            active_exposure = sum(v[0] for v in active_totals)
            active_risk = sum(v[1] for v in active_totals)
            daily_start = self._utc_day_start_ms(ts)
            closed_today = conn.execute("SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=?",(daily_start,ts)).fetchall()
            daily_loss = max(0.0,-sum(float(r["net_pnl"]) for r in closed_today))
            breaches = []
            if overfill:
                breaches.append("RECONCILED_OVERFILL_EXCEEDS_RESERVED_QUANTITY")
            if crossed_stop:
                breaches.append("RECONCILED_FILL_CROSSED_PROTECTIVE_STOP")
            if qty > 0 and risk > float(row["max_risk_per_trade_cash"]):
                breaches.append("RECONCILED_PER_TRADE_RISK_LIMIT_BREACHED")
            if qty > 0 and notional > float(row["max_position_notional_cash"]):
                breaches.append("RECONCILED_POSITION_NOTIONAL_LIMIT_BREACHED")
            if active_rows:
                if active_exposure > min(float(r["max_total_exposure_cash"]) for r in active_rows):
                    breaches.append("RECONCILED_TOTAL_EXPOSURE_LIMIT_BREACHED")
                if active_risk > min(float(r["max_total_open_risk_cash"]) for r in active_rows):
                    breaches.append("RECONCILED_TOTAL_OPEN_RISK_LIMIT_BREACHED")
                if daily_loss + active_risk > min(float(r["max_daily_loss_cash"]) for r in active_rows):
                    breaches.append("RECONCILED_DAILY_LOSS_LIMIT_BREACHED")
            if breaches:
                reason=",".join(breaches)[:150]
                conn.execute("UPDATE risk_reservations SET risk_breach_reason=? WHERE idempotency_key=?",(reason,key))
                if row["execution_mode"] != "MANUAL_DEMO":
                    conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",("RECONCILIATION_RISK_BREACH:"+reason,ts))
            conn.commit()
            result = dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone())
            result["risk_breach"] = breaches
            return result

    def rebase_filled_position_risk(self, key: str, *, entry_price: float, stop_loss_price: float, now_ms: int | None = None) -> dict[str, Any]:
        """Atomically rebase a confirmed fill to its final fill-based stop and recheck every risk budget."""
        entry = _finite_positive(entry_price, "authoritative fill entry")
        stop = _finite_positive(stop_loss_price, "fill-based stop loss")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None or row["status"] != "OPEN":
                conn.rollback()
                raise ReservationRejected("RISK_REBASE_REQUIRES_CONFIRMED_OPEN_POSITION")
            qty = float(row["filled_quantity"])
            notional = float(row["filled_notional"])
            if qty <= 0 or notional <= 0 or not math.isclose(entry, notional / qty, rel_tol=1e-9, abs_tol=1e-8):
                conn.rollback()
                raise ReservationRejected("RISK_REBASE_ENTRY_MUST_MATCH_AUTHORITATIVE_FILLS")
            if (row["side"] == "BUY" and stop >= entry) or (row["side"] == "SELL" and stop <= entry):
                conn.rollback()
                raise ReservationRejected("RISK_REBASE_STOP_IS_NOT_PROTECTIVE")
            fee = float(row["fee_rate"])
            risk = qty * abs(entry - stop) + qty * (entry + stop) * fee
            exposure = qty * entry
            if not math.isfinite(risk) or risk <= 0 or not math.isfinite(exposure) or exposure <= 0:
                conn.rollback()
                raise ReservationRejected("RISK_REBASE_CALCULATION_INVALID")

            # Reprice each immutable fill event consistently with the final weighted-average entry.
            conn.execute(
                "UPDATE risk_fill_events SET risk_cash=quantity * (? + ?) WHERE idempotency_key=?",
                (abs(entry - stop) + (entry + stop) * fee, 0.0, key),
            )
            conn.execute(
                """UPDATE risk_reservations SET entry_price=?,stop_loss_price=?,notional=?,
                   risk_cash=?,filled_risk_cash=?,updated_ms=? WHERE idempotency_key=?""",
                (entry, stop, exposure, risk, risk, ts, key),
            )
            updated = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            active = conn.execute(
                "SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')"
            ).fetchall()
            totals = [self._active_totals(item) for item in active]
            total_exposure = sum(item[0] for item in totals)
            total_risk = sum(item[1] for item in totals)
            day_start = self._utc_day_start_ms(ts)
            closed = conn.execute(
                "SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=?",
                (day_start, ts),
            ).fetchall()
            daily_loss = max(0.0, -sum(float(item["net_pnl"]) for item in closed))
            breaches = []
            if risk > float(row["max_risk_per_trade_cash"]):
                breaches.append("PER_TRADE_RISK_LIMIT_BREACHED_AFTER_STOP_REBASE")
            if exposure > float(row["max_position_notional_cash"]):
                breaches.append("POSITION_NOTIONAL_LIMIT_BREACHED_AFTER_STOP_REBASE")
            if active and total_exposure > min(float(item["max_total_exposure_cash"]) for item in active):
                breaches.append("TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_STOP_REBASE")
            if active and total_risk > min(float(item["max_total_open_risk_cash"]) for item in active):
                breaches.append("TOTAL_OPEN_RISK_LIMIT_BREACHED_AFTER_STOP_REBASE")
            if active and daily_loss + total_risk > min(float(item["max_daily_loss_cash"]) for item in active):
                breaches.append("DAILY_LOSS_RISK_BUDGET_BREACHED_AFTER_STOP_REBASE")
            if breaches:
                reason = ",".join(breaches)[:150]
                conn.execute("UPDATE risk_reservations SET risk_breach_reason=? WHERE idempotency_key=?", (reason, key))
                if row["execution_mode"] != "MANUAL_DEMO":
                    conn.execute(
                        "UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",
                        ("POST_FILL_STOP_REBASE_RISK_BREACH:" + reason, ts),
                    )
                conn.commit()
                raise ReservationRejected("POST_FILL_STOP_REBASE_RISK_BREACH:" + reason)
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone())

    def register_protection(self, key: str, *, role: str, side: str, trigger_price: float, client_order_id: str, now_ms: int | None = None) -> dict:
        protection_role = str(role or "").strip().upper()
        direction = str(side or "").strip().upper()
        client_id = str(client_order_id or "").strip()
        if protection_role not in {"STOP_LOSS","TAKE_PROFIT"}:
            raise ReservationRejected("Protection role must be STOP_LOSS or TAKE_PROFIT.")
        if direction not in {"BUY","SELL"}:
            raise ReservationRejected("Protection side must be BUY or SELL.")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id):
            raise ReservationRejected("A valid protective client order ID is required.")
        trigger = _finite_positive(trigger_price, "protective trigger price")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        protection_id = f"{key}:{protection_role}"
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone()
            if row is None or (
                row["status"] != "OPEN"
                and not (
                    row["execution_mode"] == "MANUAL_DEMO"
                    and row["status"] in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL"}
                )
            ):
                conn.rollback()
                raise ReservationRejected("PROTECTION_REQUIRES_OPEN_OR_MANUAL_PENDING_POSITION")
            expected_side = "SELL" if row["side"]=="BUY" else "BUY"
            def fail_protection(reason):
                if row["execution_mode"] != "MANUAL_DEMO":
                    conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"INVALID_PROTECTION_PLAN:{key}:{reason}"[:160],ts))
                conn.commit()
                raise ReservationRejected(reason)
            if direction != expected_side:
                fail_protection("PROTECTION_SIDE_MUST_CLOSE_POSITION")
            entry = float(row["entry_price"])
            stop = float(row["stop_loss_price"])
            if protection_role == "STOP_LOSS":
                if not math.isclose(trigger,stop,rel_tol=1e-9,abs_tol=1e-8):
                    fail_protection("STOP_LOSS_TRIGGER_MUST_MATCH_RESERVED_RISK_STOP")
            if row["side"]=="BUY":
                if protection_role=="STOP_LOSS" and trigger>=entry or protection_role=="TAKE_PROFIT" and trigger<=entry:
                    fail_protection("LONG_PROTECTION_TRIGGER_DIRECTION_INVALID")
            else:
                if protection_role=="STOP_LOSS" and trigger<=entry or protection_role=="TAKE_PROFIT" and trigger>=entry:
                    fail_protection("SHORT_PROTECTION_TRIGGER_DIRECTION_INVALID")
            existing=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if existing is not None:
                same=existing["role"]==protection_role and existing["side"]==direction and math.isclose(existing["trigger_price"],trigger) and existing["client_order_id"]==client_id
                conn.rollback()
                if same:
                    return dict(existing)
                raise ReservationRejected("PROTECTION_ID_REUSED_WITH_DIFFERENT_PAYLOAD")
            try:
                conn.execute("INSERT INTO risk_protective_orders(protection_id,idempotency_key,role,side,trigger_price,client_order_id,status,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?,?)",(protection_id,key,protection_role,direction,trigger,client_id,"PLANNED",ts,ts))
            except sqlite3.IntegrityError as exc:
                if row["execution_mode"] != "MANUAL_DEMO":
                    conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"PROTECTION_ID_CONFLICT:{protection_id}"[:160],ts))
                conn.commit()
                raise ReservationRejected("PROTECTIVE_CLIENT_ORDER_ID_ALREADY_USED") from exc
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def mark_protection_submitted(self, protection_id: str, exchange_order_id: str, now_ms: int | None = None) -> dict:
        order_id=str(exchange_order_id or "").strip()
        if not order_id:
            raise ReservationRejected("Exchange protective order ID is required.")
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            reservation=conn.execute("SELECT execution_mode FROM risk_reservations WHERE idempotency_key=?",(row["idempotency_key"],)).fetchone() if row else None
            manual_unknown_recovery = bool(
                row and reservation and reservation["execution_mode"] == "MANUAL_DEMO"
                and row["status"] == "UNKNOWN"
                and (not row["exchange_order_id"] or row["exchange_order_id"] == order_id)
            )
            if row is None or (row["status"] != "PLANNED" and not manual_unknown_recovery):
                conn.rollback()
                raise ReservationRejected("INVALID_PROTECTION_SUBMISSION_TRANSITION")
            try:
                conn.execute("UPDATE risk_protective_orders SET status='SUBMITTED',exchange_order_id=?,updated_ms=? WHERE protection_id=?",(order_id,ts,protection_id))
            except sqlite3.IntegrityError as exc:
                position=conn.execute("SELECT r.execution_mode FROM risk_reservations r JOIN risk_protective_orders p ON p.idempotency_key=r.idempotency_key WHERE p.protection_id=?",(protection_id,)).fetchone()
                if position is None or position["execution_mode"] != "MANUAL_DEMO":
                    conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"PROTECTION_EXCHANGE_ID_CONFLICT:{protection_id}"[:160],ts))
                conn.commit()
                raise ReservationRejected("PROTECTIVE_EXCHANGE_ORDER_ID_ALREADY_USED") from exc
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def confirm_protection(self, protection_id: str, *, exchange_order_id: str, exchange_status: str, verified_values: dict | None = None, position_quantity: float | None = None, now_ms: int | None = None) -> dict:
        order_id=str(exchange_order_id or "").strip()
        status=str(exchange_status or "").strip().upper()
        if status not in {"NEW","ACTIVE","WORKING"}:
            raise ReservationRejected("Protective order confirmation requires an active exchange status.")
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if row is None or row["status"] not in {"SUBMITTED","UNKNOWN"}:
                conn.rollback()
                raise ReservationRejected("INVALID_PROTECTION_CONFIRMATION_TRANSITION")
            if not row["exchange_order_id"] or row["exchange_order_id"]!=order_id:
                conn.rollback()
                raise ReservationRejected("PROTECTIVE_EXCHANGE_ORDER_ID_MISMATCH")
            verified = verified_values or {}
            if not verified.get("symbol") or not verified.get("side") or not verified.get("type") or verified.get("trigger_price") is None:
                conn.rollback()
                raise ReservationRejected("EXCHANGE_PROTECTION_EVIDENCE_REQUIRED")
            conn.execute("UPDATE risk_protective_orders SET status='CONFIRMED',exchange_symbol=?,exchange_side=?,exchange_type=?,exchange_trigger_price=?,exchange_status=?,verified_at_ms=?,verified_position_quantity=?,updated_ms=? WHERE protection_id=?",
                (str(verified["symbol"]).upper(),str(verified["side"]).upper(),str(verified["type"]).upper(),float(verified["trigger_price"]),status,ts,float(position_quantity or 0),ts,protection_id))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def mark_protection_unknown(self, protection_id: str, now_ms: int | None = None) -> dict:
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if row is None or row["status"] not in {"PLANNED","SUBMITTED"}:
                conn.rollback()
                raise ReservationRejected("INVALID_UNKNOWN_PROTECTION_TRANSITION")
            conn.execute("UPDATE risk_protective_orders SET status='UNKNOWN',updated_ms=? WHERE protection_id=?",(ts,protection_id))
            position=conn.execute("SELECT execution_mode FROM risk_reservations WHERE idempotency_key=?",(row["idempotency_key"],)).fetchone()
            if position is None or position["execution_mode"] != "MANUAL_DEMO":
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"UNKNOWN_PROTECTIVE_ORDER:{protection_id}"[:160],ts))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def mark_protection_failed(self, protection_id: str, *, reason: str, now_ms: int | None = None) -> dict:
        failure=str(reason or "").strip()[:200]
        if not failure:
            raise ReservationRejected("Protective failure reason is required.")
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if row is None or row["status"] not in {"PLANNED","SUBMITTED","UNKNOWN"}:
                conn.rollback()
                raise ReservationRejected("INVALID_PROTECTION_FAILURE_TRANSITION")
            conn.execute("UPDATE risk_protective_orders SET status='FAILED',failure_reason=?,updated_ms=? WHERE protection_id=?",(failure,ts,protection_id))
            position=conn.execute("SELECT execution_mode FROM risk_reservations WHERE idempotency_key=?",(row["idempotency_key"],)).fetchone()
            if position is None or position["execution_mode"] != "MANUAL_DEMO":
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"PROTECTIVE_ORDER_FAILED:{protection_id}:{failure}"[:160],ts))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def cancel_protection_confirmed(self, protection_id: str, *, exchange_status: str, now_ms: int | None = None) -> dict:
        status=str(exchange_status or "").strip().upper()
        if status not in {"CANCELED","EXPIRED"}:
            raise ReservationRejected("Protection cancellation requires CANCELED or EXPIRED status; REJECTED must be reconciled as a failure.")
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if row is None or row["status"] not in {"CONFIRMED","UNKNOWN","SUBMITTED"}:
                conn.rollback()
                raise ReservationRejected("INVALID_PROTECTION_CANCELLATION_TRANSITION")
            conn.execute("UPDATE risk_protective_orders SET status='CANCELED',updated_ms=? WHERE protection_id=?",(ts,protection_id))
            position=conn.execute("SELECT status,execution_mode FROM risk_reservations WHERE idempotency_key=?",(row["idempotency_key"],)).fetchone()
            if position and position["status"]=="OPEN" and position["execution_mode"] != "MANUAL_DEMO":
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"PROTECTION_REMOVED_FROM_OPEN_POSITION:{protection_id}"[:160],ts))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def reconcile_protection(self, protection_id: str, *, reconciliation_id: str, client_order_id: str, exchange_status: str, exchange_order_id: str | None = None, now_ms: int | None = None) -> dict:
        recon_id=str(reconciliation_id or "").strip()
        client_id=str(client_order_id or "").strip()
        status=str(exchange_status or "").strip().upper()
        order_id=str(exchange_order_id or "").strip() or None
        if not recon_id or len(recon_id)>128:
            raise ReservationRejected("A 1-128 character protection reconciliation ID is required.")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}",client_id):
            raise ReservationRejected("A valid protective client order ID is required for reconciliation.")
        if status not in {"NEW","ACTIVE","WORKING","CANCELED","EXPIRED","REJECTED","FILLED"}:
            raise ReservationRejected("PROTECTIVE_RECONCILIATION_REQUIRES_KNOWN_EXCHANGE_STATUS")
        ts=int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row=conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone()
            if row is None:
                conn.rollback()
                raise ReservationRejected("UNKNOWN_PROTECTION_ID")
            if row["client_order_id"]!=client_id:
                conn.rollback()
                raise ReservationRejected("PROTECTIVE_CLIENT_ORDER_ID_MISMATCH")
            resolved_order_id=order_id or row["exchange_order_id"]
            if row["exchange_order_id"] and order_id and row["exchange_order_id"]!=order_id:
                conn.rollback()
                raise ReservationRejected("PROTECTIVE_EXCHANGE_ORDER_ID_MISMATCH")
            previous=conn.execute("SELECT * FROM risk_protection_reconciliation_events WHERE reconciliation_id=?",(recon_id,)).fetchone()
            if previous is not None:
                same=(previous["protection_id"]==protection_id and previous["client_order_id"]==client_id and previous["exchange_status"]==status and previous["exchange_order_id"]==resolved_order_id)
                conn.rollback()
                if same:
                    return dict(row)
                raise ReservationRejected("PROTECTION_RECONCILIATION_ID_REUSED_WITH_DIFFERENT_PAYLOAD")
            new_state={"NEW":"CONFIRMED","ACTIVE":"CONFIRMED","WORKING":"CONFIRMED","CANCELED":"CANCELED","EXPIRED":"CANCELED","REJECTED":"FAILED","FILLED":"TRIGGERED"}[status]
            if row["status"] not in {"PLANNED","SUBMITTED","UNKNOWN","CONFIRMED"}:
                conn.rollback()
                raise ReservationRejected("INVALID_PROTECTION_RECONCILIATION_TRANSITION")
            conn.execute("INSERT INTO risk_protection_reconciliation_events(reconciliation_id,protection_id,client_order_id,exchange_status,exchange_order_id,created_ms) VALUES(?,?,?,?,?,?)",(recon_id,protection_id,client_id,status,resolved_order_id,ts))
            conn.execute("UPDATE risk_protective_orders SET status=?,exchange_order_id=?,updated_ms=?,failure_reason=? WHERE protection_id=?",(new_state,resolved_order_id,ts,("EXCHANGE_REJECTED" if new_state=="FAILED" else row["failure_reason"]),protection_id))
            position=conn.execute("SELECT status,execution_mode FROM risk_reservations WHERE idempotency_key=?",(row["idempotency_key"],)).fetchone()
            if position and position["status"]=="OPEN" and position["execution_mode"] != "MANUAL_DEMO" and new_state in {"CANCELED","FAILED","TRIGGERED"}:
                reason={"CANCELED":"PROTECTIVE_ORDER_CANCELED_ON_OPEN_POSITION","FAILED":"PROTECTIVE_ORDER_REJECTED_ON_OPEN_POSITION","TRIGGERED":"PROTECTIVE_ORDER_TRIGGERED_REQUIRES_POSITION_RECONCILIATION"}[new_state]
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",(f"{reason}:{protection_id}"[:160],ts))
            conn.commit()
            return dict(conn.execute("SELECT * FROM risk_protective_orders WHERE protection_id=?",(protection_id,)).fetchone())

    def protection_status(self, key: str) -> dict[str, Any]:
        with self._connection() as conn:
            row=conn.execute("SELECT status FROM risk_reservations WHERE idempotency_key=?",(key,)).fetchone()
            if row is None:
                raise ReservationRejected("UNKNOWN_RESERVATION_KEY")
            protections=conn.execute("SELECT * FROM risk_protective_orders WHERE idempotency_key=? ORDER BY role",(key,)).fetchall()
        items=[dict(item) for item in protections]
        by_role={item["role"]:item["status"] for item in items}
        protected=by_role.get("STOP_LOSS")=="CONFIRMED" and by_role.get("TAKE_PROFIT")=="CONFIRMED"
        return {"idempotency_key":key,"position_status":row["status"],"protected":protected,"orders":items,"missing_roles":[role for role in ("STOP_LOSS","TAKE_PROFIT") if role not in by_role]}

    def record_close_manual_group(
        self, symbol: str, side: str, *, close_client_order_id: str,
        close_order_id: str, net_pnl: float, now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Atomically close every OPEN Manual Demo reservation for one net position."""
        sym = str(symbol or "").strip().upper()
        direction = str(side or "").strip().upper()
        client_id = str(close_client_order_id or "").strip()
        exchange_id = str(close_order_id or "").strip()
        try:
            pnl = float(net_pnl)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ReservationRejected("net_pnl must be numeric and finite.") from exc
        if not sym or direction not in {"BUY", "SELL"} or not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id) or not exchange_id or not math.isfinite(pnl):
            raise ReservationRejected("INVALID_MANUAL_GROUP_CLOSE_INPUT")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            prior = conn.execute(
                "SELECT * FROM risk_manual_close_events WHERE close_client_order_id=?",
                (client_id,),
            ).fetchone()
            if prior:
                if prior["symbol"] != sym or prior["side"] != direction or prior["close_order_id"] != exchange_id:
                    conn.rollback()
                    raise ReservationRejected("MANUAL_GROUP_CLOSE_IDEMPOTENCY_CONFLICT")
                prior_keys = json.loads(prior["reservation_keys"])
                closed = conn.execute(
                    "SELECT * FROM risk_reservations WHERE idempotency_key IN (SELECT value FROM json_each(?)) ORDER BY created_ms,idempotency_key",
                    (json.dumps(prior_keys),),
                ).fetchall()
                conn.commit()
                return {"status": "CLOSED", "idempotent_replay": True, "net_pnl": float(prior["net_pnl"]), "closed_reservations": [dict(item) for item in closed]}
            unresolved = conn.execute(
                "SELECT idempotency_key FROM risk_reservations WHERE symbol=? AND execution_mode='MANUAL_DEMO' AND status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL')",
                (sym,),
            ).fetchall()
            opposite = conn.execute(
                "SELECT idempotency_key FROM risk_reservations WHERE symbol=? AND execution_mode='MANUAL_DEMO' AND side<>? AND status='OPEN'",
                (sym, direction),
            ).fetchall()
            if unresolved or opposite:
                conn.rollback()
                raise ReservationRejected("MANUAL_GROUP_CLOSE_HAS_UNRESOLVED_OR_OPPOSITE_RESERVATION")
            rows = conn.execute(
                "SELECT * FROM risk_reservations WHERE symbol=? AND side=? AND execution_mode='MANUAL_DEMO' AND status='OPEN' ORDER BY created_ms,idempotency_key",
                (sym, direction),
            ).fetchall()
            if not rows:
                conn.rollback()
                raise ReservationRejected("NO_OPEN_MANUAL_POSITION_TO_CLOSE")
            keys = [str(item["idempotency_key"]) for item in rows]
            active = conn.execute(
                "SELECT protection_id FROM risk_protective_orders WHERE idempotency_key IN (SELECT value FROM json_each(?)) AND status IN ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN')",
                (json.dumps(keys),),
            ).fetchall()
            if active:
                conn.rollback()
                raise ReservationRejected("MANUAL_GROUP_PROTECTION_NOT_TERMINAL")
            weights = [
                float(item["filled_notional"] or (float(item["filled_quantity"]) * float(item["entry_price"])))
                for item in rows
            ]
            total_weight = sum(weights)
            if not math.isfinite(total_weight) or total_weight <= 0:
                conn.rollback()
                raise ReservationRejected("MANUAL_GROUP_CLOSE_HAS_NO_VERIFIED_NOTIONAL")
            allocated = []
            remaining = pnl
            for index, (item, weight) in enumerate(zip(rows, weights)):
                share = remaining if index == len(rows) - 1 else pnl * weight / total_weight
                remaining -= share
                conn.execute(
                    "INSERT INTO risk_closed_trades(idempotency_key,symbol,net_pnl,closed_ms) VALUES(?,?,?,?)",
                    (item["idempotency_key"], sym, share, ts),
                )
                conn.execute(
                    "UPDATE risk_reservations SET status='CLOSED',updated_ms=? WHERE idempotency_key=? AND status='OPEN'",
                    (ts, item["idempotency_key"]),
                )
                allocated.append({"idempotency_key": item["idempotency_key"], "net_pnl": share})
            conn.execute(
                "INSERT INTO risk_manual_close_events(close_client_order_id,symbol,side,close_order_id,reservation_keys,net_pnl,closed_ms) VALUES(?,?,?,?,?,?,?)",
                (client_id, sym, direction, exchange_id, json.dumps(keys), pnl, ts),
            )
            closed_rows = conn.execute(
                "SELECT * FROM risk_reservations WHERE idempotency_key IN (SELECT value FROM json_each(?)) ORDER BY created_ms,idempotency_key",
                (json.dumps(keys),),
            ).fetchall()
            conn.commit()
            return {
                "status": "CLOSED",
                "idempotent_replay": False,
                "symbol": sym,
                "side": direction,
                "close_order_id": exchange_id,
                "net_pnl": pnl,
                "allocations": allocated,
                "closed_reservations": [dict(item) for item in closed_rows],
            }

    def record_close(self, key: str, *, net_pnl: float, now_ms: int | None = None) -> dict[str, Any]:
        try:
            pnl = float(net_pnl)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ReservationRejected("net_pnl must be numeric and finite.") from exc
        if isinstance(net_pnl, bool) or not math.isfinite(pnl):
            raise ReservationRejected("net_pnl must be finite.")
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
            if row is None or row["status"] != "OPEN":
                conn.rollback()
                raise ReservationRejected("ONLY_CONFIRMED_OPEN_RESERVATIONS_CAN_CLOSE")
            active_protection=conn.execute("SELECT role,status FROM risk_protective_orders WHERE idempotency_key=? AND status IN ('PLANNED','SUBMITTED','CONFIRMED','UNKNOWN')",(key,)).fetchall()
            if active_protection:
                conn.rollback()
                raise ReservationRejected("PROTECTIVE_ORDERS_NOT_CANCELED_OR_RECONCILED")
            conn.execute("INSERT INTO risk_closed_trades(idempotency_key,symbol,net_pnl,closed_ms) VALUES(?,?,?,?)",(key,row["symbol"],pnl,ts))
            conn.execute("UPDATE risk_reservations SET status='CLOSED',updated_ms=? WHERE idempotency_key=?",(ts,key))
            day_start=self._utc_day_start_ms(ts)
            closed=conn.execute("SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=? ORDER BY closed_ms DESC,idempotency_key DESC",(day_start,ts)).fetchall()
            daily_net=sum(float(item["net_pnl"]) for item in closed)
            daily_loss=max(0.0,-daily_net)
            active=conn.execute("SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')").fetchall()
            active_risk=sum(self._active_totals(item)[1] for item in active)
            consecutive=0
            for item in closed:
                if float(item["net_pnl"]) < 0:
                    consecutive += 1
                else:
                    break
            halt_reasons=[]
            if daily_loss >= float(row["max_daily_loss_cash"]):
                halt_reasons.append("DAILY_REALIZED_LOSS_LIMIT_REACHED")
            if daily_loss + active_risk > float(row["max_daily_loss_cash"]):
                halt_reasons.append("DAILY_LOSS_PLUS_OPEN_RISK_LIMIT_REACHED")
            if consecutive >= int(row["max_consecutive_losses"]):
                halt_reasons.append("MAX_CONSECUTIVE_LOSSES_REACHED")
            if halt_reasons and row["execution_mode"] != "MANUAL_DEMO":
                conn.execute("UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",("CLOSED_TRADE_RISK_HALT:"+",".join(halt_reasons)[:150],ts))
            conn.commit()
        return {"idempotency_key":key,"symbol":row["symbol"],"net_pnl":pnl,"closed_ms":ts,"status":"CLOSED","risk_halt":bool(halt_reasons),"risk_halt_reasons":halt_reasons}

    def recover_after_restart(self, now_ms: int | None = None) -> dict[str, Any]:
        """Fail closed on process restart until every persisted exposure is reconciled.

        A process can stop between reservation, exchange submission, fill recording,
        or protection confirmation. Even a previously protected OPEN position must
        be checked against the exchange after restart before entries are re-enabled.
        This method never releases reservations or clears a persisted kill switch.
        """
        ts = int(now_ms if now_ms is not None else self._now_ms())
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            active = conn.execute(
                "SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN') ORDER BY created_ms,idempotency_key"
            ).fetchall()
            protection_rows = conn.execute(
                """SELECT p.* FROM risk_protective_orders p
                JOIN risk_reservations r ON r.idempotency_key=p.idempotency_key
                WHERE r.status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')
                ORDER BY p.idempotency_key,p.role"""
            ).fetchall()
            control = conn.execute(
                "SELECT kill_switch_active,kill_switch_reason FROM risk_control_state WHERE singleton_id=1"
            ).fetchone()
            if control is None:
                conn.rollback()
                raise RiskLedgerError("Risk control state missing during restart recovery; fail closed.")
            autonomous_active = [row for row in active if row["execution_mode"] != "MANUAL_DEMO"]
            if autonomous_active:
                conn.execute(
                    "UPDATE risk_control_state SET kill_switch_active=1,kill_switch_reason=?,updated_ms=? WHERE singleton_id=1",
                    ("STARTUP_RECONCILIATION_REQUIRED", ts),
                )
            conn.commit()
        reservations = [dict(row) for row in active]
        protections = [dict(row) for row in protection_rows]
        return {
            "recovered": True,
            "requires_reconciliation": bool(reservations),
            "kill_switch_active": bool(autonomous_active) or bool(control["kill_switch_active"]),
            "kill_switch_reason": "STARTUP_RECONCILIATION_REQUIRED" if autonomous_active else control["kill_switch_reason"],
            "active_reservations": reservations,
            "protective_orders": protections,
            "automatic_release_performed": False,
            "automatic_kill_switch_reset": False,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }

    def get_open_positions(self) -> list[dict[str, Any]]:
        with self._connection() as conn:
            rows=conn.execute("SELECT * FROM risk_reservations WHERE status='OPEN' ORDER BY created_ms,idempotency_key").fetchall()
        return [dict(row) for row in rows]

    def list_historical_risk_breaches(self) -> list[dict[str, Any]]:
        with self._connection() as conn:
            rows = conn.execute(
                "SELECT * FROM risk_reservations WHERE risk_breach_reason IS NOT NULL AND risk_breach_reason<>'' ORDER BY updated_ms"
            ).fetchall()
        return [dict(row) for row in rows]

    def list_historical_breach_resolutions(self) -> list[dict[str, Any]]:
        import json
        with self._connection() as conn:
            rows = conn.execute("SELECT * FROM risk_breach_resolutions ORDER BY resolved_at_ms").fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item["exchange_snapshot"] = json.loads(item["exchange_snapshot"])
            result.append(item)
        return result

    def record_historical_breach_resolution(self, *, idempotency_key, symbol, breach_reason,
                                            resolution_notes, exchange_snapshot,
                                            resolved_by="authenticated_control_operator"):
        import json
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            reservation = conn.execute(
                "SELECT status,symbol,risk_breach_reason FROM risk_reservations WHERE idempotency_key=?",
                (idempotency_key,),
            ).fetchone()
            if not reservation or reservation["status"] != "CLOSED" or not reservation["risk_breach_reason"]:
                raise ReservationRejected("Only a closed reservation with a recorded breach can be resolved.")
            if reservation["symbol"].upper() != str(symbol).upper() or reservation["risk_breach_reason"] != breach_reason:
                raise ReservationRejected("Historical breach identity does not match the durable ledger.")
            existing = conn.execute("SELECT * FROM risk_breach_resolutions WHERE idempotency_key=?", (idempotency_key,)).fetchone()
            snapshot = json.dumps(exchange_snapshot, sort_keys=True)
            if existing:
                if existing["exchange_snapshot"] == snapshot and existing["resolution_notes"] == resolution_notes:
                    conn.commit()
                    return dict(existing)
                raise ReservationRejected("Historical breach resolution already exists with different evidence.")
            now = self._now_ms()
            conn.execute(
                "INSERT INTO risk_breach_resolutions VALUES(?,?,?,?,?,?,?,?)",
                (idempotency_key, str(symbol).upper(), breach_reason, "RESOLVED",
                 resolution_notes, snapshot, resolved_by, now),
            )
            conn.commit()
        return {"idempotency_key": idempotency_key, "symbol": str(symbol).upper(),
                "breach_reason": breach_reason, "resolution_status": "RESOLVED",
                "resolution_notes": resolution_notes, "exchange_snapshot": exchange_snapshot,
                "resolved_by": resolved_by, "resolved_at_ms": now}

    def get_reservation(self, key: str) -> dict[str, Any] | None:
        with self._connection() as conn:
            row = conn.execute("SELECT * FROM risk_reservations WHERE idempotency_key=?", (key,)).fetchone()
        return dict(row) if row else None

    def status(self, now_ms: int | None = None) -> dict[str, Any]:
        ts = int(now_ms if now_ms is not None else self._now_ms())
        day_start = self._utc_day_start_ms(ts)
        with self._connection() as conn:
            active = conn.execute("SELECT * FROM risk_reservations WHERE status IN ('RESERVED','SUBMITTED','UNKNOWN','PARTIAL','OPEN')").fetchall()
            closed = conn.execute("SELECT net_pnl FROM risk_closed_trades WHERE closed_ms>=? AND closed_ms<=?",(day_start,ts)).fetchall()
            open_positions = conn.execute("SELECT idempotency_key,symbol FROM risk_reservations WHERE status='OPEN'").fetchall()
            protections = conn.execute("SELECT idempotency_key,role,status FROM risk_protective_orders WHERE idempotency_key IN (SELECT idempotency_key FROM risk_reservations WHERE status='OPEN')").fetchall()
            controls = conn.execute("SELECT * FROM risk_control_state WHERE singleton_id=1").fetchone()
        if controls is None:
            raise RiskLedgerError("Risk control state missing; fail closed.")
        daily_net=sum(float(r["net_pnl"]) for r in closed)
        active_notional=sum(self._active_totals(r)[0] for r in active)
        active_risk=sum(self._active_totals(r)[1] for r in active)
        risk_breaches=[{"idempotency_key":r["idempotency_key"],"symbol":r["symbol"],"reason":r["risk_breach_reason"]} for r in active if r["risk_breach_reason"]]
        protection_map={}
        for p in protections:
            protection_map.setdefault(p["idempotency_key"],{})[p["role"]]=p["status"]
        unprotected=[]
        coverage=[]
        for position in open_positions:
            by_role=protection_map.get(position["idempotency_key"],{})
            covered=by_role.get("STOP_LOSS")=="CONFIRMED" and by_role.get("TAKE_PROFIT")=="CONFIRMED"
            coverage.append({"idempotency_key":position["idempotency_key"],"symbol":position["symbol"],"protected":covered,"roles":by_role})
            if not covered:
                unprotected.append({"idempotency_key":position["idempotency_key"],"symbol":position["symbol"],"missing_or_unconfirmed_roles":[role for role in ("STOP_LOSS","TAKE_PROFIT") if by_role.get(role)!="CONFIRMED"]})
        return {"active_reservations":len(active),"active_symbols":sorted({r["symbol"] for r in active}),"reserved_notional":round(active_notional,8),"reserved_stop_risk":round(active_risk,8),"daily_net_pnl":round(daily_net,8),"daily_realized_loss":round(max(0.0,-daily_net),8),"daily_closed_trades":len(closed),"risk_breaches":risk_breaches,"protection_coverage":coverage,"unprotected_open_positions":unprotected,"kill_switch":{"active":bool(controls["kill_switch_active"]),"reason":controls["kill_switch_reason"]},"database_path":self.db_path,"storage_warning":"A persistent host-mounted volume must be configured and verified for this path; runtime storage persistence is not automatically guaranteed.","mode":"BINANCE_FUTURES_DEMO_ONLY"}
