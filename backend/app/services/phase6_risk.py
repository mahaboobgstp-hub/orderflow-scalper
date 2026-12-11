"""Phase 6.6 risk sizing and persistent reservation gate; never submits orders."""
from __future__ import annotations

import hashlib
import math
import re
import time
from typing import Any

from app.execution.risk_ledger import ReservationRejected, RiskLimits


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _floor_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    # Use decimal string conversion to avoid binary rounding above the step.
    from decimal import Decimal, ROUND_DOWN
    return float((Decimal(str(value)) / Decimal(str(step))).to_integral_value(rounding=ROUND_DOWN) * Decimal(str(step)))


class Phase6RiskEngine:
    """Risk sizing + fail-closed durable reservation wrapper for Binance Demo."""

    def __init__(self, ledger=None, limits: RiskLimits | None = None, fee_rate: float = 0.0004):
        self.ledger = ledger
        self.limits = limits or RiskLimits()
        self.fee_rate = _finite(fee_rate)
        if self.fee_rate is None or not 0 <= self.fee_rate <= 0.05:
            raise ValueError("fee_rate must be between 0 and 0.05.")

    def status(self) -> dict[str, Any]:
        ledger_state = {"status": "UNAVAILABLE", "kill_switch_active": True}
        if self.ledger is not None:
            try:
                kill = self.ledger.kill_switch_status()
                ledger_state = {
                    "status": "VERIFIED",
                    "kill_switch_active": bool(kill.get("active", True)),
                    "kill_switch_reason": kill.get("reason"),
                }
            except Exception:
                ledger_state = {"status": "UNAVAILABLE", "kill_switch_active": True}
        return {
            "stage": "6.6",
            "engine": "phase6_risk_sizing_and_reservation",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "persistent_ledger_configured": self.ledger is not None,
            "persistent_ledger": ledger_state,
            "limits": self.limits.__dict__.copy(),
            "fee_rate": self.fee_rate,
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def calculate(
        self,
        candidate: dict[str, Any],
        *,
        account_equity: Any,
        stop_loss_pct: Any = 1.0,
        stop_loss_price: Any = None,
        leverage: Any = 1.0,
        requested_quantity: Any = None,
        filters: dict[str, Any] | None = None,
        now_ms: int | None = None,
        max_adverse_slippage_pct: Any = 0.25,
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        filters = filters if isinstance(filters, dict) else {}
        blockers: list[str] = []
        if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE":
            blockers.append("CANDIDATE_NOT_ELIGIBLE")
        if not isinstance(candidate, dict) or candidate.get("mode") != "BINANCE_FUTURES_DEMO_CANDIDATE" or candidate.get("execution_authorized") is not False:
            blockers.append("CANDIDATE_EXECUTION_BOUNDARY_INVALID")
        if not isinstance(candidate, dict) or str(candidate.get("exchange", "binance")).lower() != "binance":
            blockers.append("BINANCE_FUTURES_DEMO_ONLY")
        if not isinstance(candidate, dict) or _finite(candidate.get("expires_at_ms")) is None or _finite(candidate.get("expires_at_ms")) <= now:
            blockers.append("CANDIDATE_EXPIRED_OR_INVALID")

        side = str(candidate.get("side", "")).upper() if isinstance(candidate, dict) else ""
        entry = _finite(candidate.get("reference_price")) if isinstance(candidate, dict) else None
        equity = _finite(account_equity)
        stop_pct = _finite(stop_loss_pct)
        lev = _finite(leverage)
        if side not in ("BUY", "SELL"):
            blockers.append("INVALID_SIDE")
        if entry is None or entry <= 0:
            blockers.append("INVALID_REFERENCE_PRICE")
        if equity is None or equity <= 0:
            blockers.append("INVALID_ACCOUNT_EQUITY")
        if stop_pct is None or not 0 < stop_pct < 50:
            blockers.append("INVALID_STOP_LOSS_PERCENT")
        if lev is None or lev < 1 or lev > self.limits.max_leverage:
            blockers.append("LEVERAGE_LIMIT_EXCEEDED")
        if blockers:
            return self._rejected(blockers)

        slippage_pct = _finite(max_adverse_slippage_pct)
        if slippage_pct is None or not 0 <= slippage_pct <= 2:
            return self._rejected(["INVALID_MAX_ADVERSE_SLIPPAGE_PERCENT"])
        tick = _finite(filters.get("price_tick", 0.0))
        if tick is None or tick < 0:
            return self._rejected(["INVALID_EXCHANGE_FILTERS"])
        if stop_loss_price is None:
            stop = entry * (1 - stop_pct / 100) if side == "BUY" else entry * (1 + stop_pct / 100)
            if tick > 0:
                from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
                stop_dec = Decimal(str(stop))
                tick_dec = Decimal(str(tick))
                rounding = ROUND_FLOOR if side == "BUY" else ROUND_CEILING
                stop = float((stop_dec / tick_dec).to_integral_value(rounding=rounding) * tick_dec)
        else:
            # Use the exact exchange-rounded manual trigger; do not rebuild it
            # from a percentage and apply a second, potentially divergent round.
            from decimal import Decimal
            stop_dec = Decimal(str(stop_loss_price))
            tick_dec = Decimal(str(tick))
            if not stop_dec.is_finite() or stop_dec <= 0 or tick_dec <= 0:
                return self._rejected(["INVALID_EXCHANGE_STOP_LOSS_PRICE"])
            if stop_dec / tick_dec != (stop_dec / tick_dec).to_integral_value():
                return self._rejected(["STOP_LOSS_PRICE_NOT_ALIGNED_TO_TICK"])
            stop = float(stop_dec)
        worst_entry = entry * (1 + slippage_pct / 100) if side == "BUY" else entry * (1 - slippage_pct / 100)
        if (side == "BUY" and not 0 < stop < entry) or (side == "SELL" and not 0 < entry < stop):
            return self._rejected(["STOP_NOT_PROTECTIVE_AFTER_TICK_ROUNDING"])
        # Size against an adverse executable fill, not the optimistic reference.
        # This leaves headroom so a modest market-order slip cannot breach the
        # durable exposure or per-trade risk ceilings after the fill.
        unit_risk = abs(worst_entry - stop) + (worst_entry + stop) * self.fee_rate
        risk_budget = equity * self.limits.max_risk_per_trade_pct / 100
        # A single position must fit both its own notional ceiling and the
        # account-wide exposure ceiling; the durable reservation remains the
        # atomic arbiter when other positions consume part of that budget.
        enabled_notional_caps = []
        if self.limits.enforce_single_position_notional:
            enabled_notional_caps.append(equity * self.limits.max_position_notional_pct / 100)
        if self.limits.enforce_total_exposure:
            # The serialized Postgres reservation also checks aggregate exposure.
            enabled_notional_caps.append(equity * self.limits.max_total_exposure_pct / 100)
        notional_cap = min(enabled_notional_caps) if enabled_notional_caps else None
        qty_by_risk = risk_budget / unit_risk
        qty_by_notional = notional_cap / worst_entry if notional_cap is not None else math.inf
        quantity = min(qty_by_risk, qty_by_notional)
        requested = _finite(requested_quantity) if requested_quantity is not None else None
        if requested_quantity is not None and (requested is None or requested <= 0):
            return self._rejected(["INVALID_REQUESTED_QUANTITY"])
        if requested is not None:
            quantity = min(quantity, requested)
        step = _finite(filters.get("quantity_step", 0.000001))
        min_qty = _finite(filters.get("min_quantity", 0.0))
        min_notional = _finite(filters.get("min_notional", 0.0))
        max_qty = _finite(filters.get("max_quantity")) if filters.get("max_quantity") is not None else None
        if step is None or step <= 0 or min_qty is None or min_qty < 0 or min_notional is None or min_notional < 0 or (filters.get("max_quantity") is not None and (max_qty is None or max_qty <= 0)):
            return self._rejected(["INVALID_EXCHANGE_FILTERS"])
        if max_qty is not None:
            quantity = min(quantity, max_qty)
        quantity = _floor_step(quantity, step)
        notional = quantity * worst_entry
        risk_cash = quantity * unit_risk
        if quantity <= 0 or quantity < min_qty:
            return self._rejected(["RISK_SIZED_QUANTITY_BELOW_EXCHANGE_MINIMUM"])
        if notional < min_notional:
            return self._rejected(["RISK_SIZED_NOTIONAL_BELOW_EXCHANGE_MINIMUM"])
        if notional_cap is not None and notional > notional_cap + 1e-8:
            return self._rejected(["SINGLE_POSITION_NOTIONAL_LIMIT_EXCEEDED"])
        if risk_cash > risk_budget + 1e-8:
            return self._rejected(["PER_TRADE_RISK_LIMIT_EXCEEDED"])
        return {
            "stage": "6.6",
            "status": "SIZED",
            "eligible": True,
            "sizing": {
                "symbol": str(candidate.get("symbol", "")).upper(),
                "side": side,
                "entry_price": entry,
                "worst_case_entry_price": worst_entry,
                "max_adverse_slippage_pct": slippage_pct,
                "stop_loss_price": stop,
                "quantity": quantity,
                "leverage": lev,
                "notional": notional,
                "risk_cash": risk_cash,
                "risk_budget_cash": risk_budget,
                "risk_per_trade_pct": self.limits.max_risk_per_trade_pct,
                "max_position_notional_cash": notional_cap,
                "enforce_single_position_notional": self.limits.enforce_single_position_notional,
                "enforce_total_exposure": self.limits.enforce_total_exposure,
                "fee_rate": self.fee_rate,
                "account_equity": equity,
                "mode": "BINANCE_FUTURES_DEMO_ONLY",
            },
            "blockers": [],
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def reserve(self, candidate: dict[str, Any], sizing: dict[str, Any], *, now_ms: int | None = None) -> dict[str, Any]:
        if self.ledger is None:
            return self._rejected(["DURABLE_RISK_LEDGER_UNAVAILABLE"])
        if not isinstance(sizing, dict) or sizing.get("status") != "SIZED" or not isinstance(sizing.get("sizing"), dict):
            return self._rejected(["RISK_SIZING_NOT_PASSED"])
        data = sizing["sizing"]
        if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE" or candidate.get("execution_authorized") is not False:
            return self._rejected(["CANDIDATE_NOT_ELIGIBLE"])
        try:
            kill = self.ledger.kill_switch_status()
            if kill.get("active") is not False:
                return self._rejected(["PERSISTENT_RISK_KILL_SWITCH_ACTIVE"])
            digest = hashlib.sha256(f"{candidate.get('candidate_id')}:{data['symbol']}:{data['quantity']}:{data['entry_price']}".encode()).hexdigest()
            key = "phase6_" + digest[:48]
            client_order_id = "p6_" + digest[:24]
            reservation = self.ledger.reserve_entry(
                idempotency_key=key,
                client_order_id=client_order_id,
                symbol=data["symbol"],
                side=data["side"],
                quantity=data["quantity"],
                entry_price=data["entry_price"],
                stop_loss_price=data["stop_loss_price"],
                leverage=data["leverage"],
                equity=data["account_equity"],
                fee_rate=data["fee_rate"],
                limits=self.limits,
                now_ms=now_ms,
            )
            return {
                "stage": "6.6",
                "status": "RESERVED",
                "eligible": True,
                "reservation": reservation,
                "idempotency_key": key,
                "client_order_id": client_order_id,
                "mode": "BINANCE_FUTURES_DEMO_ONLY",
                "exchange_order_submission": False,
                "paper_order_submission": False,
                "live_execution_enabled": False,
            }
        except ReservationRejected as exc:
            return self._rejected(["PERSISTENT_RISK_RESERVATION_REJECTED", str(exc)[:200]])
        except Exception as exc:
            return self._rejected(["PERSISTENT_RISK_LEDGER_UNAVAILABLE", type(exc).__name__])

    @staticmethod
    def _rejected(blockers: list[str]) -> dict[str, Any]:
        return {
            "stage": "6.6",
            "status": "BLOCKED",
            "eligible": False,
            "sizing": None,
            "reservation": None,
            "blockers": list(dict.fromkeys(blockers)),
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }
