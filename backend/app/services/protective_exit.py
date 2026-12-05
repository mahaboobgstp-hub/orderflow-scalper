"""Stage 6.4 protective exit planning and trigger simulation; no order execution."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
import math
from typing import Any


def _d(value: Any) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _tick(value: Decimal, tick: Decimal, rounding) -> Decimal:
    return (value / tick).to_integral_value(rounding=rounding) * tick if tick > 0 else value


class ProtectiveExitEngine:
    """Calculates mandatory SL/TP protection and simulated exit fills."""

    def __init__(self, config: dict[str, Any] | None = None):
        cfg = dict(config or {})
        self.default_stop_pct = _d(cfg.get("stop_loss_pct", "1.0"))
        self.default_take_profit_pct = _d(cfg.get("take_profit_pct", "1.5"))
        self.fee_rate = _d(cfg.get("taker_fee_rate", "0.0004"))
        self.slippage_bps = _d(cfg.get("exit_slippage_bps", "2"))
        self.max_quote_age_ms = int(cfg.get("max_quote_age_ms", 1500))
        if self.default_stop_pct is None or not 0 < self.default_stop_pct < 50:
            raise ValueError("stop_loss_pct must be between 0 and 50.")
        if self.default_take_profit_pct is None or not 0 < self.default_take_profit_pct < 100:
            raise ValueError("take_profit_pct must be between 0 and 100.")
        if self.fee_rate is None or not 0 <= self.fee_rate <= Decimal("0.05"):
            raise ValueError("taker_fee_rate must be between 0 and 0.05.")
        if self.slippage_bps is None or not 0 <= self.slippage_bps <= 1000:
            raise ValueError("exit_slippage_bps must be between 0 and 1000.")
        if self.max_quote_age_ms < 1:
            raise ValueError("max_quote_age_ms must be positive.")

    def status(self) -> dict[str, Any]:
        return {
            "stage": "6.4",
            "engine": "binance_demo_protective_exit_planner",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "stop_loss_pct": float(self.default_stop_pct),
            "take_profit_pct": float(self.default_take_profit_pct),
            "taker_fee_rate": float(self.fee_rate),
            "exit_slippage_bps": float(self.slippage_bps),
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def plan(
        self,
        entry_fill: dict[str, Any],
        *,
        stop_loss_pct: Any = None,
        take_profit_pct: Any = None,
        price_tick: Any = "0",
    ) -> dict[str, Any]:
        entry_mode = entry_fill.get("mode") if isinstance(entry_fill, dict) else None
        if not isinstance(entry_fill, dict) or entry_fill.get("status") != "SIMULATED_FILL" or entry_mode not in {"PAPER_ONLY", "BINANCE_FUTURES_DEMO_ONLY"}:
            return self._rejected(["ENTRY_SIMULATION_NOT_VALID"])
        if entry_fill.get("exchange_order_submission") is not False or entry_fill.get("paper_order_submission") is not False:
            return self._rejected(["ENTRY_SIMULATION_EXECUTION_BOUNDARY_INVALID"])
        side = str(entry_fill.get("side", "")).upper()
        entry = _d(entry_fill.get("fill_price"))
        quantity = _d(entry_fill.get("quantity_filled"))
        stop_pct = _d(stop_loss_pct) if stop_loss_pct is not None else self.default_stop_pct
        tp_pct = _d(take_profit_pct) if take_profit_pct is not None else self.default_take_profit_pct
        tick = _d(price_tick)
        blockers = []
        if side not in ("BUY", "SELL"):
            blockers.append("INVALID_POSITION_SIDE")
        if entry is None or entry <= 0 or quantity is None or quantity <= 0:
            blockers.append("INVALID_ENTRY_FILL")
        if stop_pct is None or not 0 < stop_pct < 50:
            blockers.append("INVALID_STOP_LOSS_PERCENT")
        if tp_pct is None or not 0 < tp_pct < 100:
            blockers.append("INVALID_TAKE_PROFIT_PERCENT")
        if tick is None or tick < 0:
            blockers.append("INVALID_PRICE_TICK")
        if blockers:
            return self._rejected(blockers)

        if side == "BUY":
            raw_stop = entry * (Decimal("1") - stop_pct / Decimal("100"))
            raw_tp = entry * (Decimal("1") + tp_pct / Decimal("100"))
            stop = _tick(raw_stop, tick, ROUND_FLOOR)
            take_profit = _tick(raw_tp, tick, ROUND_CEILING)
            position_side = "LONG"
        else:
            raw_stop = entry * (Decimal("1") + stop_pct / Decimal("100"))
            raw_tp = entry * (Decimal("1") - tp_pct / Decimal("100"))
            stop = _tick(raw_stop, tick, ROUND_CEILING)
            take_profit = _tick(raw_tp, tick, ROUND_FLOOR)
            position_side = "SHORT"
        if stop <= 0 or (side == "BUY" and not stop < entry < take_profit) or (side == "SELL" and not take_profit < entry < stop):
            return self._rejected(["PROTECTIVE_LEVELS_NOT_ON_CORRECT_SIDES"])
        plan_id = f"{entry_fill.get('simulation_id', entry_fill.get('candidate_id', 'entry'))}:{position_side}"
        return {
            "stage": "6.4",
            "status": "PROTECTION_PLANNED",
            "eligible": True,
            "plan": {
                "protection_id": plan_id,
                "symbol": str(entry_fill.get("symbol", "")).upper(),
                "position_side": position_side,
                "quantity": float(quantity),
                "entry_price": float(entry),
                "stop_loss_price": float(stop),
                "take_profit_price": float(take_profit),
                "stop_loss_pct": float(stop_pct),
                "take_profit_pct": float(tp_pct),
                "entry_fee": float(_d(entry_fill.get("fee")) or Decimal("0")),
                "price_tick": float(tick),
                "status": "PLANNED",
                "mode": entry_mode,
                "exchange_order_submission": False,
                "paper_order_submission": False,
                "live_execution_enabled": False,
            },
            "blockers": [],
            "mode": entry_mode,
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def evaluate(self, plan: dict[str, Any], quote: dict[str, Any], *, now_ms: int | None = None) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else __import__("time").time() * 1000)
        plan_mode = plan.get("mode") if isinstance(plan, dict) else None
        if not isinstance(plan, dict) or plan.get("status") != "PLANNED" or plan_mode not in {"PAPER_ONLY", "BINANCE_FUTURES_DEMO_ONLY"}:
            return self._rejected(["PROTECTIVE_PLAN_NOT_VALID"])
        if plan.get("exchange_order_submission") is not False or plan.get("paper_order_submission") is not False:
            return self._rejected(["PROTECTIVE_PLAN_EXECUTION_BOUNDARY_INVALID"])
        if not isinstance(quote, dict) or quote.get("synchronized") is not True or quote.get("stale") is not False or quote.get("integrity_error") is True:
            return self._rejected(["EXIT_QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID"])
        event_ms = _d(quote.get("event_time_ms"))
        bid = _d(quote.get("bid_price"))
        ask = _d(quote.get("ask_price"))
        entry = _d(plan.get("entry_price"))
        qty = _d(plan.get("quantity"))
        stop = _d(plan.get("stop_loss_price"))
        tp = _d(plan.get("take_profit_price"))
        side = str(plan.get("position_side", "")).upper()
        if event_ms is None or event_ms > now or now - int(event_ms) > self.max_quote_age_ms:
            return self._rejected(["EXIT_QUOTE_TOO_OLD_OR_FUTURE_DATED"])
        if bid is None or ask is None or bid <= 0 or ask < bid or entry is None or qty is None or stop is None or tp is None:
            return self._rejected(["INVALID_EXIT_MARKET_OR_PLAN"])
        if side not in ("LONG", "SHORT"):
            return self._rejected(["INVALID_POSITION_SIDE"])
        if side == "LONG":
            stop_hit = bid <= stop
            tp_hit = bid >= tp
            exit_side = "SELL"
            touch = bid
            reason = "STOP_LOSS" if stop_hit else "TAKE_PROFIT" if tp_hit else None
        else:
            stop_hit = ask >= stop
            tp_hit = ask <= tp
            exit_side = "BUY"
            touch = ask
            reason = "STOP_LOSS" if stop_hit else "TAKE_PROFIT" if tp_hit else None
        if stop_hit and tp_hit:
            return self._rejected(["AMBIGUOUS_BOTH_PROTECTIVE_LEVELS_TRIGGERED"])
        if reason is None:
            return {
                "stage": "6.4",
                "status": "PROTECTED_POSITION_WATCHING",
                "triggered": False,
                "exit": None,
                "blockers": [],
                "mode": plan_mode,
                "exchange_order_submission": False,
                "paper_order_submission": False,
                "live_execution_enabled": False,
            }
        slip = self.slippage_bps / Decimal("10000")
        raw_exit = touch * (Decimal("1") - slip if exit_side == "SELL" else Decimal("1") + slip)
        exit_price = raw_exit
        tick = _d(plan.get("price_tick")) or Decimal("0")
        if tick > 0:
            exit_price = _tick(raw_exit, tick, ROUND_FLOOR if exit_side == "SELL" else ROUND_CEILING)
        if exit_price <= 0:
            return self._rejected(["SIMULATED_EXIT_PRICE_INVALID"])
        gross = (exit_price - entry) * qty * (Decimal("1") if side == "LONG" else Decimal("-1"))
        entry_fee = _d(plan.get("entry_fee")) or Decimal("0")
        exit_fee = exit_price * qty * self.fee_rate
        net = gross - entry_fee - exit_fee
        return {
            "stage": "6.4",
            "status": "EXIT_TRIGGERED",
            "triggered": True,
            "exit": {
                "protection_id": plan.get("protection_id"),
                "symbol": plan.get("symbol"),
                "position_side": side,
                "exit_side": exit_side,
                "reason": reason,
                "trigger_price": float(stop if reason == "STOP_LOSS" else tp),
                "observed_touch_price": float(touch),
                "simulated_exit_price": float(exit_price),
                "quantity": float(qty),
                "gross_pnl": float(gross),
                "entry_fee": float(entry_fee),
                "exit_fee": float(exit_fee),
                "net_pnl": float(net),
                "slippage_bps": float(self.slippage_bps),
                "quote_event_time_ms": int(event_ms),
                "mode": plan_mode,
                "exchange_order_submission": False,
                "paper_order_submission": False,
                "live_execution_enabled": False,
            },
            "blockers": [],
            "mode": plan_mode,
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    @staticmethod
    def _rejected(blockers: list[str]) -> dict[str, Any]:
        return {
            "stage": "6.4",
            "status": "REJECTED",
            "eligible": False,
            "triggered": False,
            "plan": None,
            "exit": None,
            "blockers": list(dict.fromkeys(blockers)),
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }
