"""Stage 6.3 deterministic entry-fill simulation; never sends orders."""
from __future__ import annotations

import hashlib
import json
import math
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR
from typing import Any


def _decimal(value: Any) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _floor_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def _ceil_tick(value: Decimal, tick: Decimal) -> Decimal:
    return (value / tick).to_integral_value(rounding=ROUND_CEILING) * tick


def _floor_tick(value: Decimal, tick: Decimal) -> Decimal:
    return (value / tick).to_integral_value(rounding=ROUND_FLOOR) * tick


class EntrySimulationError(ValueError):
    pass


class EntrySimulator:
    """Simulates adverse market-entry fills from a qualified Stage 6.2 candidate."""

    def __init__(self, config: dict[str, Any] | None = None):
        cfg = dict(config or {})
        self.fee_rate = _decimal(cfg.get("taker_fee_rate", "0.0004"))
        self.slippage_bps = _decimal(cfg.get("slippage_bps", "2"))
        self.max_slippage_bps = _decimal(cfg.get("max_slippage_bps", "25"))
        self.max_spread_pct = _decimal(cfg.get("max_spread_pct", "0.12"))
        self.max_quote_age_ms = int(cfg.get("max_quote_age_ms", 1500))
        if self.fee_rate is None or not 0 <= self.fee_rate <= Decimal("0.05"):
            raise ValueError("taker_fee_rate must be finite and between 0 and 0.05.")
        if self.slippage_bps is None or self.slippage_bps < 0:
            raise ValueError("slippage_bps must be finite and non-negative.")
        if self.max_slippage_bps is None or self.max_slippage_bps < self.slippage_bps:
            raise ValueError("max_slippage_bps must be at least slippage_bps.")
        if self.max_spread_pct is None or self.max_spread_pct <= 0:
            raise ValueError("max_spread_pct must be positive and finite.")
        if self.max_quote_age_ms < 1:
            raise ValueError("max_quote_age_ms must be positive.")

    def status(self) -> dict[str, Any]:
        return {
            "stage": "6.3",
            "engine": "deterministic_entry_fill_simulator",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "taker_fee_rate": float(self.fee_rate),
            "slippage_bps": float(self.slippage_bps),
            "max_slippage_bps": float(self.max_slippage_bps),
            "max_spread_pct": float(self.max_spread_pct),
            "max_quote_age_ms": self.max_quote_age_ms,
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def simulate(
        self,
        candidate: dict[str, Any],
        quote: dict[str, Any],
        *,
        quantity: Any,
        filters: dict[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        filters = filters if isinstance(filters, dict) else {}
        blockers: list[str] = []

        if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE":
            blockers.append("CANDIDATE_NOT_ELIGIBLE")
        if not isinstance(candidate, dict) or candidate.get("mode") != "BINANCE_FUTURES_DEMO_CANDIDATE":
            blockers.append("CANDIDATE_MODE_INVALID")
        if not isinstance(candidate, dict) or candidate.get("execution_authorized") is not False:
            blockers.append("CANDIDATE_EXECUTION_BOUNDARY_INVALID")
        if not isinstance(candidate, dict) or not candidate.get("candidate_id"):
            blockers.append("CANDIDATE_ID_MISSING")

        side = str(candidate.get("side", "")).upper() if isinstance(candidate, dict) else ""
        if side not in ("BUY", "SELL"):
            blockers.append("INVALID_SIDE")

        expiry = _decimal(candidate.get("expires_at_ms")) if isinstance(candidate, dict) else None
        if expiry is None or expiry <= now:
            blockers.append("CANDIDATE_EXPIRED_OR_INVALID")

        if not isinstance(quote, dict):
            quote = {}
        if quote.get("synchronized") is not True or quote.get("stale") is not False or quote.get("integrity_error") is True:
            blockers.append("QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID")
        event_ms = _decimal(quote.get("event_time_ms"))
        if event_ms is None or event_ms > now or now - int(event_ms) > self.max_quote_age_ms:
            blockers.append("QUOTE_TOO_OLD_OR_FUTURE_DATED")

        bid = _decimal(quote.get("bid_price"))
        ask = _decimal(quote.get("ask_price"))
        if bid is None or ask is None or bid <= 0 or ask <= 0 or ask < bid:
            blockers.append("INVALID_BID_ASK")
        qty_requested = _decimal(quantity)
        if qty_requested is None or qty_requested <= 0:
            blockers.append("INVALID_QUANTITY")

        if blockers:
            return self._rejected(blockers)

        mid = (bid + ask) / Decimal("2")
        spread_pct = (ask - bid) / mid * Decimal("100") if mid > 0 else Decimal("Infinity")
        if spread_pct > self.max_spread_pct:
            return self._rejected(["SPREAD_EXCEEDS_SIMULATION_LIMIT"])

        step = _decimal(filters.get("quantity_step", "0.00000001"))
        min_qty = _decimal(filters.get("min_quantity", "0"))
        min_notional = _decimal(filters.get("min_notional", "0"))
        tick = _decimal(filters.get("price_tick", "0"))
        if step is None or step <= 0 or min_qty is None or min_qty < 0 or min_notional is None or min_notional < 0 or tick is None or tick < 0:
            return self._rejected(["INVALID_EXCHANGE_FILTERS"])

        qty = _floor_step(qty_requested, step)
        if qty <= 0 or qty < min_qty:
            return self._rejected(["QUANTITY_BELOW_EXCHANGE_MINIMUM_AFTER_ROUNDING"])

        slip_bps = self.slippage_bps
        if slip_bps > self.max_slippage_bps:
            return self._rejected(["SLIPPAGE_EXCEEDS_SIMULATION_LIMIT"])
        slip_factor = slip_bps / Decimal("10000")
        touch = ask if side == "BUY" else bid
        raw_fill = touch * (Decimal("1") + slip_factor if side == "BUY" else Decimal("1") - slip_factor)
        fill = raw_fill
        if tick and tick > 0:
            fill = _ceil_tick(raw_fill, tick) if side == "BUY" else _floor_tick(raw_fill, tick)
        if fill <= 0:
            return self._rejected(["SIMULATED_FILL_PRICE_INVALID"])

        notional = qty * fill
        if notional < min_notional:
            return self._rejected(["NOTIONAL_BELOW_EXCHANGE_MINIMUM"])

        spread_cost = abs(touch - mid) * qty
        slippage_cost = abs(fill - touch) * qty
        fee = notional * self.fee_rate
        candidate_id = str(candidate["candidate_id"])
        identity = {
            "candidate_id": candidate_id,
            "quote_event_time_ms": int(event_ms),
            "side": side,
            "quantity": str(qty),
            "fill_price": str(fill),
            "fee_rate": str(self.fee_rate),
        }
        simulation_id = "s63_" + hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()[:32]
        fill_payload = {
            "simulation_id": simulation_id,
            "candidate_id": candidate_id,
            "symbol": str(candidate.get("symbol", "")).upper(),
            "side": side,
            "quantity_requested": float(qty_requested),
            "quantity_filled": float(qty),
            "quantity_step": float(step),
            "reference_price": float(mid),
            "touch_price": float(touch),
            "fill_price": float(fill),
            "price_tick": float(tick),
            "notional": float(notional),
            "spread_pct": float(spread_pct),
            "spread_cost": float(spread_cost),
            "slippage_bps": float(slip_bps),
            "slippage_cost": float(slippage_cost),
            "fee_rate": float(self.fee_rate),
            "fee": float(fee),
            "total_entry_cost": float(spread_cost + slippage_cost + fee),
            "quote_event_time_ms": int(event_ms),
            "simulated_at_ms": now,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "status": "SIMULATED_FILL",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }
        return {
            "stage": "6.3",
            "status": "SIMULATED_FILL",
            "eligible": True,
            "fill": fill_payload,
            "blockers": [],
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    @staticmethod
    def _rejected(blockers: list[str]) -> dict[str, Any]:
        return {
            "stage": "6.3",
            "status": "REJECTED",
            "eligible": False,
            "fill": None,
            "blockers": list(dict.fromkeys(blockers)),
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }
