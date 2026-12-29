"""Process-scoped percentage SL/TP executor for confirmed Binance Demo fills.

Flow only emits a fill event. This module owns percentage trigger calculation,
Binance Algo submission, acknowledgement recovery and independent verification.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from typing import Any

from app.execution.binance_demo_client import BinanceDemoError

logger = logging.getLogger(__name__)


class IndependentPercentageBracketExecutor:
    def __init__(self, client: Any, *, enabled: bool = False,
                 stop_loss_pct: float = 0.25, take_profit_pct: float = 0.5):
        self.client = client
        self.enabled = bool(enabled)
        self.stop_loss_pct = self._percentage(stop_loss_pct, "SL")
        self.take_profit_pct = self._percentage(take_profit_pct, "TP")
        self._locks: dict[str, asyncio.Lock] = {}
        self._results: dict[str, dict] = {}

    @staticmethod
    def _percentage(value: Any, label: str) -> float:
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"{label} percentage must be numeric.") from exc
        if not math.isfinite(number) or not 0 < number <= 50:
            raise ValueError(f"{label} percentage must be greater than 0 and no more than 50.")
        return number

    def configure(self, *, enabled: Any = None, stop_loss_pct: Any = None,
                  take_profit_pct: Any = None) -> dict:
        next_sl = self.stop_loss_pct if stop_loss_pct is None else self._percentage(stop_loss_pct, "SL")
        next_tp = self.take_profit_pct if take_profit_pct is None else self._percentage(take_profit_pct, "TP")
        if enabled is not None and not isinstance(enabled, bool):
            raise ValueError("Executor enabled must be a boolean.")
        self.stop_loss_pct, self.take_profit_pct = next_sl, next_tp
        if enabled is not None:
            self.enabled = enabled
        return self.status()

    def status(self) -> dict:
        return {
            "enabled": self.enabled,
            "stop_loss_pct": self.stop_loss_pct,
            "take_profit_pct": self.take_profit_pct,
            "scope": "NEW_CONFIRMED_FLOW_FILLS",
            "recent_results": list(self._results.values())[-20:],
        }

    async def on_flow_fill(self, *, symbol: str, side: str, average_fill_price: float,
                           filled_quantity: float, trade_id: str) -> dict:
        symbol = str(symbol or "").strip().upper()
        side = str(side or "").strip().upper()
        try:
            entry = float(average_fill_price)
            quantity = float(filled_quantity)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Confirmed fill has invalid price or quantity.") from exc
        if not symbol or side not in {"BUY", "SELL"} or not all(
            math.isfinite(x) and x > 0 for x in (entry, quantity)
        ):
            raise BinanceDemoError("Confirmed fill identity, side, price and quantity are required.")
        identity = str(trade_id or "").strip()
        if not identity:
            raise BinanceDemoError("Confirmed fill requires a stable Binance trade/order identity.")
        lock = self._locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            prior = self._results.get(identity)
            if prior and prior.get("status") in {"PROTECTED", "PROTECTION_INCOMPLETE"}:
                return dict(prior)
            if not self.enabled:
                result = {
                    "status": "DISABLED_BY_OPERATOR", "symbol": symbol,
                    "trade_id": identity, "entry_price": entry,
                    "filled_quantity": quantity, "sl_verified": False, "tp_verified": False,
                }
                self._results[identity] = result
                return dict(result)

            stop_pct, target_pct = self.stop_loss_pct, self.take_profit_pct
            long_position = side == "BUY"
            stop_price = entry * (1.0 - stop_pct / 100.0 if long_position else 1.0 + stop_pct / 100.0)
            target_price = entry * (1.0 + target_pct / 100.0 if long_position else 1.0 - target_pct / 100.0)
            close_side = "SELL" if long_position else "BUY"
            position_side = "LONG" if long_position else "SHORT"
            digest = hashlib.sha256((identity + "|" + symbol + "|" + side).encode()).hexdigest()[:18]
            sl_client_id, tp_client_id = "pxsl" + digest, "pxtp" + digest
            result = {
                "status": "SUBMISSION_PENDING", "symbol": symbol, "trade_id": identity,
                "side": side, "entry_price": entry, "filled_quantity": quantity,
                "stop_loss_pct": stop_pct, "take_profit_pct": target_pct,
                "stop_loss_price": stop_price, "take_profit_price": target_price,
                "sl_verified": False, "tp_verified": False,
            }
            self._results[identity] = result

            async def submit_leg(kind: str, trigger: float, client_id: str):
                normalized = float(await self.client.normalize_protective_trigger(
                    symbol=symbol, side=close_side, order_type=kind, stop_price=trigger
                ))
                self.client.validate_protective_order_params(
                    symbol=symbol, side=close_side, position_side=position_side,
                    order_type=kind, entry_price=entry, stop_price=normalized,
                    client_order_id=client_id,
                )
                submit_error = None
                try:
                    if kind == "STOP_MARKET":
                        ack = await self.client.place_stop_loss(
                            symbol=symbol, side=close_side, position_side=position_side,
                            entry_price=entry, stop_price=normalized, client_order_id=client_id)
                    else:
                        ack = await self.client.place_take_profit(
                            symbol=symbol, side=close_side, position_side=position_side,
                            entry_price=entry, stop_price=normalized, client_order_id=client_id)
                except Exception as exc:
                    submit_error = exc
                    ack = None
                if not ack or not (ack.get("algoId") or ack.get("orderId")):
                    try:
                        ack = await self.client.get_algo_order(symbol=symbol, client_algo_id=client_id)
                    except Exception as lookup_error:
                        raise BinanceDemoError(
                            f"{kind} acknowledgement unresolved; no duplicate submission attempted "
                            f"(submit={type(submit_error).__name__ if submit_error else 'NO_ID'}, "
                            f"lookup={type(lookup_error).__name__})."
                        ) from (submit_error or lookup_error)
                verified = await self.client.verify_protective_algo_order(
                    symbol=symbol, client_algo_id=client_id,
                    expected_side=close_side, expected_type=kind,
                    expected_trigger=normalized,
                )
                return {"order_id": str(verified.get("orderId") or ack.get("algoId") or ack.get("orderId") or ""),
                        "trigger": normalized, "client_algo_id": client_id}

            legs = await asyncio.gather(
                submit_leg("STOP_MARKET", stop_price, sl_client_id),
                submit_leg("TAKE_PROFIT_MARKET", target_price, tp_client_id),
                return_exceptions=True,
            )
            errors = []
            for index, (key, error_key, leg) in enumerate((
                ("sl", "sl_error", legs[0]), ("tp", "tp_error", legs[1])
            )):
                if isinstance(leg, Exception):
                    errors.append(f"{key.upper()}: {type(leg).__name__}: {str(leg)[:180]}")
                    result[error_key] = str(leg)[:220]
                else:
                    result[key + "_verified"] = True
                    result[key + "_order_id"] = leg["order_id"]
                    result[key + "_trigger"] = leg["trigger"]
                    result[key + "_client_algo_id"] = leg["client_algo_id"]
            result["status"] = "PROTECTED" if not errors else "PROTECTION_INCOMPLETE"
            result["error"] = " | ".join(errors) if errors else None
            self._results[identity] = result
            if errors:
                logger.critical("INDEPENDENT_FLOW_SLTP_INCOMPLETE symbol=%s trade_id=%s details=%s",
                                symbol, identity, result["error"])
            else:
                logger.info("INDEPENDENT_FLOW_SLTP_VERIFIED symbol=%s trade_id=%s sl=%s tp=%s",
                            symbol, identity, result["sl_trigger"], result["tp_trigger"])
            return dict(result)
