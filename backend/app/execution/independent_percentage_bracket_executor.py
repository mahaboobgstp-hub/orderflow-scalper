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
from app.execution.emergency_position_safety_controller import EmergencyPositionSafetyController

logger = logging.getLogger(__name__)


class IndependentPercentageBracketExecutor:
    def __init__(self, client: Any, *, enabled: bool = True,
                 stop_loss_pct: float = 0.25, take_profit_pct: float = 0.5,
                 emergency_controller: EmergencyPositionSafetyController | None = None):
        self.client = client
        self.emergency_controller = emergency_controller or EmergencyPositionSafetyController(client)
        self.enabled = bool(enabled)
        self.stop_loss_pct = self._percentage(stop_loss_pct, "SL")
        self.take_profit_pct = self._percentage(take_profit_pct, "TP")
        self._locks: dict[str, asyncio.Lock] = {}
        self._results: dict[str, dict] = {}
        self._preverified_by_entry: dict[str, dict] = {}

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

    async def _emergency_close(self, *, symbol: str, side: str, identity: str,
                               result: dict, algo_client_ids: list[str]) -> dict:
        try:
            emergency = await self.emergency_controller.close_unprotected_position(
                symbol=symbol, side=side, trade_id=identity,
                algo_client_ids=algo_client_ids,
            )
        except Exception as emergency_error:
            emergency = {
                "status": "CLOSE_OUTCOME_UNKNOWN", "confirmed_flat": False,
                "error": f"{type(emergency_error).__name__}: {str(emergency_error)[:180]}",
            }
        result["emergency_close"] = emergency
        result["emergency_close_status"] = emergency.get("status")
        result["status"] = "EMERGENCY_CLOSED" if emergency.get("confirmed_flat") is True else "PROTECTION_INCOMPLETE"
        return result

    async def on_algo_event(self, *, symbol: str, client_algo_id: str, status: str,
                            sibling_algo_id: str | int | None = None,
                            triggered_leg_hint: str | None = None) -> dict:
        """Cancel and verify the sibling after one owned protective leg executes.

        Binance conditional orders are not an OCO pair. This backend operation is
        deliberately idempotent: it acts only on a clientAlgoId already recorded
        in an owned protection result and never cancels unrelated symbol orders.
        """
        symbol = str(symbol or "").strip().upper()
        client_algo_id = str(client_algo_id or "").strip()
        event_status = str(status or "").strip().upper()
        if not symbol or not client_algo_id:
            return {"status": "IGNORED", "reason": "Missing symbol or clientAlgoId."}
        if event_status not in {"TRIGGERED", "FINISHED"}:
            return {"status": "NO_ACTION", "event_status": event_status}
        for result in reversed(list(self._results.values())):
            if str(result.get("symbol") or "").upper() != symbol:
                continue
            sl_id = str(result.get("sl_client_algo_id") or "")
            tp_id = str(result.get("tp_client_algo_id") or "")
            if client_algo_id == sl_id:
                sibling_id, triggered_leg = tp_id, "SL"
            elif client_algo_id == tp_id:
                sibling_id, triggered_leg = sl_id, "TP"
            else:
                continue
            if not sibling_id:
                result.update({"status": "EXIT_RECONCILIATION_REQUIRED",
                               "sibling_cancel_verified": False,
                               "error": "Triggered protection has no recorded sibling identity."})
                return dict(result)
            try:
                await self.client.cancel_algo_order(symbol=symbol, client_algo_id=sibling_id)
                open_rows = await self.client.get_open_algo_orders(symbol=symbol)
                still_open = any(
                    str(row.get("clientAlgoId") or row.get("clientOrderId") or "") == sibling_id
                    for row in open_rows
                )
                if still_open:
                    raise BinanceDemoError("Sibling Algo order remains open after cancellation.")
                result.update({
                    "status": "EXIT_RECONCILIATION_REQUIRED",
                    "triggered_protection_leg": triggered_leg,
                    "sibling_cancel_verified": True,
                    "sibling_cancelled_client_algo_id": sibling_id,
                    "exit_event_status": event_status,
                })
                logger.warning(
                    "PROTECTION_SIBLING_CANCEL_VERIFIED symbol=%s triggered_leg=%s triggered_client_algo_id=%s sibling_client_algo_id=%s",
                    symbol, triggered_leg, client_algo_id, sibling_id,
                )
                return dict(result)
            except Exception as exc:
                result.update({
                    "status": "EXIT_RECONCILIATION_REQUIRED",
                    "triggered_protection_leg": triggered_leg,
                    "sibling_cancel_verified": False,
                    "error": f"Sibling cancellation/verification failed: {type(exc).__name__}: {str(exc)[:180]}",
                })
                logger.critical("PROTECTION_SIBLING_CANCEL_UNVERIFIED symbol=%s sibling_client_algo_id=%s",
                                symbol, sibling_id)
                return dict(result)
        # After a backend restart, in-memory _results may be empty. The Flow
        # engine can supply the sibling exchange Algo ID from its Binance-rebuilt
        # exit state; this fallback still cancels only that exact owned order.
        if sibling_algo_id is not None and triggered_leg_hint in {"SL", "TP"}:
            try:
                await self.client.cancel_algo_order(symbol=symbol, algo_id=sibling_algo_id)
                open_rows = await self.client.get_open_algo_orders(symbol=symbol)
                still_open = any(
                    str(row.get("orderId") or row.get("algoId") or "") == str(sibling_algo_id)
                    for row in open_rows
                )
                if still_open:
                    raise BinanceDemoError("Recovered sibling Algo order remains open after cancellation.")
                return {
                    "status": "EXIT_RECONCILIATION_REQUIRED", "symbol": symbol,
                    "triggered_protection_leg": triggered_leg_hint,
                    "sibling_algo_id": str(sibling_algo_id),
                    "sibling_cancel_verified": True,
                    "recovered_after_restart": True,
                }
            except Exception as exc:
                return {
                    "status": "EXIT_RECONCILIATION_REQUIRED", "symbol": symbol,
                    "triggered_protection_leg": triggered_leg_hint,
                    "sibling_algo_id": str(sibling_algo_id),
                    "sibling_cancel_verified": False,
                    "recovered_after_restart": True,
                    "error": f"Recovered sibling cancellation/verification failed: {type(exc).__name__}: {str(exc)[:180]}",
                }
        return {"status": "UNMATCHED_EVENT", "symbol": symbol, "client_algo_id": client_algo_id}

    def status(self) -> dict:
        return {
            "enabled": self.enabled,
            "stop_loss_pct": self.stop_loss_pct,
            "take_profit_pct": self.take_profit_pct,
            "scope": "NEW_CONFIRMED_FLOW_FILLS",
            "recent_results": list(self._results.values())[-20:],
        }

    async def recover_from_exchange(self) -> dict:
        """Read-only restart recovery for this executor's own clientAlgoId namespace."""
        positions, open_orders = await asyncio.gather(
            self.client.get_position_risk(), self.client.get_open_algo_orders()
        )
        open_symbols = {}
        for position in positions:
            try:
                amount = float(position.get("positionAmt") or 0)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(amount) and amount:
                open_symbols[str(position.get("symbol") or "").upper()] = (
                    "BUY" if amount > 0 else "SELL",
                    abs(amount),
                    float(position.get("entryPrice") or 0),
                )
        owned = {}
        for row in open_orders:
            symbol = str(row.get("symbol") or "").upper()
            client_id = str(row.get("clientAlgoId") or row.get("clientOrderId") or "")
            if not symbol or symbol not in open_symbols:
                continue
            if client_id.startswith("pxsl"):
                key, kind = client_id[4:], "sl"
            elif client_id.startswith("pxtp"):
                key, kind = client_id[4:], "tp"
            else:
                continue
            owned.setdefault((symbol, key), {}).setdefault(kind, []).append(row)

        recovered = []
        for (symbol, key), legs in owned.items():
            side, quantity, entry = open_symbols[symbol]
            result = {
                "status": "PROTECTION_INCOMPLETE", "symbol": symbol,
                "trade_id": "recovered-" + key, "side": side,
                "entry_price": entry, "filled_quantity": quantity,
                "sl_verified": False, "tp_verified": False,
                "recovered_from_exchange": True,
            }
            errors = []
            close_side = "SELL" if side == "BUY" else "BUY"
            for leg_key, kind in (("sl", "STOP_MARKET"), ("tp", "TAKE_PROFIT_MARKET")):
                matches = legs.get(leg_key, [])
                if len(matches) != 1:
                    detail = "absent" if not matches else "ambiguous: multiple live orders"
                    errors.append(f"{leg_key.upper()} {detail} in Binance open Algo snapshot")
                    continue
                row = matches[0]
                client_id = str(row.get("clientAlgoId") or row.get("clientOrderId") or "")
                order_id = row.get("algoId") or row.get("orderId")
                order_type = str(row.get("orderType") or row.get("type") or "").upper()
                trigger = row.get("triggerPrice") or row.get("stopPrice")
                try:
                    trigger = float(trigger)
                    if order_type != kind or str(row.get("side") or "").upper() != close_side:
                        raise ValueError("side/type mismatch")
                    verified = await self.client.verify_protective_algo_order(
                        symbol=symbol, algo_id=order_id, client_algo_id=client_id,
                        expected_side=close_side, expected_type=kind,
                        expected_trigger=trigger,
                        expected_reduce_only=str(row.get("reduceOnly", "")).lower() in {"true", "1"},
                        expected_quantity=quantity if str(row.get("reduceOnly", "")).lower() in {"true", "1"} else None,
                    )
                    result[leg_key + "_verified"] = True
                    result[leg_key + "_order_id"] = str(verified.get("orderId") or order_id or "")
                    result[leg_key + "_trigger"] = trigger
                    result[leg_key + "_client_algo_id"] = client_id
                except Exception as exc:
                    errors.append(f"{leg_key.upper()} verification: {type(exc).__name__}: {str(exc)[:140]}")
            result["status"] = "PROTECTED" if not errors else "PROTECTION_INCOMPLETE"
            result["error"] = " | ".join(errors) if errors else None
            self._results[result["trade_id"]] = result
            recovered.append(result)
            if errors:
                logger.critical("INDEPENDENT_SLTP_RECOVERY_INCOMPLETE symbol=%s details=%s", symbol, result["error"])
            else:
                logger.info("INDEPENDENT_SLTP_RECOVERED_AND_VERIFIED symbol=%s trade_id=%s", symbol, result["trade_id"])
        return {"status": "COMPLETE", "recovered": recovered, "count": len(recovered)}

    async def register_preverified_pair(self, *, symbol: str, side: str, pair_id: str,
                                        sl_leg: dict, tp_leg: dict,
                                        stop_trigger: float, target_trigger: float) -> None:
        """Register a verified SL/TP pair against one unique entry-attempt identity.

        Symbol alone is deliberately not an ownership key: a later opportunity on
        the same symbol must never inherit stale protective orders from an earlier
        rejected or acknowledgement-uncertain entry.
        """
        identity = str(pair_id or "").strip()
        normalized_symbol = str(symbol or "").strip().upper()
        if not identity or not normalized_symbol:
            raise BinanceDemoError("Preverified protection pair requires symbol and entry-attempt identity.")
        self._preverified_by_entry[identity] = {
            "pair_id": identity, "symbol": normalized_symbol, "side": str(side).upper(),
            "sl_leg": dict(sl_leg), "tp_leg": dict(tp_leg),
            "stop_trigger": float(stop_trigger), "target_trigger": float(target_trigger),
        }

    async def on_flow_fill(self, *, symbol: str, side: str, average_fill_price: float,
                           filled_quantity: float, trade_id: str, pair_id: str | None = None) -> dict:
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
            # Resolve the closing side before either protection path. The
            # pre-staged reduce-only path also needs it for post-fill checks.
            close_side = "SELL" if side == "BUY" else "BUY"
            pair_identity = str(pair_id or "").strip()
            preverified = self._preverified_by_entry.get(pair_identity) if pair_identity else None
            if preverified and preverified.get("symbol") == symbol and preverified.get("side") == side:
                sl_id = preverified["sl_leg"]["client_algo_id"]
                tp_id = preverified["tp_leg"]["client_algo_id"]
                result = {
                    "status":"PROTECTION_INCOMPLETE","symbol":symbol,"trade_id":identity,"side":side,
                    "entry_price":entry,"filled_quantity":quantity,
                    "sl_verified":False,"tp_verified":False,
                    "sl_trigger":preverified["stop_trigger"],"tp_trigger":preverified["target_trigger"],
                    "stop_loss_price":preverified["stop_trigger"],"take_profit_price":preverified["target_trigger"],
                    "sl_client_algo_id":sl_id,"tp_client_algo_id":tp_id,
                    "protection_mode":"PRE_ENTRY_QUANTITY_REDUCE_ONLY_REVERIFIED_AFTER_FILL",
                }
                try:
                    # Never trust only the pre-entry acknowledgement. Confirm
                    # both exact-quantity reduce-only legs still exist after fill.
                    await asyncio.gather(
                        self.client.verify_protective_algo_order(
                            symbol=symbol, client_algo_id=sl_id, expected_side=close_side,
                            expected_type="STOP_MARKET", expected_trigger=preverified["stop_trigger"],
                            expected_reduce_only=True, expected_quantity=quantity,
                        ),
                        self.client.verify_protective_algo_order(
                            symbol=symbol, client_algo_id=tp_id, expected_side=close_side,
                            expected_type="TAKE_PROFIT_MARKET", expected_trigger=preverified["target_trigger"],
                            expected_reduce_only=True, expected_quantity=quantity,
                        ),
                    )
                    result.update({
                        "status":"PROTECTED","sl_verified":True,"tp_verified":True,
                        "sl_order_id":preverified["sl_leg"]["order_id"],
                        "tp_order_id":preverified["tp_leg"]["order_id"],
                    })
                    self._results[identity] = result
                    self._preverified_by_entry.pop(pair_identity, None)
                    logger.info("INDEPENDENT_FLOW_PRE_ENTRY_REDUCE_ONLY_SLTP_REVERIFIED symbol=%s trade_id=%s quantity=%s",symbol,identity,quantity)
                    return dict(result)
                except Exception as verify_error:
                    result["error"] = f"Post-fill reduce-only bracket verification failed: {type(verify_error).__name__}: {str(verify_error)[:180]}"
                    self._results[identity] = result
                    self._preverified_by_entry.pop(pair_identity, None)
                    await self._emergency_close(
                        symbol=symbol, side=side, identity=identity, result=result,
                        algo_client_ids=[sl_id, tp_id],
                    )
                    logger.critical("INDEPENDENT_FLOW_POST_FILL_PROTECTION_REVERIFY_FAILED symbol=%s trade_id=%s result=%s",symbol,identity,result)
                    return dict(result)
            prior = self._results.get(identity)
            if prior and prior.get("status") in {"PROTECTED", "PROTECTION_INCOMPLETE", "DISABLED_BY_OPERATOR", "EMERGENCY_CLOSED"}:
                return dict(prior)
            if not self.enabled:
                # Mandatory protection: an unprotected fill is never an acceptable opt-out.
                result = {
                    "status": "PROTECTION_INCOMPLETE", "symbol": symbol, "trade_id": identity,
                    "side": side, "entry_price": entry, "filled_quantity": quantity,
                    "sl_verified": False, "tp_verified": False,
                    "error": "Mandatory exchange SL/TP protection is disabled.",
                    "protection_mode": "MANDATORY_PROTECTION_DISABLED",
                    "automatic_fallback_close": True,
                }
                self._results[identity] = result
                await self._emergency_close(symbol=symbol, side=side, identity=identity, result=result, algo_client_ids=[])
                logger.critical("INDEPENDENT_FLOW_PROTECTION_DISABLED_ENTRY_FLATTENED symbol=%s trade_id=%s emergency=%s", symbol, identity, result.get("emergency_close"))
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
                # Protection is a binary safety requirement. Immediately hand the
                # exchange-confirmed position to a strategy-independent controller.
                # The controller queries Binance quantity, uses a deterministic
                # client order ID, and never blindly retries an ambiguous close.
                await self._emergency_close(
                    symbol=symbol, side=side, identity=identity, result=result,
                    algo_client_ids=[sl_client_id, tp_client_id],
                )
                logger.critical(
                    "INDEPENDENT_FLOW_SLTP_INCOMPLETE symbol=%s trade_id=%s details=%s emergency_close=%s",
                    symbol, identity, result["error"], result.get("emergency_close"),
                )
            else:
                logger.info("INDEPENDENT_FLOW_SLTP_VERIFIED symbol=%s trade_id=%s sl=%s tp=%s",
                            symbol, identity, result["sl_trigger"], result["tp_trigger"])
            return dict(result)
