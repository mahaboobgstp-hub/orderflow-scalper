"""Independent emergency close controller for Flow protection failures.

This controller is deliberately strategy-agnostic: it accepts only a confirmed
Flow fill identity and uses Binance Demo position/order state as its authority.
It never changes entry decisions or submits replacement protective orders.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from typing import Any

from app.execution.binance_demo_client import BinanceDemoError, BinanceDemoOrderNotFound

logger = logging.getLogger(__name__)


class EmergencyPositionSafetyController:
    """Close an exchange position when either required protection leg is missing."""

    def __init__(self, client: Any, *, verify_attempts: int = 4, verify_delay_seconds: float = 0.12):
        self.client = client
        self.verify_attempts = max(1, int(verify_attempts))
        self.verify_delay_seconds = max(0.0, float(verify_delay_seconds))
        self._locks: dict[str, asyncio.Lock] = {}

    @staticmethod
    def _client_order_id(*, trade_id: str, symbol: str, side: str) -> str:
        digest = hashlib.sha256(f"{trade_id}|{symbol}|{side}|emergency-close".encode()).hexdigest()[:24]
        return "emg" + digest

    async def _position_amount(self, symbol: str) -> float:
        rows = await self.client.get_position_risk(symbol=symbol)
        matches = [row for row in rows if str(row.get("symbol") or "").upper() == symbol]
        if len(matches) != 1:
            raise BinanceDemoError(
                f"Expected exactly one Binance One-way position row for {symbol}; received {len(matches)}."
            )
        try:
            amount = float(matches[0].get("positionAmt") or 0)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance position quantity is invalid.") from exc
        if not math.isfinite(amount):
            raise BinanceDemoError("Binance position quantity is not finite.")
        return amount

    async def _cleanup_after_flat(self, *, symbol: str, algo_client_ids: list[str]) -> dict:
        """Cancel only this trade's surviving Algo legs, and only after flat is proven."""
        wanted = {str(value) for value in algo_client_ids if value}
        if not wanted:
            return {"status": "NOT_REQUIRED", "cancelled": []}
        try:
            rows = await self.client.get_open_algo_orders(symbol=symbol)
        except Exception as exc:
            return {"status": "CLEANUP_PENDING", "error": type(exc).__name__, "cancelled": []}
        live = []
        for row in rows:
            client_id = str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
            if client_id in wanted:
                live.append(row)
        cancelled = []
        for row in live:
            algo_id = row.get("orderId") or row.get("algoId")
            client_id = str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
            try:
                await self.client.cancel_algo_order(
                    symbol=symbol,
                    **({"algo_id": algo_id} if algo_id is not None else {"client_algo_id": client_id}),
                )
                cancelled.append(client_id)
            except Exception as exc:
                logger.warning(
                    "FLOW_EMERGENCY_CLOSE_SIBLING_CLEANUP_PENDING symbol=%s client_algo_id=%s error=%s",
                    symbol, client_id, type(exc).__name__,
                )
        try:
            remaining_rows = await self.client.get_open_algo_orders(symbol=symbol)
            remaining = [
                str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
                for row in remaining_rows
                if str(row.get("clientOrderId") or row.get("clientAlgoId") or "") in wanted
            ]
        except Exception as exc:
            return {"status": "CLEANUP_PENDING", "error": type(exc).__name__, "cancelled": cancelled}
        return {
            "status": "CLEAN" if not remaining else "CLEANUP_PENDING",
            "cancelled": cancelled,
            "remaining_client_algo_ids": remaining,
        }

    async def close_unprotected_position(
        self, *, symbol: str, side: str, trade_id: str, algo_client_ids: list[str] | None = None,
    ) -> dict:
        symbol = str(symbol or "").strip().upper()
        side = str(side or "").strip().upper()
        identity = str(trade_id or "").strip()
        if not symbol or side not in {"BUY", "SELL"} or not identity:
            raise BinanceDemoError("Emergency close requires symbol, side and confirmed trade identity.")
        if getattr(self.client, "base_url", None) != "https://demo-fapi.binance.com":
            raise BinanceDemoError("Emergency Position Safety Controller is restricted to Binance Futures Demo.")
        if algo_client_ids is None:
            protection_digest = hashlib.sha256(f"{identity}|{symbol}|{side}".encode()).hexdigest()[:18]
            algo_client_ids = ["pxsl" + protection_digest, "pxtp" + protection_digest]
        lock = self._locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            client_order_id = self._client_order_id(trade_id=identity, symbol=symbol, side=side)
            try:
                amount = await self._position_amount(symbol)
            except Exception as exc:
                return {
                    "status": "POSITION_READ_FAILED", "confirmed_flat": False,
                    "client_order_id": client_order_id, "error": f"{type(exc).__name__}: {str(exc)[:180]}",
                }
            if amount == 0:
                cleanup = await self._cleanup_after_flat(
                    symbol=symbol, algo_client_ids=list(algo_client_ids or []),
                )
                return {
                    "status": "ALREADY_FLAT", "confirmed_flat": True,
                    "client_order_id": client_order_id, "cleanup": cleanup,
                }
            expected_sign = 1 if side == "BUY" else -1
            if amount * expected_sign <= 0:
                return {
                    "status": "POSITION_DIRECTION_MISMATCH", "confirmed_flat": False,
                    "client_order_id": client_order_id,
                    "error": "Binance position direction does not match the confirmed entry side.",
                }

            # A prior attempt with this deterministic client ID is authoritative.
            # Never submit a second market close merely because the first response timed out.
            existing_order = None
            try:
                existing_order = await self.client.get_order(
                    symbol=symbol, client_order_id=client_order_id,
                )
            except BinanceDemoOrderNotFound:
                existing_order = None
            except Exception as exc:
                return {
                    "status": "CLOSE_OUTCOME_UNKNOWN", "confirmed_flat": False,
                    "client_order_id": client_order_id,
                    "error": f"Pre-submit order lookup failed: {type(exc).__name__}",
                }

            if existing_order is None:
                try:
                    existing_order = await self.client.close_position_market_order(
                        symbol=symbol,
                        position_side="LONG" if amount > 0 else "SHORT",
                        side="SELL" if amount > 0 else "BUY",
                        quantity=abs(amount),
                        client_order_id=client_order_id,
                    )
                except Exception as submit_error:
                    # Resolve an ambiguous transport outcome by the same client ID.
                    # Do not retry the market submission in this invocation.
                    try:
                        existing_order = await self.client.get_order(
                            symbol=symbol, client_order_id=client_order_id,
                        )
                    except Exception as lookup_error:
                        return {
                            "status": "CLOSE_OUTCOME_UNKNOWN", "confirmed_flat": False,
                            "client_order_id": client_order_id,
                            "error": (
                                f"Submit={type(submit_error).__name__}; "
                                f"lookup={type(lookup_error).__name__}; no duplicate submitted."
                            ),
                        }

            flat = False
            final_amount = amount
            for attempt in range(self.verify_attempts):
                if attempt and self.verify_delay_seconds:
                    await asyncio.sleep(self.verify_delay_seconds)
                try:
                    final_amount = await self._position_amount(symbol)
                except Exception as exc:
                    return {
                        "status": "CLOSE_SUBMITTED_FLAT_UNVERIFIED", "confirmed_flat": False,
                        "client_order_id": client_order_id,
                        "exchange_order_id": str(existing_order.get("orderId") or "") if isinstance(existing_order, dict) else None,
                        "error": f"Post-close position lookup failed: {type(exc).__name__}",
                    }
                if final_amount == 0:
                    flat = True
                    break
            if not flat:
                return {
                    "status": "CLOSE_SUBMITTED_POSITION_REMAINS", "confirmed_flat": False,
                    "client_order_id": client_order_id,
                    "exchange_order_id": str(existing_order.get("orderId") or "") if isinstance(existing_order, dict) else None,
                    "remaining_quantity": abs(final_amount),
                    "exchange_order_status": existing_order.get("status") if isinstance(existing_order, dict) else None,
                }

            cleanup = await self._cleanup_after_flat(
                symbol=symbol, algo_client_ids=list(algo_client_ids or []),
            )
            result = {
                "status": "EMERGENCY_CLOSED", "confirmed_flat": True,
                "client_order_id": client_order_id,
                "exchange_order_id": str(existing_order.get("orderId") or "") if isinstance(existing_order, dict) else None,
                "exchange_order_status": existing_order.get("status") if isinstance(existing_order, dict) else None,
                "cleanup": cleanup,
            }
            logger.critical(
                "FLOW_EMERGENCY_POSITION_CLOSED symbol=%s trade_id=%s client_order_id=%s cleanup=%s",
                symbol, identity, client_order_id, cleanup.get("status"),
            )
            return result
