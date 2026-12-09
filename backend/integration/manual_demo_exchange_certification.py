from __future__ import annotations

import asyncio
import json
import os
import time
from decimal import Decimal, ROUND_CEILING

from app.config import settings
from app.execution.binance_demo_client import BinanceDemoClient
from app.execution.order_service import DemoOrderService
from app.execution.risk_ledger import SQLiteRiskLedger


DEMO_BASE_URL = "https://demo-fapi.binance.com"
CANDIDATE_SYMBOLS = ("ETHUSDT", "BNBUSDT", "SOLUSDT", "BTCUSDT", "XRPUSDT")
TARGET_NOTIONAL = Decimal("15")
MAX_TEST_QUANTITY = Decimal("1")


def _symbol_filters(info: dict, symbol: str) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    row = next((item for item in info.get("symbols", []) if item.get("symbol") == symbol), None)
    if not row or row.get("status") != "TRADING" or row.get("quoteAsset") != "USDT":
        raise RuntimeError(f"{symbol} is not an active USDT contract.")
    filters = {item.get("filterType"): item for item in row.get("filters", [])}
    lot = filters.get("MARKET_LOT_SIZE") or filters.get("LOT_SIZE")
    if not lot:
        raise RuntimeError(f"{symbol} has no market lot-size filter.")
    step = Decimal(str(lot["stepSize"]))
    min_qty = Decimal(str(lot["minQty"]))
    max_qty = Decimal(str(lot["maxQty"]))
    notional_filter = filters.get("MIN_NOTIONAL") or filters.get("NOTIONAL") or {}
    min_notional = Decimal(str(notional_filter.get("notional") or notional_filter.get("minNotional") or "5"))
    if step <= 0 or min_qty <= 0 or max_qty <= 0:
        raise RuntimeError(f"{symbol} has invalid quantity filters.")
    return step, min_qty, max_qty, min_notional


async def choose_flat_symbol(client: BinanceDemoClient) -> tuple[str, Decimal, Decimal]:
    info = await client.get_exchange_info()
    for symbol in CANDIDATE_SYMBOLS:
        try:
            positions = await client.get_position_risk(symbol=symbol)
            if len(positions) != 1:
                continue
            position_amount = Decimal(str(positions[0].get("positionAmt", "0")))
            if position_amount != 0:
                continue
            if await client.get_open_orders(symbol=symbol):
                continue
            price_data = await client.get_symbol_price(symbol)
            price = Decimal(str(price_data.get("price", "0")))
            if price <= 0:
                continue
            step, min_qty, max_qty, min_notional = _symbol_filters(info, symbol)
            target = max(TARGET_NOTIONAL, min_notional * Decimal("1.25"))
            quantity = (target / price / step).to_integral_value(rounding=ROUND_CEILING) * step
            quantity = max(quantity, min_qty)
            if quantity > max_qty or quantity > MAX_TEST_QUANTITY or quantity * price < min_notional:
                continue
            return symbol, quantity, price
        except Exception as exc:
            print(f"SKIP {symbol}: {type(exc).__name__}: {str(exc)[:180]}")
    raise RuntimeError("No flat, order-free USDT symbol met the small Demo test notional and quantity filters.")


async def main() -> None:
    if not settings.binance_api_key or not settings.binance_api_secret:
        raise RuntimeError("GitHub secrets BINANCE_DEMO_API_KEY and BINANCE_DEMO_API_SECRET are required.")
    if settings.binance_base_url != DEMO_BASE_URL:
        raise RuntimeError("Refusing exchange certification unless the endpoint is exactly Binance Futures Demo.")
    client = BinanceDemoClient()
    client._require_credentials()
    position_mode = await client.get_position_mode()
    if position_mode.get("dualSidePosition") is not False:
        raise RuntimeError("Demo exchange must be in one-way position mode for aggregate closePosition exits.")

    symbol, quantity, reference_price = await choose_flat_symbol(client)
    run_id = os.getenv("GITHUB_RUN_ID", str(int(time.time())))
    attempt = os.getenv("GITHUB_RUN_ATTEMPT", "1")
    key = f"manualdemo_{run_id}_{attempt}"
    entry_client_id = f"mdci_{run_id}_{attempt}"
    close_client_id = f"mdcl_{run_id}_{attempt}"
    stop_client_id = f"{entry_client_id[:28]}_STOP"
    take_client_id = f"{entry_client_id[:28]}_TAKE"
    ledger = SQLiteRiskLedger(f"/tmp/manual-demo-exchange-{run_id}-{attempt}.sqlite3")
    ledger.set_kill_switch(False, "ISOLATED_BINANCE_DEMO_CERTIFICATION")
    service = DemoOrderService(client=client, risk_ledger=ledger)

    execution_result = None
    verification_result = None
    close_result = None
    primary_error = None
    try:
        execution_result = await service.execute_protected_demo_order(
            idempotency_key=key,
            client_order_id=entry_client_id,
            symbol=symbol,
            side="BUY",
            quantity=float(quantity),
            entry_price=float(reference_price),
            stop_loss_price=float(reference_price * Decimal("0.99")),
            take_profit_price=float(reference_price * Decimal("1.02")),
            stop_loss_pct=1.0,
            take_profit_pct=2.0,
            leverage=1,
            equity=10000.0,
            max_slippage_pct=0.5,
            execution_mode="MANUAL_DEMO",
        )
        if execution_result.get("status") != "PROTECTED" or execution_result.get("protection_verified") is not True:
            raise RuntimeError(f"Entry did not reach independently verified protected state: {execution_result}")
        verification_result = await service.verify_manual_aggregate_protection(key)
        if verification_result.get("status") != "EXCHANGE_VERIFIED":
            raise RuntimeError(f"Independent Binance Demo SL/TP verification failed: {verification_result}")
        exits = verification_result.get("exits", [])
        if {item.get("role") for item in exits} != {"STOP_LOSS", "TAKE_PROFIT"}:
            raise RuntimeError("Binance Demo did not return exactly one verified stop-loss and take-profit.")
        if not all(item.get("close_position") is True for item in exits):
            raise RuntimeError("Both aggregate exits must be verified closePosition orders.")

        close_result = await service.close_protected_demo_position(
            key,
            close_client_order_id=close_client_id,
            now_ms=int(time.time() * 1000),
        )
        if close_result.get("status") != "CLOSED":
            raise RuntimeError(f"Manual Demo aggregate close was not certified: {close_result}")

        positions = await client.get_position_risk(symbol=symbol)
        amount = Decimal(str(positions[0].get("positionAmt", "0"))) if positions else Decimal("0")
        if amount != 0:
            raise RuntimeError(f"Binance Demo position is not flat after the certified close: {amount}")
        remaining_orders = await client.get_open_orders(symbol=symbol)
        remaining_test_orders = [
            item for item in remaining_orders
            if str(item.get("clientOrderId") or item.get("clientAlgoId") or "") in {stop_client_id, take_client_id}
        ]
        if remaining_test_orders:
            raise RuntimeError(f"Test protective orders remain open after close: {remaining_test_orders}")

        print(json.dumps({
            "status": "PASS",
            "environment": "BINANCE_FUTURES_DEMO",
            "symbol": symbol,
            "quantity": str(quantity),
            "reference_price": str(reference_price),
            "entry": execution_result,
            "exchange_protection_verification": verification_result,
            "aggregate_close": close_result,
            "final_position_amount": str(amount),
            "remaining_test_orders": remaining_test_orders,
        }, default=str))
    except Exception as exc:
        primary_error = exc
        raise
    finally:
        # Best-effort Demo-only cleanup if a failure occurred after the entry fill.
        try:
            positions = await client.get_position_risk(symbol=symbol)
            amount = Decimal(str(positions[0].get("positionAmt", "0"))) if positions else Decimal("0")
            if amount != 0:
                position_side = "LONG" if amount > 0 else "SHORT"
                close_side = "SELL" if amount > 0 else "BUY"
                await client.close_position_market_order(
                    symbol=symbol,
                    position_side=position_side,
                    side=close_side,
                    quantity=float(abs(amount)),
                    client_order_id=f"mdcu_{run_id}_{attempt}",
                )
            for order in await client.get_open_orders(symbol=symbol):
                client_order_id = str(order.get("clientOrderId") or order.get("clientAlgoId") or "")
                if client_order_id in {stop_client_id, take_client_id}:
                    await client.cancel_order(symbol=symbol, client_order_id=client_order_id)
            final_positions = await client.get_position_risk(symbol=symbol)
            final_amount = Decimal(str(final_positions[0].get("positionAmt", "0"))) if final_positions else Decimal("0")
            if final_amount != 0:
                raise RuntimeError(f"Demo cleanup could not flatten {symbol}; remaining amount={final_amount}")
        except Exception as cleanup_error:
            if primary_error is None:
                raise
            print(f"DEMO CLEANUP WARNING: {type(cleanup_error).__name__}: {cleanup_error}")


if __name__ == "__main__":
    asyncio.run(main())
