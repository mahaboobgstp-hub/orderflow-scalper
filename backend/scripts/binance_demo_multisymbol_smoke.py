"""Controlled live smoke test for more than 20 Binance USD-M Demo books.

Uses public Demo endpoints only. No API key and no order placement.
"""
from __future__ import annotations

import asyncio
import time

import httpx

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.market_data.unified_engine import UnifiedMarketDataEngine
from app.services.imbalance_detector import OrderBookImbalanceDetector

REST_BASE = "https://demo-fapi.binance.com"
TARGET_SYMBOLS = 21
SYNC_TIMEOUT_SECONDS = 35.0


async def select_liquid_demo_symbols() -> list[str]:
    async with httpx.AsyncClient(timeout=15.0) as client:
        info_response, ticker_response = await asyncio.gather(
            client.get(f"{REST_BASE}/fapi/v1/exchangeInfo"),
            client.get(f"{REST_BASE}/fapi/v1/ticker/24hr"),
        )
        info_response.raise_for_status()
        ticker_response.raise_for_status()
        info = info_response.json()
        tickers = ticker_response.json()

    eligible = {
        row["symbol"]
        for row in info.get("symbols", [])
        if isinstance(row, dict)
        and row.get("status") == "TRADING"
        and row.get("contractType") == "PERPETUAL"
        and row.get("quoteAsset") == "USDT"
        and isinstance(row.get("symbol"), str)
    }
    volume_by_symbol = {}
    for row in tickers:
        if not isinstance(row, dict) or row.get("symbol") not in eligible:
            continue
        try:
            volume = float(row.get("quoteVolume", 0))
        except (TypeError, ValueError):
            continue
        if volume > 0:
            volume_by_symbol[row["symbol"]] = volume

    symbols = [
        symbol for symbol, _ in sorted(
            volume_by_symbol.items(), key=lambda item: item[1], reverse=True
        )
    ][:TARGET_SYMBOLS]
    if len(symbols) != TARGET_SYMBOLS:
        raise AssertionError(
            f"Demo exchange exposed only {len(symbols)} eligible USDT perpetual markets; "
            f"need {TARGET_SYMBOLS} to validate removal of the 20-symbol ceiling."
        )
    return symbols


async def run_smoke() -> None:
    symbols = await select_liquid_demo_symbols()
    engine = UnifiedMarketDataEngine(stale_after_seconds=3.0, max_levels=200)

    def publish_book(book: dict) -> None:
        symbol = str(book.get("symbol", "")).upper()
        engine.process("binance", {
            "topic": f"orderbook.{symbol}",
            "type": "snapshot",
            "data": {
                "s": symbol,
                "b": book.get("bids", []),
                "a": book.get("asks", []),
                "u": book.get("last_update_id"),
            },
        })

    feeder = MultiSymbolOrderBookFeeder(
        on_book=publish_book,
        on_trade=lambda trade: engine.process("binance", trade),
        max_symbols=None,
    )
    try:
        result = await feeder.set_symbols(symbols)
        if len(result["requested"]) != TARGET_SYMBOLS or len(result["active"]) != TARGET_SYMBOLS:
            raise AssertionError(f"Feeder truncated the 21-symbol request: {result}")

        deadline = time.monotonic() + SYNC_TIMEOUT_SECONDS
        last_status = {}
        while time.monotonic() < deadline:
            last_status = feeder.status()["symbol_status"]
            healthy = [
                symbol for symbol in symbols
                if last_status.get(symbol, {}).get("healthy")
                and last_status.get(symbol, {}).get("book_valid")
            ]
            if len(healthy) == TARGET_SYMBOLS:
                break
            await asyncio.sleep(0.5)

        if len(healthy) != TARGET_SYMBOLS:
            failed = {
                symbol: last_status.get(symbol)
                for symbol in symbols
                if symbol not in healthy
            }
            raise AssertionError(
                f"Only {len(healthy)}/{TARGET_SYMBOLS} Demo books synchronized and fresh: {failed}"
            )

        detector = OrderBookImbalanceDetector()
        for symbol in symbols:
            normalized = engine.get_book("binance", symbol)
            if not normalized:
                raise AssertionError(f"Unified engine did not publish {symbol}")
            analysis = detector.analyze(normalized, levels=20)
            if len(analysis.get("price_grouping", [])) != 10:
                raise AssertionError(f"Price grouping output incomplete for {symbol}")

        print({
            "status": "PASS",
            "mode": "BINANCE_USDM_DEMO_PUBLIC_MARKET_DATA_ONLY",
            "symbols_requested": len(result["requested"]),
            "symbols_active": len(feeder.status()["active_symbols"]),
            "symbols_synchronized_and_fresh": len(healthy),
            "price_grouping_increments_verified": list(detector.SUPPORTED_PRICE_GROUPING_INCREMENTS),
            "orders_placed": 0,
        })
    finally:
        await feeder.stop()


if __name__ == "__main__":
    asyncio.run(run_smoke())
