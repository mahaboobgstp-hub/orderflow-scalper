"""Read-only Binance Futures Demo Algo-order history connectivity check.

This script performs exactly one signed GET request via get_all_algo_orders.
It does not place, modify, or cancel orders and never prints credentials or raw
exchange order records.
"""
import asyncio
import json
import os
import time
from collections import Counter

from app.execution.binance_demo_client import BinanceDemoClient


async def main() -> None:
    if not os.getenv("BINANCE_DEMO_API_KEY") or not os.getenv("BINANCE_DEMO_API_SECRET"):
        raise RuntimeError("Required Demo credentials are missing")

    client = BinanceDemoClient("https://demo-fapi.binance.com")
    end_ms = int(time.time() * 1000)
    start_ms = end_ms - 7 * 24 * 60 * 60 * 1000
    rows = await client.get_all_algo_orders(
        symbol="ARIAUSDT",
        start_time_ms=start_ms,
        end_time_ms=end_ms,
        limit=1000,
    )
    if not isinstance(rows, list) or len(rows) >= 1000:
        raise RuntimeError("History response is invalid or potentially truncated")

    statuses = Counter(
        str(row.get("status") or "UNKNOWN").upper()
        for row in rows
        if isinstance(row, dict)
    )
    types = Counter(
        str(row.get("type") or "UNKNOWN").upper()
        for row in rows
        if isinstance(row, dict)
    )
    print(json.dumps({
        "result": "PASS",
        "mode": "BINANCE_FUTURES_DEMO_READ_ONLY",
        "endpoint": "GET /fapi/v1/allAlgoOrders",
        "symbol": "ARIAUSDT",
        "window_days": 7,
        "history_count": len(rows),
        "status_counts": dict(statuses),
        "type_counts": dict(types),
        "raw_records_emitted": False,
        "mutating_requests": 0,
    }, sort_keys=True))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        # Avoid emitting request details, credentials, signatures, or raw data.
        print(json.dumps({
            "result": "FAIL",
            "mode": "BINANCE_FUTURES_DEMO_READ_ONLY",
            "error_type": type(exc).__name__,
            "raw_error_emitted": False,
            "mutating_requests": 0,
        }, sort_keys=True))
        raise SystemExit(1)
