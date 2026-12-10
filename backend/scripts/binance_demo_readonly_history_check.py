"""Read-only Binance Futures Demo Algo-order history connectivity check.

Only a signed GET to /fapi/v1/allAlgoOrders is performed. No order mutation
methods are called. Output is aggregate-only; credentials and raw records are
never printed.
"""
import asyncio
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

# Running a file under backend/scripts puts that directory, not backend/, on
# sys.path. Add the backend package root so "app" resolves consistently.
BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


async def main() -> None:
    if not os.getenv("BINANCE_DEMO_API_KEY") or not os.getenv("BINANCE_DEMO_API_SECRET"):
        raise RuntimeError("Required Demo credentials are missing")

    # Client reads credentials and the allowlisted Demo URL from app settings.
    client = BinanceDemoClient()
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

    valid_rows = [row for row in rows if isinstance(row, dict)]
    if len(valid_rows) != len(rows):
        raise RuntimeError("History response contains malformed records")

    statuses = Counter(str(row.get("status") or "UNKNOWN").upper() for row in valid_rows)
    types = Counter(str(row.get("type") or "UNKNOWN").upper() for row in valid_rows)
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
        # The client error contains a useful API status/message but never
        # includes the API secret or request signature. Keep output bounded.
        message = " ".join(str(exc).split())[:240]
        print(json.dumps({
            "result": "FAIL",
            "mode": "BINANCE_FUTURES_DEMO_READ_ONLY",
            "error_type": type(exc).__name__,
            "error": message,
            "raw_records_emitted": False,
            "mutating_requests": 0,
        }, sort_keys=True))
        raise SystemExit(1)
