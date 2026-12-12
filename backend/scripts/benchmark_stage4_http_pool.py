"""Read-only Binance Futures Demo REST transport latency comparison.

Compares a new HTTPX client per request with one reused keep-alive client.
Only the public server-time endpoint is called: no credentials, account reads,
order endpoints, or order mutations are used. Optional HTTP mode exposes only
the benchmark JSON and a health response for an isolated temporary runner.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import statistics
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

BASE_URL = "https://demo-fapi.binance.com/fapi/v1/time"


def percentile(values: list[float], percentile_value: float) -> float:
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(percentile_value * len(ordered)) - 1))
    return ordered[index]


async def request_once(client: httpx.AsyncClient) -> float:
    started = time.perf_counter()
    response = await client.get(BASE_URL)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("serverTime"), int):
        raise RuntimeError("Binance Demo server-time response was not valid.")
    return (time.perf_counter() - started) * 1000


async def measure_fresh_client(request_count: int) -> list[float]:
    samples = []
    for _ in range(request_count):
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(12.0, connect=8.0),
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=0),
        ) as client:
            samples.append(await request_once(client))
    return samples


async def measure_reused_client(request_count: int) -> list[float]:
    limits = httpx.Limits(
        max_connections=4,
        max_keepalive_connections=2,
        keepalive_expiry=30.0,
    )
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(12.0, connect=8.0),
        limits=limits,
    ) as client:
        await request_once(client)  # warm-up is excluded from the samples
        return [await request_once(client) for _ in range(request_count)]


async def run_benchmark(request_count: int) -> dict:
    try:
        fresh_samples = await measure_fresh_client(request_count)
        pooled_samples = await measure_reused_client(request_count)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 451:
            return {
                "status": "SKIPPED_REGION_RESTRICTED",
                "mode": "BINANCE_FUTURES_DEMO_PUBLIC_READ_ONLY",
                "endpoint": "/fapi/v1/time",
                "http_status": 451,
                "credentials_used": False,
                "orders_submitted": 0,
                "note": "The runner region is not permitted by Binance Demo. No latency result is claimed.",
            }
        raise

    fresh_median = statistics.median(fresh_samples)
    pooled_median = statistics.median(pooled_samples)
    return {
        "status": "MEASURED",
        "mode": "BINANCE_FUTURES_DEMO_PUBLIC_READ_ONLY",
        "endpoint": "/fapi/v1/time",
        "credentials_used": False,
        "orders_submitted": 0,
        "requests_per_mode": request_count,
        "fresh_client_ms": {
            "p50": round(fresh_median, 2),
            "p95": round(percentile(fresh_samples, 0.95), 2),
            "samples": [round(value, 2) for value in fresh_samples],
        },
        "reused_keepalive_client_ms": {
            "p50": round(pooled_median, 2),
            "p95": round(percentile(pooled_samples, 0.95), 2),
            "samples": [round(value, 2) for value in pooled_samples],
        },
        "median_change_percent": round(
            ((pooled_median - fresh_median) / fresh_median) * 100, 2
        ) if fresh_median else None,
        "interpretation": (
            "Transport-only comparison, not a full order-lifecycle benchmark. "
            "The measured direction and spread must be interpreted with network variance."
        ),
    }


def serve_result(result: dict, port: int) -> None:
    payload = json.dumps(result, sort_keys=True).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in {"/result", "/health"}:
                self.send_error(404)
                return
            body = b'{"status":"ok"}' if self.path == "/health" else payload
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            return

    HTTPServer(("0.0.0.0", port), Handler).serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--requests", type=int, default=12)
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--port", type=int, default=int(os.getenv("PORT", "8000")))
    args = parser.parse_args()
    if not 5 <= args.requests <= 30:
        raise SystemExit("--requests must be between 5 and 30")

    result = asyncio.run(run_benchmark(args.requests))
    print("STAGE4_TRANSPORT_BENCHMARK=" + json.dumps(result, sort_keys=True), flush=True)
    if args.serve:
        serve_result(result, args.port)


if __name__ == "__main__":
    main()
