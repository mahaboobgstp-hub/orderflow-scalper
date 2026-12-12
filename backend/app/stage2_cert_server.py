"""Read-only live Binance Futures Demo certification for the Stage 2 market-data pipeline."""
from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder


SYMBOL_CANDIDATES = [
    "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
    "ADAUSDT", "LINKUSDT", "AVAXUSDT", "DOTUSDT", "LTCUSDT",
    "BCHUSDT", "TRXUSDT", "ETCUSDT", "FILUSDT", "APTUSDT",
    "ARBUSDT", "OPUSDT", "NEARUSDT", "ATOMUSDT", "UNIUSDT",
    "INJUSDT", "ICPUSDT", "SUIUSDT", "SEIUSDT", "TIAUSDT",
    "WIFUSDT", "PEPEUSDT", "FETUSDT", "AAVEUSDT", "MKRUSDT",
    "RUNEUSDT", "GALAUSDT", "SANDUSDT", "MANAUSDT", "CRVUSDT",
    "DYDXUSDT", "EGLDUSDT", "FTMUSDT", "XLMUSDT", "HBARUSDT",
]


async def _wait_ready(feeder: MultiSymbolOrderBookFeeder, symbols: list[str], timeout: float = 90.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        missing = []
        for symbol in symbols:
            stream = feeder.streams.get(symbol)
            if not stream or not stream.connected or not stream.synchronized or stream.last_update_id is None:
                missing.append(symbol)
        if not missing:
            return
        await asyncio.sleep(0.25)
    raise TimeoutError(f"Stage 2 readiness timed out for: {missing}")


async def _wait_ack_count(feeder: MultiSymbolOrderBookFeeder, previous_count: int, timeout: float = 20.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if feeder._subscription_ack_count > previous_count:
            return feeder._subscription_ack_count
        await asyncio.sleep(0.1)
    raise TimeoutError("Timed out waiting for acknowledged WebSocket subscription control")


async def run_stage2_certification() -> dict:
    books_received = 0
    trades_received = 0

    def on_book(_book):
        nonlocal books_received
        books_received += 1

    def on_trade(_trade):
        nonlocal trades_received
        trades_received += 1

    feeder = MultiSymbolOrderBookFeeder(
        on_book=on_book,
        on_trade=on_trade,
        max_symbols=4,
        max_concurrent_handshakes=2,
    )
    started = time.monotonic()
    primary = "BTCUSDT"
    primary_group = feeder._group_for_symbol(primary)
    secondary = next(
        (symbol for symbol in SYMBOL_CANDIDATES
         if feeder._group_for_symbol(symbol) == primary_group),
        None,
    )
    if not secondary:
        raise AssertionError("Could not select a second Demo contract in the same socket group")

    try:
        # First symbol exercises URL-based bootstrap and REST/depth bridge.
        await feeder.set_symbols([primary])
        await _wait_ready(feeder, [primary])
        first = feeder.streams[primary]
        if first.snapshot_count < 1 or first.depth_events_received < 1:
            raise AssertionError("Initial snapshot/depth synchronization evidence is incomplete")

        # Add a second symbol to the existing socket: this must use acknowledged
        # SUBSCRIBE, then its own snapshot and sequence-verified readiness barrier.
        ack_before_add = feeder._subscription_ack_count
        await feeder.set_symbols([primary, secondary])
        await _wait_ready(feeder, [primary, secondary])
        ack_after_add = feeder._subscription_ack_count
        if ack_after_add <= ack_before_add:
            raise AssertionError("Dynamic SUBSCRIBE was not acknowledged")
        added = feeder.streams[secondary]
        if added.snapshot_count < 1 or added.depth_events_received < 1:
            raise AssertionError("Dynamically added symbol did not complete snapshot/depth synchronization")

        # Remove the added symbol and verify the active registry is updated.
        await feeder.set_symbols([primary])
        if secondary in feeder.streams or secondary in feeder.status()["active_symbols"]:
            raise AssertionError("Dynamic UNSUBSCRIBE did not remove the retired symbol")
        ack_after_remove = await _wait_ack_count(feeder, ack_after_add)

        # Re-add it; it must receive a fresh snapshot and a new readiness event.
        await feeder.set_symbols([primary, secondary])
        await _wait_ready(feeder, [primary, secondary])
        ack_after_readd = await _wait_ack_count(feeder, ack_after_remove)

        # Force a controlled shared-socket interruption. The group must immediately
        # clear readiness, then set_symbols with unchanged membership must restart it.
        group_id = primary_group
        group_members = sorted(feeder._group_symbols[group_id])
        bootstrap_symbol = group_members[0]
        bootstrap_stream = feeder.streams[bootstrap_symbol]
        prior_connections = bootstrap_stream.successful_connection_count
        prior_snapshots = {
            symbol: feeder.streams[symbol].snapshot_count
            for symbol in group_members
        }
        group_task = feeder._group_tasks[group_id]
        group_task.cancel()
        await asyncio.gather(group_task, return_exceptions=True)
        if any(feeder.streams[symbol].connected or feeder.streams[symbol].synchronized for symbol in group_members):
            raise AssertionError("Readiness remained true after forced shared-socket interruption")

        await feeder.set_symbols([primary, secondary])
        await _wait_ready(feeder, [primary, secondary])
        if bootstrap_stream.successful_connection_count <= prior_connections:
            raise AssertionError("Shared socket did not establish a new connection after interruption")
        for symbol in group_members:
            stream = feeder.streams[symbol]
            if stream.snapshot_count <= prior_snapshots[symbol]:
                raise AssertionError(f"{symbol} did not acquire a replacement REST snapshot")
            if not stream.synchronized or not stream.connected:
                raise AssertionError(f"{symbol} did not recover synchronized readiness")

        status = feeder.status()
        symbol_status = status["symbol_status"]
        for symbol in [primary, secondary]:
            item = symbol_status[symbol]
            if not item["healthy"] or not item["book_valid"]:
                raise AssertionError(f"{symbol} recovered with an unhealthy or invalid book: {item}")
            if item["depth_events_received"] < 1:
                raise AssertionError(f"{symbol} has no incremental depth evidence")

        queue = status["depth_queue_diagnostics"]
        if queue["overflow_count"] != 0:
            raise AssertionError(f"Depth queue overflow occurred: {queue}")
        if status["subscription_errors"] or status["subscription_ack_timeouts"]:
            raise AssertionError("Subscription control reported errors or acknowledgement timeouts")
        if status["subscription_acknowledgements"] < 3:
            raise AssertionError("Insufficient acknowledged dynamic subscription operations")
        if books_received < 2:
            raise AssertionError("Synchronized books were not published to the Stage 3 handoff")
        duration = round(time.monotonic() - started, 3)

        return {
            "certification": "STAGE2_LIVE_DEMO_MARKET_DATA",
            "result": "PASS",
            "exchange": "BINANCE_FUTURES_DEMO",
            "mode": "READ_ONLY_NO_ORDERS_NO_PRIVATE_CREDENTIALS",
            "symbols_tested": [primary, secondary],
            "same_shared_socket_group": True,
            "initial_snapshot_and_sequence_bridge": "PASS",
            "incremental_depth_updates": "PASS",
            "dynamic_subscribe_acknowledgement": "PASS",
            "dynamic_unsubscribe_acknowledgement": "PASS",
            "dynamic_resubscribe_and_fresh_snapshot": "PASS",
            "forced_disconnect_clears_readiness": "PASS",
            "shared_socket_reconnect_and_resnapshot": "PASS",
            "per_symbol_readiness_after_recovery": "PASS",
            "stage3_book_handoff": "PASS",
            "book_updates_published": books_received,
            "trade_events_received": trades_received,
            "subscription_acknowledgements": status["subscription_acknowledgements"],
            "subscription_errors": status["subscription_errors"],
            "subscription_ack_timeouts": status["subscription_ack_timeouts"],
            "depth_queue_overflows": queue["overflow_count"],
            "depth_queue_max_depth": queue["max_queue_depth"],
            "symbol_status": {
                symbol: {
                    "last_update_id": symbol_status[symbol]["last_update_id"],
                    "snapshot_count": symbol_status[symbol]["snapshot_count"],
                    "depth_events_received": symbol_status[symbol]["depth_events_received"],
                    "reconnect_count": symbol_status[symbol]["reconnect_count"],
                    "recovery_count": symbol_status[symbol]["recovery_count"],
                    "healthy": symbol_status[symbol]["healthy"],
                    "book_valid": symbol_status[symbol]["book_valid"],
                }
                for symbol in [primary, secondary]
            },
            "duration_seconds": duration,
        }
    finally:
        await feeder.stop()


async def _certification_worker(app: FastAPI):
    try:
        app.state.stage2_result = await run_stage2_certification()
    except Exception as exc:
        app.state.stage2_result = {
            "certification": "STAGE2_LIVE_DEMO_MARKET_DATA",
            "result": "FAILED",
            "error_type": type(exc).__name__,
            "error": str(exc)[:400],
        }


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(_certification_worker(app))
    app.state.certification_task = task
    yield
    if not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="OrderFlow Stage 2 Live Demo Certification", lifespan=lifespan)


@app.get("/health")
async def health():
    result = getattr(app.state, "stage2_result", None)
    return {"status": "READY" if result else "RUNNING"}


@app.get("/result")
async def result():
    return getattr(app.state, "stage2_result", {"result": "RUNNING"})
