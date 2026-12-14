"""Dedicated private service entrypoint for Momentum Survival research.

Deploy this as a separate Render private service, not inside the trading API
container. Its CPU and memory limits are therefore independent of order routing.
"""
from __future__ import annotations

import os
import secrets
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Header, HTTPException

from app.database.supabase_client import database
from app.database.repository import repository
from app.execution.binance_demo_client import BinanceDemoClient
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.momentum_survival_standalone import StandaloneMomentumSurvivalService

logger = logging.getLogger("momentum-survival-worker")
WORKER_TOKEN = os.getenv("MOMENTUM_SURVIVAL_WORKER_TOKEN", "")


def _authenticate(token: str | None):
    if not WORKER_TOKEN or not token or not secrets.compare_digest(token, WORKER_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid or missing Momentum Survival worker token.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    if len(WORKER_TOKEN) < 32:
        raise RuntimeError("MOMENTUM_SURVIVAL_WORKER_TOKEN_MUST_BE_AT_LEAST_32_CHARACTERS")
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    service = StandaloneMomentumSurvivalService(repository=repository, max_symbols=800)
    feeder = MultiSymbolOrderBookFeeder(
        on_book=service.ingest_book,
        on_trade=service.ingest_trade,
        max_symbols=800,
    )
    app.state.momentum_survival_service = service
    app.state.market_data_feeder = feeder
    app.state.exchange_client = client
    try:
        await database.start()
        exchange_info = await client.get_exchange_info()
        symbols = sorted({
            str(item.get("symbol") or "").upper()
            for item in exchange_info.get("symbols", [])
            if isinstance(item, dict)
            and item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
            and str(item.get("symbol") or "").upper().endswith("USDT")
        })
        if not symbols:
            raise RuntimeError("BINANCE_DEMO_USDT_PERPETUAL_UNIVERSE_EMPTY")
        if len(symbols) > 800:
            raise RuntimeError(f"RESEARCH_UNIVERSE_EXCEEDS_CONFIGURED_CAP:{len(symbols)}")
        await service.start()
        await feeder.start(symbols)
        logger.info("MOMENTUM_SURVIVAL_WORKER_STARTED symbols=%d", len(symbols))
        yield
    finally:
        try:
            await feeder.stop()
        except Exception:
            logger.exception("Momentum Survival feeder shutdown failed")
        try:
            await service.stop()
        except Exception:
            logger.exception("Momentum Survival service shutdown failed")
        try:
            await client.aclose()
        except Exception:
            logger.exception("Momentum Survival exchange client shutdown failed")


app = FastAPI(title="OrderFlow Momentum Survival Worker", lifespan=lifespan)


def _worker_status():
    service_status = app.state.momentum_survival_service.status()
    feed_status = app.state.market_data_feeder.status()
    readiness = feed_status.get("bootstrap_readiness", {})
    return {
        **service_status,
        "market_data": {
            "mode": feed_status.get("mode"),
            "requested_symbols": readiness.get("requested_symbols", 0),
            "synchronized_symbols": readiness.get("synchronized_symbols", 0),
            "fresh_symbols": readiness.get("fresh_symbols", 0),
            "all_symbols_synchronized": readiness.get("all_symbols_synchronized", False),
            "all_symbols_fresh": readiness.get("all_symbols_fresh", False),
            "websocket_group_count": feed_status.get("websocket_group_count", 0),
            "subscription_errors": feed_status.get("subscription_errors", 0),
            "depth_queue_overflows": feed_status.get("depth_queue_diagnostics", {}).get("overflow_count", 0),
        },
    }


@app.get("/health")
async def health():
    service = getattr(app.state, "momentum_survival_service", None)
    feeder = getattr(app.state, "market_data_feeder", None)
    if service is None or feeder is None:
        return {"status": "STARTING", "worker": "momentum_survival"}
    status = _worker_status()
    ready = (
        status.get("worker_running") is True
        and status.get("persistence_worker_running") is True
        and status.get("market_data", {}).get("requested_symbols", 0) > 0
    )
    return {
        "status": "HEALTHY" if ready else "DEGRADED",
        "worker": "momentum_survival",
        "research": status,
    }


@app.get("/api/momentum-survival/status")
async def momentum_survival_status(x_momentum_worker_token: str | None = Header(default=None)):
    _authenticate(x_momentum_worker_token)
    return _worker_status()


@app.post("/api/momentum-survival/assess")
async def momentum_survival_assess(
    payload: dict[str, Any],
    x_momentum_worker_token: str | None = Header(default=None),
):
    _authenticate(x_momentum_worker_token)
    symbol = str(payload.get("symbol") or "").upper()
    side = str(payload.get("side") or "").upper()
    if not symbol or not symbol.isalnum() or not symbol.endswith("USDT") or side not in {"BUY", "SELL"}:
        raise HTTPException(status_code=422, detail="A valid USDT symbol and BUY/SELL side are required.")
    tp = payload.get("take_profit_pct")
    sl = payload.get("stop_loss_pct")
    if (tp is None) != (sl is None):
        raise HTTPException(status_code=422, detail="Take-profit and stop-loss percentages must be supplied together.")
    return await app.state.momentum_survival_service.assess(
        symbol, side, tp, sl,
        payload.get("fee_round_trip_pct"),
        payload.get("slippage_round_trip_pct"),
        payload.get("funding_cost_pct"),
    )
