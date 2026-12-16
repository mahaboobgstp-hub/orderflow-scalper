"""Independent order-book pressure scalper research/runtime.

This module is isolated from the nine-layer engine. It observes a maximum of ten
Binance USD-M Futures Demo symbols, combining synchronized depth with aggTrade
aggressor flow. Order execution is deliberately fail-closed until the dedicated
strategy risk/protection coordinator is certified.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Any

import httpx
from fastapi import APIRouter, Header, HTTPException
from app.services.operator_control import _auth as control_auth
from pydantic import BaseModel, Field

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder

router = APIRouter(prefix="/api/pressure-scalper", tags=["pressure-scalper"])
DEMO_REST = "https://demo-fapi.binance.com"


def calculate_book_imbalance(bids: list, asks: list, levels: int = 10) -> dict[str, float]:
    """Quote-notional imbalance from synchronized resting depth, not trade flow."""
    bid_quote = sum(float(row[0]) * float(row[1]) for row in bids[:levels])
    ask_quote = sum(float(row[0]) * float(row[1]) for row in asks[:levels])
    total = bid_quote + ask_quote
    return {
        "bid_quote": bid_quote,
        "ask_quote": ask_quote,
        "bid_share": bid_quote / total if total else 0.5,
        "ask_share": ask_quote / total if total else 0.5,
        "imbalance": (bid_quote - ask_quote) / total if total else 0.0,
    }


def trade_delta(trades: list[dict[str, Any]]) -> dict[str, float]:
    """Signed quote-volume delta; m=true means buyer was maker, hence seller taker."""
    buy_quote = 0.0
    sell_quote = 0.0
    for trade in trades:
        try:
            quote = float(trade["p"]) * float(trade["q"])
            if quote <= 0:
                continue
            if trade.get("m") is True:
                sell_quote += quote
            else:
                buy_quote += quote
        except (KeyError, TypeError, ValueError):
            continue
    total = buy_quote + sell_quote
    return {
        "buy_quote": buy_quote,
        "sell_quote": sell_quote,
        "delta_quote": buy_quote - sell_quote,
        "delta_ratio": (buy_quote - sell_quote) / total if total else 0.0,
        "total_quote": total,
    }


class PressureSettings(BaseModel):
    max_symbols: int = Field(default=10, ge=1, le=10)
    depth_levels: int = Field(default=10, ge=1, le=50)
    imbalance_threshold: float = Field(default=0.20, gt=0, lt=1)
    delta_threshold: float = Field(default=0.20, gt=0, lt=1)
    min_trade_quote_usdt: float = Field(default=1000, ge=0)
    min_24h_quote_volume_usdt: float = Field(default=5000000, ge=0)
    persistence_samples: int = Field(default=3, ge=1, le=20)
    persistence_seconds: float = Field(default=0.5, ge=0.1, le=3.0)
    sample_window_seconds: float = Field(default=3.0, ge=0.5, le=15)
    take_profit_roi_pct: float | None = Field(default=None, gt=0, le=100)
    stop_loss_roi_pct: float | None = Field(default=None, gt=0, le=100)
    trailing_activation_roi_pct: float | None = Field(default=None, gt=0, le=100)
    trailing_stop_roi_pct: float | None = Field(default=None, gt=0, le=100)




def evaluate_position_exit(
    position_side: str,
    current_roi_pct: float,
    peak_roi_pct: float,
    pressure_side: str,
    pressure_confirmed: bool,
    settings: PressureSettings,
) -> dict[str, Any]:
    """Evaluate strategy exits in leveraged-position ROI units.

    The caller must supply exchange-authoritative position ROI and confirmed
    pressure state. This function decides only; it never submits an order.
    """
    side = str(position_side or "").upper()
    pressure = str(pressure_side or "").upper()
    if side not in {"BUY", "SELL"}:
        return {"exit": False, "reason": "INVALID_POSITION_SIDE", "peak_roi_pct": peak_roi_pct}
    current = float(current_roi_pct)
    peak = max(float(peak_roi_pct), current)
    if settings.stop_loss_roi_pct is not None and current <= -settings.stop_loss_roi_pct:
        return {"exit": True, "reason": "STOP_LOSS", "peak_roi_pct": peak}
    if settings.take_profit_roi_pct is not None and current >= settings.take_profit_roi_pct:
        return {"exit": True, "reason": "TAKE_PROFIT", "peak_roi_pct": peak}
    activation = settings.trailing_activation_roi_pct
    distance = settings.trailing_stop_roi_pct
    if activation is not None and distance is not None and peak >= activation and current <= peak - distance:
        return {"exit": True, "reason": "TRAILING_STOP", "peak_roi_pct": peak}
    opposite = "SELL" if side == "BUY" else "BUY"
    if pressure_confirmed and pressure == opposite:
        return {"exit": True, "reason": "CONFIRMED_PRESSURE_REVERSAL", "peak_roi_pct": peak}
    return {"exit": False, "reason": "HOLD", "peak_roi_pct": peak}

class PressureScalperService:
    def __init__(self):
        self.settings = PressureSettings()
        self.books: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, deque] = {}
        self.signals: dict[str, dict[str, Any]] = {}
        self.persistence: dict[str, deque] = {}
        self.pressure_since_ms: dict[str, int] = {}
        self.symbols: list[str] = []
        self.running = False
        self.last_scan_at_ms: int | None = None
        self.last_error: str | None = None
        self.feeder: MultiSymbolOrderBookFeeder | None = None
        self._lock = asyncio.Lock()

    def _on_book(self, book: dict[str, Any]) -> None:
        symbol = str(book.get("symbol", "")).upper()
        if symbol:
            self.books[symbol] = book
            self._evaluate_symbol(symbol, int(book.get("received_at_ms") or time.time() * 1000))

    def _on_trade(self, trade: dict[str, Any]) -> None:
        symbol = str(trade.get("s", "")).upper()
        if not symbol:
            return
        bucket = self.trades.setdefault(symbol, deque(maxlen=5000))
        try:
            bucket.append({
                "p": float(trade["p"]), "q": float(trade["q"]),
                "m": trade.get("m") is True,
                "time_ms": int(trade.get("T") or trade.get("E") or time.time() * 1000),
            })
        except (KeyError, TypeError, ValueError):
            return
        self._evaluate_symbol(symbol, int(time.time() * 1000))

    async def discover_symbols(self) -> list[str]:
        async with httpx.AsyncClient(timeout=12) as client:
            info_response, ticker_response = await asyncio.gather(
                client.get(f"{DEMO_REST}/fapi/v1/exchangeInfo"),
                client.get(f"{DEMO_REST}/fapi/v1/ticker/24hr"),
            )
            info_response.raise_for_status()
            ticker_response.raise_for_status()
            info = info_response.json()
            tickers = ticker_response.json()
        tradable = {
            item["symbol"] for item in info.get("symbols", [])
            if item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
        }
        eligible = []
        for row in tickers:
            symbol = str(row.get("symbol", ""))
            if symbol not in tradable:
                continue
            try:
                change = float(row.get("priceChangePercent"))
                quote_volume = float(row.get("quoteVolume"))
                if quote_volume >= self.settings.min_24h_quote_volume_usdt:
                    eligible.append((symbol, change))
            except (TypeError, ValueError):
                continue
        gainers = [symbol for symbol, _ in sorted(eligible, key=lambda item: item[1], reverse=True)[:5]]
        losers = [symbol for symbol, _ in sorted(eligible, key=lambda item: item[1])[:5]]
        # Deduplicate while preserving rank; if overlap exists, fill from the next
        # ranked symbols so the final watchlist never exceeds ten.
        selected = list(dict.fromkeys(gainers + losers))
        return selected[: self.settings.max_symbols]

    def _evaluate_symbol(self, symbol: str, now_ms: int) -> dict[str, Any]:
        self.last_scan_at_ms = now_ms
        book = self.books.get(symbol)
        if not book:
            return {"symbol": symbol, "status": "WAITING_FOR_SYNCHRONIZED_BOOK", "side": "NONE"}
        age = now_ms - int(book.get("received_at_ms") or 0)
        if age < 0 or age > 1000:
            return {"symbol": symbol, "status": "STALE_BOOK", "book_age_ms": age, "side": "NONE"}
        depth = calculate_book_imbalance(book.get("bids", []), book.get("asks", []), self.settings.depth_levels)
        bucket = self.trades.setdefault(symbol, deque(maxlen=5000))
        cutoff = now_ms - int(self.settings.sample_window_seconds * 1000)
        while bucket and bucket[0]["time_ms"] < cutoff:
            bucket.popleft()
        flow = trade_delta(list(bucket))
        side = "NONE"
        if depth["imbalance"] >= self.settings.imbalance_threshold and flow["delta_ratio"] >= self.settings.delta_threshold and flow["total_quote"] >= self.settings.min_trade_quote_usdt:
            side = "BUY"
        elif depth["imbalance"] <= -self.settings.imbalance_threshold and flow["delta_ratio"] <= -self.settings.delta_threshold and flow["total_quote"] >= self.settings.min_trade_quote_usdt:
            side = "SELL"
        history = self.persistence.setdefault(symbol, deque(maxlen=20))
        previous_side = history[-1] if history else None
        history.append(side)
        if side == "NONE":
            self.pressure_since_ms.pop(symbol, None)
        elif side != previous_side:
            self.pressure_since_ms[symbol] = now_ms
        pressure_duration_ms = now_ms - self.pressure_since_ms.get(symbol, now_ms) if side != "NONE" else 0
        confirmed = side != "NONE" and len(history) >= self.settings.persistence_samples and all(
            item == side for item in list(history)[-self.settings.persistence_samples:]
        ) and pressure_duration_ms >= int(self.settings.persistence_seconds * 1000)
        result = {
            "symbol": symbol, "side": side, "confirmed": confirmed,
            "status": "PRESSURE_CONFIRMED" if confirmed else ("PRESSURE_BUILDING" if side != "NONE" else "NO_CONFIRMED_PRESSURE"),
            "book_age_ms": age, "pressure_duration_ms": pressure_duration_ms, "book_imbalance": depth["imbalance"],
            "bid_quote": depth["bid_quote"], "ask_quote": depth["ask_quote"],
            "aggressive_buy_quote": flow["buy_quote"], "aggressive_sell_quote": flow["sell_quote"],
            "trade_delta_quote": flow["delta_quote"], "trade_delta_ratio": flow["delta_ratio"],
            "trade_quote_volume": flow["total_quote"], "observed_at_ms": now_ms,
        }
        self.signals[symbol] = result
        return result

    async def start(self) -> dict[str, Any]:
        async with self._lock:
            if self.running:
                return self.status()
            symbols = await self.discover_symbols()
            if not symbols:
                raise RuntimeError("NO_ELIGIBLE_USDT_PERPETUAL_SYMBOLS")
            self.feeder = MultiSymbolOrderBookFeeder(
                on_book=self._on_book, on_trade=self._on_trade, max_symbols=10,
                max_concurrent_handshakes=4,
            )
            await self.feeder.start(symbols)
            self.symbols = symbols
            self.last_scan_at_ms = int(time.time() * 1000)
            self.running = True
            self.last_error = None
            return self.status()

    async def stop(self) -> dict[str, Any]:
        async with self._lock:
            if self.feeder:
                await self.feeder.stop()
                self.feeder = None
            self.running = False
            return self.status()

    def status(self) -> dict[str, Any]:
        now = int(time.time() * 1000)
        signals = []
        for symbol in self.symbols:
            signal = dict(self.signals.get(symbol) or {"symbol": symbol, "side": "NONE", "status": "WAITING_FOR_MARKET_DATA"})
            book = self.books.get(symbol)
            age = now - int(book.get("received_at_ms") or 0) if book else None
            if age is None or age < 0 or age > 1000:
                signal.update({"side": "NONE", "confirmed": False, "status": "STALE_BOOK" if book else "WAITING_FOR_SYNCHRONIZED_BOOK", "book_age_ms": age})
            signals.append(signal)
        return {
            "engine": "PRESSURE_SCALPER", "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "running": self.running, "execution_enabled": False,
            "execution_status": "BLOCKED_PENDING_PROTECTED_EXECUTION_CERTIFICATION",
            "symbols": self.symbols, "max_symbols": 10, "signals": signals,
            "settings": self.settings.dict(), "last_scan_at_ms": self.last_scan_at_ms,
            "last_error": self.last_error,
            "feed_status": self.feeder.status() if self.feeder else None,
        }


service = PressureScalperService()


@router.get("/status")
async def pressure_status():
    return service.status()


@router.post("/start")
async def pressure_start(x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    try:
        return await service.start()
    except Exception as exc:
        service.last_error = str(exc)
        raise HTTPException(status_code=503, detail=str(exc))


@router.post("/stop")
async def pressure_stop(x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    return await service.stop()


@router.put("/settings")
async def pressure_settings(settings: PressureSettings, x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    service.settings = settings
    return {"saved": True, "settings": service.settings.dict(), "execution_enabled": False}
