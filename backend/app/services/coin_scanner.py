"""Binance Futures Demo coin universe and scalping suitability scanner.
Public Demo REST only; no live market host, private endpoint, or order route.
"""
from __future__ import annotations
import asyncio
import math
import time
from typing import Any
import httpx


class CoinMarketScanner:
    BASE_URL = "https://demo-fapi.binance.com"

    def __init__(
        self,
        min_quote_volume_usdt: float = 5_000_000,
        max_spread_pct: float = 0.12,
        min_24h_range_pct: float = 1.0,
        max_24h_range_pct: float = 35.0,
        activity_request_concurrency: int = 8,
        request_timeout: float = 8.0,
    ):
        self.min_quote_volume_usdt = min_quote_volume_usdt
        self.max_spread_pct = max_spread_pct
        self.min_24h_range_pct = min_24h_range_pct
        self.max_24h_range_pct = max_24h_range_pct
        # Process every eligible candidate, while bounding simultaneous kline requests.
        self.activity_request_concurrency = max(1, min(int(activity_request_concurrency), 20))
        self.request_timeout = request_timeout
        self.last_scan: dict[str, Any] | None = None
        self.last_scan_at: float | None = None

    async def _get(self, client, path, params=None):
        """Fetch public API data with bounded retries for transient failures."""
        last_error = None
        for attempt in range(3):
            try:
                response = await client.get(self.BASE_URL + path, params=params)
                status = getattr(response, "status_code", 200)
                if status == 429 or status >= 500:
                    response.raise_for_status()
                response.raise_for_status()
                try:
                    return response.json()
                except ValueError as exc:
                    # A successful HTTP status with malformed JSON is treated as a
                    # transient upstream response and retried, but only boundedly.
                    last_error = exc
                    retry_after = None
            except httpx.HTTPStatusError as exc:
                last_error = exc
                status = exc.response.status_code
                if status != 429 and status < 500:
                    raise
                retry_after = exc.response.headers.get("Retry-After") if status == 429 else None
            except httpx.RequestError as exc:
                last_error = exc
                retry_after = None

            if attempt < 2:
                wait_seconds = None
                if retry_after is not None:
                    try:
                        wait_seconds = min(max(float(retry_after), 0.0), 30.0)
                    except (TypeError, ValueError):
                        wait_seconds = None
                if wait_seconds is None:
                    wait_seconds = min(0.1 * (2**attempt), 2.0)
                await asyncio.sleep(wait_seconds)
        raise last_error

    @staticmethod
    def _number(value, default=0.0):
        """Convert to a finite float; reject NaN and infinities as default."""
        try:
            number = float(value)
            return number if math.isfinite(number) else default
        except (ValueError, TypeError, OverflowError):
            return default

    @staticmethod
    def _clamp(x, lo=0, hi=100):
        return max(lo, min(hi, x))

    async def scan(self, limit: int | None = None, include_rejected: bool = False):
        # None means return every market that passes the scanner's data-quality
        # checks and initial filters. Explicit limits remain available to callers.
        limit = None if limit is None else max(1, int(limit))
        async with httpx.AsyncClient(timeout=self.request_timeout) as client:
            info, tickers, book_tickers = await asyncio.gather(
                self._get(client, "/fapi/v1/exchangeInfo"),
                self._get(client, "/fapi/v1/ticker/24hr"),
                self._get(client, "/fapi/v1/ticker/bookTicker"),
            )

            # Fail closed if upstream payloads are not in the expected shape.
            if not isinstance(info, dict) or not isinstance(info.get("symbols"), list):
                raise ValueError("Invalid exchangeInfo payload: expected symbols list")
            if not isinstance(tickers, list) or not isinstance(book_tickers, list):
                raise ValueError("Invalid ticker payload: expected lists")

            # Binance 24hr ticker lacks best bid/ask. Join bookTicker by symbol.
            book_by_symbol = {
                q.get("symbol"): q
                for q in book_tickers
                if isinstance(q, dict) and isinstance(q.get("symbol"), str) and q.get("symbol")
            }
            symbol_info = {s["symbol"]: s for s in info["symbols"] if isinstance(s, dict) and isinstance(s.get("symbol"), str)}
            # Stage 1 scans the complete tradable demo universe: no quote-asset,
            # contract-type, volume, spread, range or named-symbol exclusions.
            # Keep exchange-listed symbols even when ticker/book data is missing.
            ticker_by_symbol = {
                t.get("symbol"): t for t in tickers
                if isinstance(t, dict) and isinstance(t.get("symbol"), str)
            }
            markets = []
            for symbol, symbol_record in symbol_info.items():
                if symbol_record.get("status") != "TRADING":
                    continue
                t = ticker_by_symbol.get(symbol, {})
                quote = book_by_symbol.get(symbol, {})
                symbol_filters = symbol_record.get("filters", [])
                price_tick_size = None
                for symbol_filter in symbol_filters if isinstance(symbol_filters, list) else []:
                    if isinstance(symbol_filter, dict) and symbol_filter.get("filterType") == "PRICE_FILTER":
                        price_tick_size = self._number(symbol_filter.get("tickSize"), 0.0)
                        if price_tick_size <= 0:
                            price_tick_size = None
                        break

                def optional_number(raw):
                    if raw in (None, ""):
                        return None
                    try:
                        value = float(raw)
                        return value if math.isfinite(value) else None
                    except (TypeError, ValueError, OverflowError):
                        return None

                last = optional_number(t.get("lastPrice"))
                bid = optional_number(quote.get("bidPrice"))
                ask = optional_number(quote.get("askPrice"))
                high = optional_number(t.get("highPrice"))
                low = optional_number(t.get("lowPrice"))
                qv = optional_number(t.get("quoteVolume"))
                trades = optional_number(t.get("count"))
                change = optional_number(t.get("priceChangePercent"))
                spread_pct = ((ask - bid) / last) * 100 if last and bid is not None and ask is not None and ask >= bid else None
                range_pct = ((high - low) / last) * 100 if last and high is not None and low is not None and high >= low else None

                # Ranking metadata only: no Stage 1 metric can reject a symbol.
                liquidity_score = self._clamp((qv / self.min_quote_volume_usdt) * 35, 0, 35) if qv is not None and self.min_quote_volume_usdt > 0 else 0
                spread_score = self._clamp((self.max_spread_pct / max(spread_pct, 0.0001)) * 15, 0, 15) if spread_pct is not None and spread_pct > 0 else 0
                volatility_score = self._clamp((range_pct / max(self.min_24h_range_pct, 0.1)) * 10, 0, 10) if range_pct is not None else 0
                activity_score = self._clamp((trades / 10000) * 20, 0, 20) if trades is not None else 0
                momentum_score = self._clamp((change + 10) * 0.75, 0, 15) if change is not None else 0
                score = round(liquidity_score + spread_score + volatility_score + activity_score + momentum_score, 2)
                markets.append({
                    "symbol": symbol,
                    "base_asset": symbol_record.get("baseAsset"),
                    "quote_asset": symbol_record.get("quoteAsset"),
                    "contract_type": symbol_record.get("contractType"),
                    "last_price": last,
                    "price_tick_size": price_tick_size,
                    "quote_volume_24h": qv,
                    "trade_count_24h": int(trades) if trades is not None else None,
                    "spread_pct": round(spread_pct, 5) if spread_pct is not None else None,
                    "range_24h_pct": round(range_pct, 3) if range_pct is not None else None,
                    "price_change_24h_pct": round(change, 3) if change is not None else None,
                    "suitability_score": score,
                    "score_components": {
                        "liquidity": round(liquidity_score, 2),
                        "spread": round(spread_score, 2),
                        "volatility": round(volatility_score, 2),
                        "trade_activity": round(activity_score, 2),
                        "momentum": round(momentum_score, 2),
                    },
                    "status": "CANDIDATE",
                    "reasons": ["Discovered from Binance Futures Demo exchangeInfo; no Stage 1 quality filters applied"],
                    "rejection_reasons": [],
                })

            markets.sort(key=lambda x: x["suitability_score"], reverse=True)
            eligible_candidates = [m for m in markets if m["status"] == "CANDIDATE"]
            activity_semaphore = asyncio.Semaphore(self.activity_request_concurrency)

            async def kline(symbol):
                # Every eligible candidate is checked; concurrency is bounded,
                # but no candidate is omitted from 5m/15m momentum enrichment.
                async with activity_semaphore:
                    try:
                        rows_5m, rows_15m = await asyncio.gather(
                            self._get(client, "/fapi/v1/klines", {"symbol": symbol, "interval": "5m", "limit": 3}),
                            self._get(client, "/fapi/v1/klines", {"symbol": symbol, "interval": "15m", "limit": 2}),
                        )
                        ratio = momentum_5m = momentum_15m = None
                        if isinstance(rows_5m, list) and len(rows_5m) >= 3 and all(isinstance(row, (list, tuple)) and len(row) > 7 for row in rows_5m[-3:]):
                            prev = self._number(rows_5m[-3][7])
                            recent = self._number(rows_5m[-2][7])
                            if prev > 0 and recent >= 0:
                                ratio = round(recent / prev, 3)
                            candle = rows_5m[-2]
                            candle_open, candle_close = self._number(candle[1]), self._number(candle[4])
                            if candle_open > 0 and candle_close > 0:
                                momentum_5m = round((candle_close / candle_open - 1) * 100, 6)
                        if isinstance(rows_15m, list) and len(rows_15m) >= 2 and all(isinstance(row, (list, tuple)) and len(row) > 4 for row in rows_15m[-2:]):
                            candle = rows_15m[-2]
                            candle_open, candle_close = self._number(candle[1]), self._number(candle[4])
                            if candle_open > 0 and candle_close > 0:
                                momentum_15m = round((candle_close / candle_open - 1) * 100, 6)
                        return symbol, {"ratio": ratio, "momentum_5m_pct": momentum_5m, "momentum_15m_pct": momentum_15m}
                    except Exception:
                        return symbol, {"ratio": None, "momentum_5m_pct": None, "momentum_15m_pct": None}

            activity_results = await asyncio.gather(*(kline(m["symbol"]) for m in eligible_candidates))
            activity = dict(activity_results)
            for m in markets:
                activity_data = activity.get(m["symbol"]) or {}
                ratio = activity_data.get("ratio") if isinstance(activity_data, dict) else None
                m["volume_acceleration_ratio_5m"] = ratio
                m["momentum_5m_pct"] = activity_data.get("momentum_5m_pct") if isinstance(activity_data, dict) else None
                m["momentum_15m_pct"] = activity_data.get("momentum_15m_pct") if isinstance(activity_data, dict) else None
                if ratio is not None and math.isfinite(ratio):
                    m["activity_acceleration_score"] = self._clamp(max(ratio - 1.0, 0.0) * 20, 0, 20)
                    m["suitability_score"] = round(m["suitability_score"] + m["activity_acceleration_score"], 2)
                    m["activity_acceleration_label"] = "Accelerating" if ratio >= 1.25 else "Cooling" if ratio <= 0.8 else "Stable"
                else:
                    m["activity_acceleration_score"] = None
                    m["activity_acceleration_label"] = "Unavailable"

            markets.sort(key=lambda x: x["suitability_score"], reverse=True)
            # Legacy arguments are retained for compatibility; Stage 1
            # intentionally returns every discovered tradable symbol.
            candidates = [m for m in markets if m["status"] == "CANDIDATE"]
            selected = list(markets)
            result = {
                "scanner": "stage1_complete_binance_futures_demo_universe",
                "exchange": "binance_usdm_demo",
                "scanned_at_ms": int(time.time() * 1000),
                "total_symbols_scanned": len(markets),
                "candidate_count": len(candidates),
                "selected_count": len(selected),
                "criteria": {
                    "stage1_quality_filters": "DISABLED",
                    "symbol_limit": "NONE",
                    "included_contract_types": "ALL_TRADING",
                    "included_quote_assets": "ALL",
                    "missing_market_data_policy": "RETAIN_SYMBOL_WITH_NULL_METRICS",
                    "max_spread_pct": self.max_spread_pct,
                    "min_24h_range_pct": self.min_24h_range_pct,
                    "max_24h_range_pct": self.max_24h_range_pct,
                    "activity_acceleration": "5m quote volume comparison for every eligible candidate; ratio >1 indicates increase",
                    "activity_candidates_checked": len(activity),
                    "activity_request_concurrency": self.activity_request_concurrency,
                    "activity_measurements_unavailable": sum(1 for value in activity.values() if not isinstance(value, dict) or value.get("ratio") is None),
                },
                "score_note": "Suitability score is a ranking heuristic, not a probability, prediction, or trade signal.",
                "markets": selected,
            }
            self.last_scan = result
            self.last_scan_at = time.time()
            return result
