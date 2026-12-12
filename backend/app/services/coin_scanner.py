"""Binance USD-M Futures coin universe and scalping suitability scanner."""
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
        shortlist_for_activity: int | None = None,
        request_timeout: float = 8.0,
        base_url: str = BASE_URL,
    ):
        from urllib.parse import urlparse
        parsed = urlparse(str(base_url or "").strip())
        if (
            parsed.scheme != "https"
            or parsed.hostname not in {"demo-fapi.binance.com", "fapi.binance.com"}
            or parsed.port is not None
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
        ):
            raise ValueError("Unsupported Binance USD-M Futures scanner endpoint.")
        self.base_url = str(base_url).rstrip("/")
        self.min_quote_volume_usdt = min_quote_volume_usdt
        self.max_spread_pct = max_spread_pct
        self.min_24h_range_pct = min_24h_range_pct
        self.max_24h_range_pct = max_24h_range_pct
        self.shortlist_for_activity = max(0, int(shortlist_for_activity)) if shortlist_for_activity is not None else None
        self.request_timeout = request_timeout
        self.last_scan: dict[str, Any] | None = None
        self.last_scan_at: float | None = None

    async def _get(self, client, path, params=None):
        """Fetch public API data with bounded retries for transient failures."""
        last_error = None
        for attempt in range(3):
            try:
                response = await client.get(self.base_url + path, params=params)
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


    async def discover_universe(self):
        """Stage 1: discover tradable USDT perpetuals and apply bulk 24h eligibility filters.

        This stage intentionally uses only exchange metadata and 24h ticker statistics.
        It never requests bookTicker, depth snapshots, klines, trades, or WebSockets.
        """
        async with httpx.AsyncClient(timeout=self.request_timeout) as client:
            info, tickers = await asyncio.gather(
                self._get(client, "/fapi/v1/exchangeInfo"),
                self._get(client, "/fapi/v1/ticker/24hr"),
            )
        if not isinstance(info, dict) or not isinstance(info.get("symbols"), list):
            raise ValueError("Invalid exchangeInfo payload: expected symbols list")
        if not isinstance(tickers, list):
            raise ValueError("Invalid 24h ticker payload: expected a list")

        universe_symbols = sorted({
            item["symbol"] for item in info["symbols"]
            if isinstance(item, dict)
            and isinstance(item.get("symbol"), str)
            and item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
            and item.get("symbol") != "USDCUSDT"
        })
        if not universe_symbols:
            raise ValueError("Stage 1 returned an empty USDT perpetual universe")

        allowed = set(universe_symbols)
        ticker_by_symbol = {
            row.get("symbol"): row for row in tickers
            if isinstance(row, dict) and row.get("symbol") in allowed
        }
        markets = []
        missing_ticker_symbols = []
        for symbol in universe_symbols:
            ticker = ticker_by_symbol.get(symbol)
            if not isinstance(ticker, dict):
                missing_ticker_symbols.append(symbol)
                continue
            last = self._number(ticker.get("lastPrice"))
            high = self._number(ticker.get("highPrice"))
            low = self._number(ticker.get("lowPrice"))
            quote_volume = self._number(ticker.get("quoteVolume"))
            trades = self._number(ticker.get("count"))
            change = self._number(ticker.get("priceChangePercent"))
            if min(last, high, low) <= 0 or high < low or quote_volume < 0 or trades < 0:
                continue

            daily_range = ((high - low) / last) * 100
            liquidity_score = self._clamp(
                (quote_volume / self.min_quote_volume_usdt) * 35, 0, 35
            ) if self.min_quote_volume_usdt > 0 else 0
            volatility_score = self._clamp(
                (daily_range / max(self.min_24h_range_pct, 0.1)) * 10, 0, 10
            )
            activity_score = self._clamp((trades / 10000) * 20, 0, 20)
            momentum_score = self._clamp((change + 10) * 0.75, 0, 15)
            rejects = []
            if quote_volume < self.min_quote_volume_usdt:
                rejects.append("Low 24h quote volume")
            if daily_range < self.min_24h_range_pct - 1e-9:
                rejects.append("Insufficient daily movement")
            if daily_range > self.max_24h_range_pct + 1e-9:
                rejects.append("Extreme daily range")
            markets.append({
                "symbol": symbol,
                "last_price": last,
                "quote_volume_24h": quote_volume,
                "trade_count_24h": int(trades),
                "spread_pct": None,
                "range_24h_pct": round(daily_range, 3),
                "price_change_24h_pct": round(change, 3),
                "suitability_score": round(
                    liquidity_score + volatility_score + activity_score + momentum_score, 2
                ),
                "score_components": {
                    "liquidity": round(liquidity_score, 2),
                    "volatility": round(volatility_score, 2),
                    "trade_activity": round(activity_score, 2),
                    "momentum": round(momentum_score, 2),
                },
                "status": "REJECT" if rejects else "CANDIDATE",
                "reasons": [] if rejects else ["Passed Stage 1 volume/range eligibility filters"],
                "rejection_reasons": rejects,
            })

        markets.sort(key=lambda row: row["suitability_score"], reverse=True)
        candidates = [row for row in markets if row["status"] == "CANDIDATE"]
        breadth_changes = [row["price_change_24h_pct"] for row in markets]
        btc = next((row for row in markets if row["symbol"] == "BTCUSDT"), None)
        return {
            "scanner": "stage1_binance_usdm_universe_eligibility",
            "exchange": "binance_usdm",
            "refreshed_at_ms": int(time.time() * 1000),
            "universe_count": len(universe_symbols),
            "total_symbols_scanned": len(markets),
            "missing_ticker_count": len(missing_ticker_symbols),
            "missing_ticker_symbols": missing_ticker_symbols,
            "candidate_count": len(candidates),
            "selected_count": len(candidates),
            "symbols": [row["symbol"] for row in candidates],
            "count": len(candidates),
            "markets": candidates,
            "market_breadth": {
                "btc_change_pct": btc.get("price_change_24h_pct") if btc else None,
                "breadth_pct": (
                    sum(1 for value in breadth_changes if value > 0) / len(breadth_changes) * 100
                ) if breadth_changes else None,
                "average_change_pct": (
                    sum(breadth_changes) / len(breadth_changes)
                ) if breadth_changes else None,
                "coverage_count": len(breadth_changes),
            },
            "criteria": {
                "min_quote_volume_usdt": self.min_quote_volume_usdt,
                "min_24h_range_pct": self.min_24h_range_pct,
                "max_24h_range_pct": self.max_24h_range_pct,
                "spread_filter": "DEFERRED_TO_STAGE3_LIVE_MARKET_DATA",
            },
        }

    async def filter_universe(self, universe):
        """Stage 2: bulk-refresh ticker eligibility; deliberately performs no per-symbol Kline calls."""
        symbols = universe.get("symbols") if isinstance(universe, dict) else None
        if not isinstance(symbols, list) or not symbols:
            raise ValueError("Stage 2 requires a non-empty Stage 1 universe")
        async with httpx.AsyncClient(timeout=self.request_timeout) as client:
            tickers, book_tickers = await asyncio.gather(
                self._get(client, "/fapi/v1/ticker/24hr"),
                self._get(client, "/fapi/v1/ticker/bookTicker"),
            )
        if not isinstance(tickers, list) or not isinstance(book_tickers, list):
            raise ValueError("Invalid ticker payload: expected lists")
        allowed = set(symbols)
        books = {q.get("symbol"): q for q in book_tickers if isinstance(q, dict) and q.get("symbol") in allowed}
        markets = []
        for ticker in tickers:
            if not isinstance(ticker, dict) or ticker.get("symbol") not in allowed:
                continue
            symbol = ticker["symbol"]
            book = books.get(symbol, {})
            last = self._number(ticker.get("lastPrice"))
            bid = self._number(book.get("bidPrice"))
            ask = self._number(book.get("askPrice"))
            high = self._number(ticker.get("highPrice"))
            low = self._number(ticker.get("lowPrice"))
            quote_volume = self._number(ticker.get("quoteVolume"))
            trades = self._number(ticker.get("count"))
            change = self._number(ticker.get("priceChangePercent"))
            if min(last, bid, ask, high, low) <= 0 or ask < bid or high < low or quote_volume < 0 or trades < 0:
                continue
            spread = ((ask - bid) / last) * 100
            daily_range = ((high - low) / last) * 100
            liquidity_score = self._clamp((quote_volume / self.min_quote_volume_usdt) * 35, 0, 35) if self.min_quote_volume_usdt > 0 else 0
            spread_score = self._clamp((self.max_spread_pct / max(spread, 0.0001)) * 15, 0, 15) if spread > 0 else 15
            volatility_score = self._clamp((daily_range / max(self.min_24h_range_pct, 0.1)) * 10, 0, 10)
            activity_score = self._clamp((trades / 10000) * 20, 0, 20)
            momentum_score = self._clamp((change + 10) * 0.75, 0, 15)
            rejects = []
            if quote_volume < self.min_quote_volume_usdt: rejects.append("Low 24h quote volume")
            if daily_range < self.min_24h_range_pct - 1e-9: rejects.append("Insufficient daily movement")
            if daily_range > self.max_24h_range_pct + 1e-9: rejects.append("Extreme daily range")
            markets.append({
                "symbol": symbol, "last_price": last, "quote_volume_24h": quote_volume,
                "trade_count_24h": int(trades), "spread_pct": round(spread, 5),
                "range_24h_pct": round(daily_range, 3), "price_change_24h_pct": round(change, 3),
                "suitability_score": round(liquidity_score + spread_score + volatility_score + activity_score + momentum_score, 2),
                "score_components": {"liquidity": round(liquidity_score, 2), "spread": round(spread_score, 2),
                    "volatility": round(volatility_score, 2), "trade_activity": round(activity_score, 2), "momentum": round(momentum_score, 2)},
                "status": "REJECT" if rejects else "CANDIDATE",
                "reasons": [] if rejects else ["Passed basic volume/spread/range filters"],
                "rejection_reasons": rejects,
            })
        markets.sort(key=lambda row: row["suitability_score"], reverse=True)
        candidates = [row for row in markets if row["status"] == "CANDIDATE"]
        breadth_changes = [self._number(row.get("price_change_24h_pct"), float("nan")) for row in markets]
        breadth_changes = [value for value in breadth_changes if math.isfinite(value)]
        btc = next((row for row in markets if row["symbol"] == "BTCUSDT"), None)
        return {
            "scanner": "stage2_market_eligibility", "exchange": "binance_usdm",
            "scanned_at_ms": int(time.time() * 1000), "universe_count": len(symbols),
            "total_symbols_scanned": len(markets), "candidate_count": len(candidates),
            "selected_count": len(candidates), "markets": candidates,
            "market_breadth": {
                "btc_change_pct": btc.get("price_change_24h_pct") if btc else None,
                "breadth_pct": (sum(1 for value in breadth_changes if value > 0) / len(breadth_changes) * 100) if breadth_changes else None,
                "average_change_pct": sum(breadth_changes) / len(breadth_changes) if breadth_changes else None,
                "coverage_count": len(breadth_changes),
            },
            "criteria": {"min_quote_volume_usdt": self.min_quote_volume_usdt, "max_spread_pct": self.max_spread_pct,
                "min_24h_range_pct": self.min_24h_range_pct, "max_24h_range_pct": self.max_24h_range_pct},
        }

    async def scan(self, limit: int | None = None, include_rejected: bool = False):
        limit = max(1, int(limit)) if limit is not None else None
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
            valid = {
                s["symbol"]
                for s in info["symbols"]
                if isinstance(s, dict)
                and s.get("status") == "TRADING"
                and s.get("contractType") == "PERPETUAL"
                and s.get("quoteAsset") == "USDT"
                and s.get("symbol") not in {"USDCUSDT"}
                and isinstance(s.get("symbol"), str)
            }
            markets = []
            for t in tickers:
                if not isinstance(t, dict):
                    continue
                symbol = t.get("symbol")
                if symbol not in valid:
                    continue
                quote = book_by_symbol.get(symbol, {})
                last = self._number(t.get("lastPrice"))
                bid = self._number(quote.get("bidPrice"))
                ask = self._number(quote.get("askPrice"))
                high = self._number(t.get("highPrice"))
                low = self._number(t.get("lowPrice"))
                qv = self._number(t.get("quoteVolume"))
                trades = self._number(t.get("count"))
                change = self._number(t.get("priceChangePercent"))

                # Skip incomplete, non-finite, negative or crossed market records.
                if min(last, bid, ask, high, low) <= 0 or ask < bid:
                    continue
                if high < low or qv < 0 or trades < 0:
                    continue
                spread_pct = ((ask - bid) / last) * 100 if last else 100
                range_pct = ((high - low) / last) * 100 if last else 0

                # Score inputs are proxies, not probabilities or trading signals.
                liquidity_score = self._clamp((qv / self.min_quote_volume_usdt) * 35, 0, 35) if self.min_quote_volume_usdt > 0 else 0
                spread_score = self._clamp((self.max_spread_pct / max(spread_pct, 0.0001)) * 15, 0, 15) if spread_pct > 0 else 15
                volatility_score = self._clamp((range_pct / max(self.min_24h_range_pct, 0.1)) * 10, 0, 10)
                activity_score = self._clamp((trades / 10000) * 20, 0, 20)
                momentum_score = self._clamp((change + 10) * 0.75, 0, 15)
                score = round(liquidity_score + spread_score + volatility_score + activity_score + momentum_score, 2)

                rejects = []
                reasons = []
                if qv < self.min_quote_volume_usdt:
                    rejects.append("Low 24h quote volume")
                if spread_pct > self.max_spread_pct + 1e-9:
                    rejects.append("Spread too wide")
                if range_pct < self.min_24h_range_pct - 1e-9:
                    rejects.append("Insufficient daily movement")
                if range_pct > self.max_24h_range_pct + 1e-9:
                    rejects.append("Extreme daily range")
                if not rejects:
                    reasons.append("Passed basic volume/spread/range filters")
                markets.append({
                    "symbol": symbol,
                    "last_price": last,
                    "quote_volume_24h": qv,
                    "trade_count_24h": int(trades),
                    "spread_pct": round(spread_pct, 5),
                    "range_24h_pct": round(range_pct, 3),
                    "price_change_24h_pct": round(change, 3),
                    "suitability_score": score,
                    "score_components": {
                        "liquidity": round(liquidity_score, 2),
                        "spread": round(spread_score, 2),
                        "volatility": round(volatility_score, 2),
                        "trade_activity": round(activity_score, 2),
                        "momentum": round(momentum_score, 2),
                    },
                    "status": "REJECT" if rejects else "CANDIDATE",
                    "reasons": reasons,
                    "rejection_reasons": rejects,
                })

            markets.sort(key=lambda x: x["suitability_score"], reverse=True)
            candidates_for_activity = [m for m in markets if m["status"] == "CANDIDATE"]
            shortlist = candidates_for_activity if self.shortlist_for_activity is None else candidates_for_activity[:self.shortlist_for_activity]
            activity = {}

            kline_semaphore = asyncio.Semaphore(10)

            async def kline(symbol):
                async with kline_semaphore:
                    try:
                        five_min = await self._get(client, "/fapi/v1/klines", {"symbol": symbol, "interval": "5m", "limit": 3})
                        ratio = None
                        if isinstance(five_min, list) and len(five_min) >= 3 and all(isinstance(row, (list, tuple)) and len(row) > 7 for row in five_min[-3:]):
                            prev = self._number(five_min[-3][7])
                            recent = self._number(five_min[-2][7])
                            if prev > 0 and recent >= 0:
                                ratio = round(recent / prev, 3)
                        one_min = await self._get(client, "/fapi/v1/klines", {"symbol": symbol, "interval": "1m", "limit": 60})
                        candles = []
                        if isinstance(one_min, list):
                            for row in one_min:
                                if not isinstance(row, (list, tuple)) or len(row) < 6:
                                    continue
                                o,h,l,cl,vol=(self._number(row[i], float("nan")) for i in (1,2,3,4,5))
                                close_time=self._number(row[6], float("inf")) if len(row)>6 else float("inf")
                                if close_time < time.time()*1000 and all(math.isfinite(v) and v > 0 for v in (o,h,l,cl)) and h >= max(o,cl) and l <= min(o,cl):
                                    candles.append({"timestamp_ms":self._number(row[0]),"open":o,"high":h,"low":l,"close":cl,"volume":max(0,vol)})
                        return symbol, {"ratio":ratio,"candles_1m":candles}
                    except Exception:
                        return symbol, {"ratio":None,"candles_1m":[]}

            results = await asyncio.gather(*(kline(m["symbol"]) for m in shortlist))
            activity = dict(results)
            for m in markets:
                evidence = activity.get(m["symbol"], {})
                ratio = evidence.get("ratio") if isinstance(evidence,dict) else None
                m["candles_1m"] = evidence.get("candles_1m", []) if isinstance(evidence,dict) else []
                m["volatility_candle_count"] = len(m["candles_1m"])
                m["volume_acceleration_ratio_5m"] = ratio
                if ratio is not None and math.isfinite(ratio):
                    m["activity_acceleration_score"] = self._clamp(max(ratio - 1.0, 0.0) * 20, 0, 20)
                    m["suitability_score"] = round(m["suitability_score"] + m["activity_acceleration_score"], 2)
                    m["activity_acceleration_label"] = "Accelerating" if ratio >= 1.25 else "Cooling" if ratio <= 0.8 else "Stable"
                else:
                    m["activity_acceleration_score"] = None
                    m["activity_acceleration_label"] = "Unavailable"

            markets.sort(key=lambda x: x["suitability_score"], reverse=True)
            candidates = [m for m in markets if m["status"] == "CANDIDATE"]
            selected = candidates if limit is None else candidates[:limit]
            if include_rejected:
                rejected = [m for m in markets if m["status"] == "REJECT"]
                selected += rejected if limit is None else rejected[:limit]
            breadth_changes=[]
            for item in markets:
                change=self._number(item.get("price_change_24h_pct"), float("nan"))
                if math.isfinite(change): breadth_changes.append(change)
            breadth_positive=sum(1 for change in breadth_changes if change>0)
            btc_market=next((item for item in markets if item.get("symbol")=="BTCUSDT"),None)
            market_breadth={
                "btc_change_pct":btc_market.get("price_change_24h_pct") if btc_market else None,
                "breadth_pct":(breadth_positive/len(breadth_changes)*100) if breadth_changes else None,
                "average_change_pct":(sum(breadth_changes)/len(breadth_changes)) if breadth_changes else None,
                "coverage_count":len(breadth_changes),
            }
            result = {
                "scanner": "phase4_coin_market_selection",
                "market_breadth": market_breadth,
                "exchange": "binance_usdm",
                "scanned_at_ms": int(time.time() * 1000),
                "total_symbols_scanned": len(markets),
                "candidate_count": len(candidates),
                "selected_count": len(selected),
                "criteria": {
                    "min_quote_volume_usdt": self.min_quote_volume_usdt,
                    "max_spread_pct": self.max_spread_pct,
                    "min_24h_range_pct": self.min_24h_range_pct,
                    "max_24h_range_pct": self.max_24h_range_pct,
                    "activity_acceleration": "5m quote volume comparison across all candidates by default; concurrency is bounded; ratio >1 indicates increase",
                },
                "score_note": "Suitability score is a ranking heuristic, not a probability, prediction, or trade signal.",
                "markets": selected,
            }
            self.last_scan = result
            self.last_scan_at = time.time()
            return result
