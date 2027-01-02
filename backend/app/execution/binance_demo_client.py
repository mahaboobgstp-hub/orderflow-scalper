import asyncio
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
import hashlib
import hmac
import json
import logging
import math
import re
import time
from urllib.parse import urlencode, urlparse

import httpx

from app.config import settings

logger = logging.getLogger(__name__)


class BinanceDemoError(RuntimeError):
    pass


class BinanceDemoOrderNotFound(BinanceDemoError):
    """Raised only when standard and Algo order history conclusively contain no match."""

    pass


class BinanceDemoClient:
    def __init__(self, base_url: str | None = None):
        self.base_url = (base_url or settings.binance_base_url).rstrip("/")
        parsed = urlparse(self.base_url)
        if parsed.scheme != "https" or parsed.hostname != "demo-fapi.binance.com" or parsed.port or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise BinanceDemoError("Unsafe Binance demo URL rejected. Only https://demo-fapi.binance.com is allowed.")
        self.api_key = settings.binance_api_key
        self.api_secret = settings.binance_api_secret
        self._server_time_offset_ms = 0
        self._server_time_synced_at = 0.0
        self._time_sync_lock = asyncio.Lock()
        # Futures exchangeInfo is large and changes infrequently. Cache it so
        # symbol validation and protection-filter lookup in one preflight do
        # not issue duplicate full-market REST requests.
        self._exchange_info_cache: dict | None = None
        self._exchange_info_cached_at = 0.0
        self._exchange_symbols_by_name: dict[str, dict] = {}
        self._exchange_info_cache_ttl_seconds = 86400.0
        self._exchange_info_lock = asyncio.Lock()
        self._exchange_rules_refresh_callback = None
        # Position mode is account-wide and normally stable. Cache it briefly so
        # protective placement does not pay a serial signed REST round trip per
        # entry; explicit refresh remains available after an account-mode change.
        self._position_mode_cache: dict | None = None
        self._position_mode_cached_at = 0.0
        self._position_mode_cache_ttl_seconds = 30.0
        self._position_mode_lock = asyncio.Lock()
        # Reuse keep-alive connections across the multi-request order lifecycle.
        # The client is lazy so unit tests and read-only construction do not
        # allocate sockets until the first HTTP request.
        self._http_client: httpx.AsyncClient | None = None
        self._http_client_lock = asyncio.Lock()

    async def _get_http_client(self) -> httpx.AsyncClient:
        client = self._http_client
        if client is not None and not getattr(client, "is_closed", False):
            return client
        async with self._http_client_lock:
            client = self._http_client
            if client is None or getattr(client, "is_closed", False):
                self._http_client = httpx.AsyncClient(
                    timeout=httpx.Timeout(20.0, connect=12.0),
                    limits=httpx.Limits(
                        max_connections=24,
                        max_keepalive_connections=12,
                        keepalive_expiry=30.0,
                    ),
                )
            return self._http_client

    async def aclose(self) -> None:
        """Close the pooled HTTP transport during application shutdown."""
        client = self._http_client
        self._http_client = None
        if client is not None and not getattr(client, "is_closed", False):
            close = getattr(client, "aclose", None)
            if close is not None:
                await close()

    def _require_credentials(self):
        if not self.api_key or not self.api_secret:
            raise BinanceDemoError(
                "Binance Demo API credentials are not configured."
            )

    async def _sync_server_time(self, *, force: bool = False, timeout_seconds: float = 3.0) -> int:
        """Synchronize signed-request timestamps against Binance Demo server time.

        The offset is measured against the midpoint of the public time request,
        reducing network-latency bias. A short cache avoids adding a REST call
        to every signed request; callers can force a refresh after -1021.
        """
        now = time.monotonic()
        if not force and self._server_time_synced_at and now - self._server_time_synced_at < 300:
            return self._server_time_offset_ms

        async with self._time_sync_lock:
            now = time.monotonic()
            if not force and self._server_time_synced_at and now - self._server_time_synced_at < 300:
                return self._server_time_offset_ms
            try:
                client = await self._get_http_client()
                started_ms = time.time() * 1000
                response = await asyncio.wait_for(
                    client.get(f"{self.base_url}/fapi/v1/time"), timeout=max(0.1, float(timeout_seconds))
                )
                response.raise_for_status()
                payload = response.json()
                finished_ms = time.time() * 1000
            except (httpx.HTTPError, httpx.TimeoutException, httpx.RequestError, ValueError) as exc:
                raise BinanceDemoError(
                    f"Binance Demo server-time synchronization failed: {type(exc).__name__}."
                ) from exc
            except Exception as exc:
                raise BinanceDemoError(
                    f"Binance Demo server-time synchronization failed: {type(exc).__name__}."
                ) from exc

            try:
                server_time_ms = int(payload["serverTime"])
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                raise BinanceDemoError("Binance Demo server-time response is invalid.") from exc
            if server_time_ms <= 0 or finished_ms < started_ms:
                raise BinanceDemoError("Binance Demo server-time response is invalid.")
            midpoint_ms = (started_ms + finished_ms) / 2
            self._server_time_offset_ms = int(round(server_time_ms - midpoint_ms))
            self._server_time_synced_at = time.monotonic()
            return self._server_time_offset_ms

    @staticmethod
    def _is_timestamp_error(response: httpx.Response) -> bool:
        try:
            body = response.json()
            return isinstance(body, dict) and body.get("code") == -1021
        except (ValueError, TypeError):
            return False

    async def _signed_request(
        self,
        method: str,
        path: str,
        params: dict,
        *,
        request_timeout_seconds: float | None = None,
        retry_read_errors: bool = True,
    ) -> dict:
        self._require_credentials()
        verb = method.upper()
        is_read_only = verb == "GET"
        # POST/DELETE are never retried: their outcome can be ambiguous.
        network_attempts = 3 if is_read_only and retry_read_errors else 1
        timestamp_retry_used = False
        network_attempt = 0
        last_error = None
        headers = {"X-MBX-APIKEY": self.api_key}

        # Synchronize before every signed operation (cached for five minutes).
        await self._sync_server_time(timeout_seconds=request_timeout_seconds or 3.0)

        while network_attempt < network_attempts:
            payload = {
                **params,
                "timestamp": int(time.time() * 1000) + self._server_time_offset_ms,
                "recvWindow": 10000,
            }
            query = urlencode(payload)
            signature = hmac.new(
                self.api_secret.encode("utf-8"),
                query.encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            url = f"{self.base_url}{path}?{query}&signature={signature}"
            try:
                client = await self._get_http_client()
                request_started = time.perf_counter()
                request_options = {"timeout": max(0.1, float(request_timeout_seconds))} if request_timeout_seconds is not None else {}
                response = await client.request(verb, url, headers=headers, **request_options)
                logger.info(
                    "BINANCE_DEMO_HTTP method=%s path=%s status=%s duration_ms=%.2f",
                    verb, path, response.status_code,
                    (time.perf_counter() - request_started) * 1000,
                )
            except httpx.TimeoutException as exc:
                last_error = exc
                network_attempt += 1
                if network_attempt >= network_attempts:
                    raise BinanceDemoError(
                        f"Binance Demo {verb} {path} timed out after {network_attempts} safe attempt(s)."
                    ) from exc
                await asyncio.sleep(0.4 * (2 ** (network_attempt - 1)))
                continue
            except httpx.RequestError as exc:
                last_error = exc
                network_attempt += 1
                if network_attempt >= network_attempts:
                    raise BinanceDemoError(
                        f"Binance Demo {verb} {path} network failure after {network_attempts} safe attempt(s): {type(exc).__name__}."
                    ) from exc
                await asyncio.sleep(0.4 * (2 ** (network_attempt - 1)))
                continue

            if response.is_error and self._is_timestamp_error(response):
                # A timestamp rejection is safe to retry only for GET. For a
                # mutation, refresh the clock for the next operation but do
                # not repeat a potentially ambiguous order/cancel request.
                await self._sync_server_time(force=True)
                if is_read_only and not timestamp_retry_used:
                    timestamp_retry_used = True
                    continue

            if response.is_error:
                try:
                    detail = response.json()
                except ValueError:
                    detail = response.text[:2000]
                # Preserve the exact exchange rejection payload in structured
                # logs so filter/trigger/latency failures can be diagnosed.
                logger.error(
                    "BINANCE_DEMO_REJECTION method=%s path=%s status=%s duration_ms=%.2f response_body=%s",
                    verb, path, response.status_code,
                    (time.perf_counter() - request_started) * 1000,
                    json.dumps(detail, sort_keys=True, default=str)[:2000],
                )
                self._schedule_exchange_rules_refresh_after_rejection(detail)
                raise BinanceDemoError(
                    f"Binance Demo API error for {path} ({response.status_code}): {detail}"
                )
            try:
                return response.json()
            except ValueError as exc:
                raise BinanceDemoError(f"Binance Demo {path} returned invalid JSON.") from exc

        raise BinanceDemoError(f"Binance Demo {verb} {path} request failed.") from last_error
    async def _public_get(self, path: str, params: dict | None = None, *, timeout_seconds: float = 3.0) -> dict:
        url = f"{self.base_url}{path}"

        try:
            client = await self._get_http_client()
            request_started = time.perf_counter()
            response = await asyncio.wait_for(
                client.get(url, params=params or {}), timeout=max(0.1, float(timeout_seconds))
            )
            logger.info(
                "BINANCE_DEMO_HTTP method=GET path=%s status=%s duration_ms=%.2f",
                path, response.status_code,
                (time.perf_counter() - request_started) * 1000,
            )
        except (httpx.TimeoutException, asyncio.TimeoutError) as exc:
            raise BinanceDemoError("Binance Demo public request timed out.") from exc
        except httpx.RequestError as exc:
            raise BinanceDemoError("Binance Demo public network request failed.") from exc

        if response.is_error:
            try:
                detail = response.json()
            except ValueError:
                detail = response.text[:500]

            raise BinanceDemoError(
                f"Binance Demo public API error ({response.status_code}): {detail}"
            )

        return response.json()

    def set_exchange_rules_refresh_callback(self, callback) -> None:
        self._exchange_rules_refresh_callback = callback

    def _schedule_exchange_rules_refresh_after_rejection(self, detail) -> None:
        try:
            code = detail.get("code") if isinstance(detail, dict) else None
            if code == -1111 and self._exchange_rules_refresh_callback is not None:
                asyncio.create_task(self._exchange_rules_refresh_callback(), name="exchange-rules-rejection-refresh")
                logger.warning("BINANCE_FILTER_REJECTION_REFRESH_SCHEDULED code=%s", code)
        except RuntimeError:
            logger.exception("Could not schedule exchange-rule refresh after filter rejection")

    async def warm_preflight(self) -> None:
        """Warm immutable exchange rules and signed-request clock before execution."""
        started = time.perf_counter()
        await asyncio.gather(self.get_exchange_info(), self._sync_server_time(timeout_seconds=3.0))
        logger.info("BINANCE_DEMO_PREFLIGHT_WARMED elapsed_ms=%.2f metadata_ttl_seconds=%.0f", (time.perf_counter() - started) * 1000, self._exchange_info_cache_ttl_seconds)

    async def get_exchange_info(self) -> dict:
        """Return validated Futures exchange metadata with a bounded 15-minute cache."""
        now = time.monotonic()
        cached = self._exchange_info_cache
        if cached is not None and now - self._exchange_info_cached_at < self._exchange_info_cache_ttl_seconds:
            logger.debug("BINANCE_DEMO_EXCHANGE_INFO_CACHE_HIT age_ms=%.2f", (now - self._exchange_info_cached_at) * 1000)
            return cached
        async with self._exchange_info_lock:
            now = time.monotonic()
            cached = self._exchange_info_cache
            if cached is not None and now - self._exchange_info_cached_at < self._exchange_info_cache_ttl_seconds:
                logger.debug("BINANCE_DEMO_EXCHANGE_INFO_CACHE_HIT_AFTER_LOCK age_ms=%.2f", (now - self._exchange_info_cached_at) * 1000)
                return cached
            logger.info("BINANCE_DEMO_EXCHANGE_INFO_CACHE_REFRESH_STARTED")
            payload = await self._public_get("/fapi/v1/exchangeInfo", timeout_seconds=5.0)
            if not isinstance(payload, dict) or not isinstance(payload.get("symbols"), list):
                raise BinanceDemoError("Binance Demo exchange-info response is invalid.")
            # Build a symbol index once per metadata refresh. Both quantity
            # validation and protection tick lookup use this same snapshot.
            self._exchange_symbols_by_name = {
                str(item.get("symbol", "")).upper(): item
                for item in payload["symbols"]
                if isinstance(item, dict) and item.get("symbol")
            }
            self._exchange_info_cache = payload
            self._exchange_info_cached_at = time.monotonic()
            return payload

    async def _public_live_futures_tickers(self) -> list:
        """Read public Binance USD-M market rankings; never used for order execution."""
        try:
            client = await self._get_http_client()
            response = await asyncio.wait_for(
                client.get(f"{self.base_url}/fapi/v1/ticker/24hr"),
                timeout=8.0,
            )
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, asyncio.TimeoutError, ValueError) as exc:
            raise BinanceDemoError("Binance public 24-hour Futures rankings are unavailable.") from exc
        if not isinstance(payload, list):
            raise BinanceDemoError("Binance public 24-hour ticker response is invalid.")
        return payload

    async def get_flow_market_selection(self) -> dict:
        """Return 24h leaders that are confirmed tradable on this Demo USD-M account."""
        exchange_info = await self.get_exchange_info()
        demo_symbols = {
            str(item.get("symbol", "")).upper(): item
            for item in exchange_info.get("symbols", [])
            if isinstance(item, dict)
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
        }
        tickers = await self._public_live_futures_tickers()
        ranked = []
        for item in tickers:
            if not isinstance(item, dict):
                continue
            symbol = str(item.get("symbol", "")).upper()
            if not symbol.endswith("USDT"):
                continue
            demo_contract = demo_symbols.get(symbol)
            tradable = bool(demo_contract and demo_contract.get("status") == "TRADING")
            try:
                change = float(item.get("priceChangePercent"))
                quote_volume = float(item.get("quoteVolume", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if not math.isfinite(change) or not math.isfinite(quote_volume):
                continue
            ranked.append({"symbol": symbol, "change_pct": change, "quote_volume": quote_volume,
                           "tradable": tradable,
                           "status": demo_contract.get("status") if demo_contract else "NOT_LISTED_ON_DEMO"})
        ranked.sort(key=lambda row: (row["change_pct"], row["quote_volume"]), reverse=True)
        gainers = ranked[:20]
        losers = sorted(ranked, key=lambda row: (row["change_pct"], -row["quote_volume"]))[:20]
        return {"exchange": "BINANCE_FUTURES_DEMO", "window": "24h",
                "gainers": gainers, "losers": losers,
                "tradable_symbol_count": sum(1 for item in demo_symbols.values() if item.get("status") == "TRADING"),
                "source": "DEMO_EXCHANGE_INFO_AND_DEMO_24H_TICKER"}

    async def check_flow_symbol(self, symbol: str) -> dict:
        normalized = str(symbol or "").strip().upper()
        if not normalized or not normalized.isalnum() or not normalized.endswith("USDT"):
            return {"symbol": normalized, "tradable": False, "reason": "INVALID_USDT_PERPETUAL_SYMBOL"}
        info = await self.get_exchange_info()
        match = next((item for item in info.get("symbols", [])
                      if isinstance(item, dict) and str(item.get("symbol", "")).upper() == normalized), None)
        tradable = bool(match and match.get("status") == "TRADING"
                        and match.get("contractType") == "PERPETUAL"
                        and match.get("quoteAsset") == "USDT")
        return {"symbol": normalized, "tradable": tradable,
                "status": match.get("status") if match else "NOT_LISTED_ON_DEMO",
                "contract_type": match.get("contractType") if match else None,
                "quote_asset": match.get("quoteAsset") if match else None,
                "reason": None if tradable else "NOT_AVAILABLE_FOR_TRADING_ON_BINANCE_FUTURES_DEMO"}

    def install_exchange_info_snapshot(self, payload: dict, *, fetched_at_monotonic: float | None = None) -> None:
        """Atomically install a validated persistent snapshot in memory."""
        if not isinstance(payload, dict) or not isinstance(payload.get("symbols"), list):
            raise BinanceDemoError("Persisted Binance exchange-rule snapshot is invalid.")
        indexed = {str(item.get("symbol", "")).upper(): item for item in payload["symbols"]
                   if isinstance(item, dict) and item.get("symbol")}
        if not indexed:
            raise BinanceDemoError("Persisted Binance exchange-rule snapshot contains no symbols.")
        self._exchange_symbols_by_name = indexed
        self._exchange_info_cache = payload
        self._exchange_info_cached_at = fetched_at_monotonic if fetched_at_monotonic is not None else time.monotonic()

    def get_cached_exchange_symbol_info(self, symbol: str) -> dict | None:
        """Synchronous O(1) lookup; never performs I/O or awaits a refresh."""
        sym = self._validate_symbol(symbol)
        if self._exchange_info_cache is None:
            raise BinanceDemoError("Binance exchange rules are not loaded in memory.")
        if time.monotonic() - self._exchange_info_cached_at >= self._exchange_info_cache_ttl_seconds:
            raise BinanceDemoError("Binance exchange rules cache is expired; background refresh is required.")
        return self._exchange_symbols_by_name.get(sym)

    async def get_exchange_symbol_info(self, symbol: str) -> dict | None:
        sym = self._validate_symbol(symbol)
        await self.get_exchange_info()
        return self._exchange_symbols_by_name.get(sym)

    async def get_symbol_price(self, symbol: str) -> dict:
        return await self._public_get(
            "/fapi/v1/ticker/price",
            {"symbol": symbol.upper()},
        )

    async def get_book_ticker(self, symbol: str, *, timeout_seconds: float = 1.5) -> dict:
        """Read the current best bid/ask with a caller-selectable bounded timeout.

        The short default is retained for latency-sensitive execution preflight.
        The manual panel's read-only contract preview may use a longer timeout
        so a transient Demo REST delay does not incorrectly show the contract
        as unavailable; it still fails closed when the quote cannot be fetched.
        """
        sym = self._validate_symbol(symbol)
        result = await self._public_get(
            "/fapi/v1/ticker/bookTicker",
            {"symbol": sym},
            timeout_seconds=max(0.1, min(8.0, float(timeout_seconds))),
        )
        if not isinstance(result, dict):
            raise BinanceDemoError("Binance Demo book-ticker response is invalid.")
        try:
            bid = float(result.get("bidPrice"))
            ask = float(result.get("askPrice"))
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance Demo book-ticker bid/ask is invalid.") from exc
        if not math.isfinite(bid) or not math.isfinite(ask) or bid <= 0 or ask < bid:
            raise BinanceDemoError("Binance Demo book-ticker bid/ask is invalid.")
        return result

    async def create_user_data_listen_key(self) -> str:
        self._require_credentials()
        client = await self._get_http_client()
        response = await asyncio.wait_for(
            client.post(f"{self.base_url}/fapi/v1/listenKey", headers={"X-MBX-APIKEY": self.api_key}),
            timeout=10.0,
        )
        if response.is_error:
            raise BinanceDemoError(f"Binance Demo listenKey creation failed ({response.status_code}).")
        payload = response.json()
        key = str(payload.get("listenKey") or "").strip()
        if not key:
            raise BinanceDemoError("Binance Demo did not return a listenKey.")
        return key

    async def keepalive_user_data_listen_key(self, listen_key: str) -> None:
        self._require_credentials()
        client = await self._get_http_client()
        response = await asyncio.wait_for(
            client.put(f"{self.base_url}/fapi/v1/listenKey", params={"listenKey": listen_key}, headers={"X-MBX-APIKEY": self.api_key}),
            timeout=10.0,
        )
        if response.is_error:
            raise BinanceDemoError(f"Binance Demo listenKey keepalive failed ({response.status_code}).")

    @staticmethod
    def user_data_stream_url(listen_key: str) -> str:
        key = str(listen_key or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{20,256}", key):
            raise BinanceDemoError("Invalid Binance Demo listenKey.")
        return f"wss://demo-fstream.binance.com/ws/{key}"

    async def get_account(self, *, preflight: bool = False) -> dict:
        # Binance recommends Account Information V3 as the replacement for V2.
        # Preflight reads are single-attempt and tightly bounded; an unavailable
        # account snapshot must reject the candidate rather than consume its TTL.
        result = await self._signed_request(
            "GET", "/fapi/v3/account", {},
            request_timeout_seconds=1.5 if preflight else None,
            retry_read_errors=not preflight,
        )
        if not isinstance(result, dict):
            raise BinanceDemoError("Binance Demo account response must be an object.")
        for field in ("totalWalletBalance", "totalMarginBalance"):
            try:
                value = float(result[field])
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                raise BinanceDemoError(f"Binance Demo account response is missing valid {field}.") from exc
            if not math.isfinite(value) or value < 0:
                raise BinanceDemoError(f"Binance Demo account response has invalid {field}.")
        return result

    @staticmethod
    def _validate_symbol(symbol: str) -> str:
        value = str(symbol or "").strip().upper()
        if not re.fullmatch(r"[A-Z0-9]{3,30}", value):
            raise BinanceDemoError("Invalid Binance symbol.")
        return value

    @staticmethod
    def _validate_client_order_id(client_order_id: str) -> str:
        value = str(client_order_id or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", value):
            raise BinanceDemoError("clientOrderId must be 1-36 alphanumeric, underscore, or hyphen characters.")
        return value

    async def get_algo_order(self, *, symbol: str, algo_id: str | int | None = None, client_algo_id: str | None = None) -> dict:
        sym = self._validate_symbol(symbol)
        if (algo_id is None) == (client_algo_id is None):
            raise BinanceDemoError("Provide exactly one of algo_id or client_algo_id.")
        params = {"symbol": sym}
        if algo_id is not None:
            params["algoId"] = str(algo_id)
        else:
            params["clientAlgoId"] = self._validate_client_order_id(client_algo_id)
        result = await self._signed_request("GET", "/fapi/v1/algoOrder", params)
        if not isinstance(result, dict):
            raise BinanceDemoError("Unexpected Binance Demo algo-order response.")
        return self._normalize_algo_order(result)

    @staticmethod
    def _normalize_algo_order(row: dict) -> dict:
        normalized = dict(row)
        normalized["orderId"] = row.get("algoId", row.get("orderId"))
        normalized["clientOrderId"] = row.get("clientAlgoId", row.get("clientOrderId"))
        normalized["status"] = str(row.get("algoStatus", row.get("status", ""))).upper()
        normalized["type"] = row.get("orderType", row.get("type"))
        normalized["stopPrice"] = row.get("triggerPrice", row.get("stopPrice"))
        normalized["isAlgoOrder"] = True
        return normalized

    async def get_order(self, *, symbol: str, order_id: str | int | None = None, client_order_id: str | None = None) -> dict:
        sym = self._validate_symbol(symbol)
        if (order_id is None) == (client_order_id is None):
            raise BinanceDemoError("Provide exactly one of order_id or client_order_id.")
        params = {"symbol": sym}
        if order_id is not None:
            if not str(order_id).strip():
                raise BinanceDemoError("order_id must be non-empty.")
            params["orderId"] = str(order_id)
        else:
            params["origClientOrderId"] = self._validate_client_order_id(client_order_id)
        try:
            return await self._signed_request("GET", "/fapi/v1/order", params)
        except BinanceDemoError as ordinary_error:
            # Only Binance's explicit -2013 response is an order miss. Auth,
            # rate-limit, timestamp and transport failures must never be
            # reclassified as an absent order.
            if "-2013" not in str(ordinary_error) or "Order does not exist" not in str(ordinary_error):
                raise
            try:
                # Conditional orders live in the Algo Service namespace.
                return await self.get_algo_order(
                    symbol=sym,
                    **(
                        {"client_algo_id": client_order_id}
                        if client_order_id is not None
                        else {"algo_id": order_id}
                    ),
                )
            except BinanceDemoError as algo_lookup_error:
                if "-2013" not in str(algo_lookup_error) or "Order does not exist" not in str(algo_lookup_error):
                    raise
                # Binance documents a strictly-less-than-seven-day query
                # window. A full seven days can be rejected by the endpoint.
                # Query a complete bounded window and never call an empty or
                # truncated result proof of absence.
                end_ms = int(time.time() * 1000)
                history_window_ms = 7 * 24 * 60 * 60 * 1000 - 60_000
                start_ms = max(0, end_ms - history_window_ms)
                try:
                    history = await self.get_all_algo_orders(
                        symbol=sym,
                        start_time_ms=start_ms,
                        end_time_ms=end_ms,
                        limit=1000,
                    )
                except BinanceDemoError as history_error:
                    raise BinanceDemoError(
                        "Binance standard and single Algo lookups missed, but Algo history could not be verified; "
                        "protection remains unresolved."
                    ) from history_error
                if len(history) >= 1000:
                    raise BinanceDemoError(
                        "Algo-order history is truncated; terminal protection cannot be verified."
                    )
                matches = [
                    item for item in history
                    if (
                        (client_order_id is not None and
                         str(item.get("clientOrderId") or item.get("clientAlgoId") or "") == client_order_id)
                        or
                        (order_id is not None and
                         str(item.get("orderId") or item.get("algoId") or "") == str(order_id))
                    )
                ]
                if len(matches) == 1:
                    return matches[0]
                if len(matches) > 1:
                    raise BinanceDemoError("Algo-order history contains duplicate identifiers; protection remains unverified.")
                raise BinanceDemoOrderNotFound(
                    f"No standard or conditional Algo order exists for {sym} "
                    f"({client_order_id or order_id}) in the complete retained Algo-order history."
                ) from ordinary_error

    async def get_open_algo_orders(self, *, symbol: str | None = None) -> list:
        params = {"symbol": self._validate_symbol(symbol)} if symbol else {}
        result = await self._signed_request("GET", "/fapi/v1/openAlgoOrders", params)
        if not isinstance(result, list):
            raise BinanceDemoError("Unexpected Binance Demo open Algo-order response shape.")
        return [self._normalize_algo_order(row) for row in result if isinstance(row, dict)]

    async def verify_protective_algo_order(self, *, symbol: str, algo_id: str | int | None = None,
                                           client_algo_id: str | None = None,
                                           expected_side: str, expected_type: str,
                                           expected_trigger: float,
                                           expected_reduce_only: bool = False,
                                           expected_quantity: float | None = None) -> dict:
        """Independently verify an Algo order, falling back to its clientAlgoId.

        Binance Demo may reject an algoId lookup even when the acknowledged
        conditional order is retrievable by clientAlgoId. A failed lookup by
        exchange ID must not be treated as proof that the protection is absent.
        """
        sym = self._validate_symbol(symbol)
        if algo_id is None and client_algo_id is None:
            raise BinanceDemoError("Protective verification requires an algo_id or client_algo_id.")
        # Binance Demo has intermittently returned -2013 from the single-order
        # Algo endpoint for orders that are simultaneously present in
        # openAlgoOrders. Reconcile against the exchange's authoritative open
        # list first, matching both identifiers when available. This avoids
        # treating an endpoint-specific lookup miss as an absent live order.
        open_rows = await self.get_open_algo_orders(symbol=sym)
        wanted_id = str(algo_id) if algo_id is not None else None
        wanted_client = str(client_algo_id) if client_algo_id is not None else None
        matches = [
            item for item in open_rows
            if (
                (wanted_id is not None and str(item.get("orderId") or "") == wanted_id)
                or
                (wanted_client is not None and str(item.get("clientOrderId") or "") == wanted_client)
            )
        ]
        if len(matches) > 1:
            raise BinanceDemoError("Multiple open Binance Algo orders matched one protective identity; refusing ambiguous verification.")
        if matches:
            row = matches[0]
        else:
            # Only fall back to the individual Algo lookup when the open list
            # does not contain the order. Preserve real transport/auth failures.
            lookup_errors = []
            row = None
            for lookup in (
                ({"client_algo_id": client_algo_id} if client_algo_id is not None else None),
                ({"algo_id": algo_id} if algo_id is not None else None),
            ):
                if lookup is None:
                    continue
                try:
                    row = await self.get_algo_order(symbol=sym, **lookup)
                    break
                except BinanceDemoError as exc:
                    lookup_errors.append(str(exc))
            if row is None:
                raise BinanceDemoError(
                    "Protective Algo order not found in openAlgoOrders or individual lookup: "
                    + " | ".join(lookup_errors)
                )
        status = str(row.get("status", "")).upper()
        try:
            actual_trigger = float(row.get("stopPrice"))
            expected = float(expected_trigger)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance protective order omitted a valid trigger price.") from exc
        checks = {
            "symbol": str(row.get("symbol", "")).upper() == sym,
            "side": str(row.get("side", "")).upper() == str(expected_side).upper(),
            "type": str(row.get("type", "")).upper() == str(expected_type).upper(),
            "protection_mode": (
                str(row.get("reduceOnly", "")).lower() in {"true", "1"}
                and str(row.get("closePosition", "")).lower() not in {"true", "1"}
                if expected_reduce_only else
                str(row.get("closePosition", "")).lower() in {"true", "1"}
            ),
            "quantity": (
                expected_quantity is None or math.isclose(
                    float(row.get("quantity") or row.get("origQty") or 0),
                    float(expected_quantity), rel_tol=1e-9, abs_tol=1e-12
                )
            ),
            "trigger_price": math.isfinite(actual_trigger) and math.isclose(actual_trigger, expected, rel_tol=1e-9, abs_tol=1e-10),
            "status": status in {"NEW", "ACTIVE", "WORKING"},
        }
        if not all(checks.values()):
            raise BinanceDemoError("Binance protective Algo order verification failed: " + ",".join(k for k,v in checks.items() if not v))
        return {**row, "verified": True, "verified_values": {
            "symbol": sym, "side": str(row.get("side")).upper(),
            "type": str(row.get("type")).upper(), "trigger_price": actual_trigger,
            "status": status, "algo_id": str(algo_id),
        }}

    async def get_all_algo_orders(self, *, symbol: str, start_time_ms: int, end_time_ms: int, limit: int = 1000) -> list:
        """Read historical Binance Algo Service orders for a bounded audit window."""
        sym = self._validate_symbol(symbol)
        if isinstance(start_time_ms, bool) or isinstance(end_time_ms, bool):
            raise BinanceDemoError("Algo-order history timestamps must be integers.")
        start = int(start_time_ms)
        end = int(end_time_ms)
        size = int(limit)
        if start < 0 or end < start or not 1 <= size <= 1000:
            raise BinanceDemoError("Invalid algo-order history query window.")
        result = await self._signed_request(
            "GET", "/fapi/v1/allAlgoOrders",
            {"symbol": sym, "startTime": start, "endTime": end, "limit": size},
        )
        if not isinstance(result, list):
            raise BinanceDemoError("Unexpected Binance Demo algo-order history response shape.")
        return [self._normalize_algo_order(row) for row in result if isinstance(row, dict)]

    async def get_open_orders(self, *, symbol: str) -> list:
        """Fetch standard and conditional open orders concurrently for one symbol."""
        sym = self._validate_symbol(symbol)

        async def fetch(endpoint: str):
            try:
                return await self._signed_request("GET", endpoint, {"symbol": sym}, request_timeout_seconds=1.5, retry_read_errors=False)
            except Exception as exc:
                raise BinanceDemoError(
                    f"Binance Demo {endpoint.rsplit('/', 1)[-1]} lookup failed: "
                    f"{type(exc).__name__}: {' '.join(str(exc).split())[:120]}"
                ) from exc

        regular, algo = await asyncio.gather(
            fetch("/fapi/v1/openOrders"),
            fetch("/fapi/v1/openAlgoOrders"),
        )
        if not isinstance(regular, list):
            raise BinanceDemoError("Binance Demo standard open-orders response was not a list.")
        if not isinstance(algo, list):
            raise BinanceDemoError("Binance Demo conditional Algo open-orders response was not a list.")
        return regular + [self._normalize_algo_order(row) for row in algo if isinstance(row, dict)]

    async def get_all_open_orders(self) -> list:
        regular = await self._signed_request("GET", "/fapi/v1/openOrders", {})
        algo = await self._signed_request("GET", "/fapi/v1/openAlgoOrders", {})
        if not isinstance(regular, list) or not isinstance(algo, list):
            raise BinanceDemoError("Unexpected account open-orders response shape.")
        return regular + [self._normalize_algo_order(row) for row in algo if isinstance(row, dict)]

    async def get_all_orders(self, *, symbol: str, start_time_ms: int, end_time_ms: int, limit: int = 1000) -> list:
        """Read authoritative order history for a bounded reconciliation window."""
        sym = self._validate_symbol(symbol)
        if isinstance(start_time_ms, bool) or isinstance(end_time_ms, bool):
            raise BinanceDemoError("Order-history timestamps must be integers.")
        start = int(start_time_ms)
        end = int(end_time_ms)
        size = int(limit)
        if start < 0 or end < start or not 1 <= size <= 1000:
            raise BinanceDemoError("Invalid order-history query window.")
        result = await self._signed_request(
            "GET", "/fapi/v1/allOrders",
            {"symbol": sym, "startTime": start, "endTime": end, "limit": size},
        )
        if not isinstance(result, list):
            raise BinanceDemoError("Unexpected order-history response shape.")
        return result


    async def cancel_algo_order(self, *, symbol: str, algo_id: str | int | None = None, client_algo_id: str | None = None) -> dict:
        sym = self._validate_symbol(symbol)
        if (algo_id is None) == (client_algo_id is None):
            raise BinanceDemoError("Provide exactly one of algo_id or client_algo_id.")
        params = {"symbol": sym}
        if algo_id is not None:
            params["algoId"] = str(algo_id)
        else:
            params["clientAlgoId"] = self._validate_client_order_id(client_algo_id)
        logger.info(
            "BINANCE_ALGO_CANCEL_REQUEST symbol=%s algo_id=%s client_algo_id=%s",
            sym, params.get("algoId", ""), params.get("clientAlgoId", ""),
        )
        try:
            result = await self._signed_request("DELETE", "/fapi/v1/algoOrder", params)
        except Exception as exc:
            logger.warning(
                "BINANCE_ALGO_CANCEL_ERROR symbol=%s algo_id=%s client_algo_id=%s error_type=%s",
                sym, params.get("algoId", ""), params.get("clientAlgoId", ""), type(exc).__name__,
            )
            # Binance may return -2011/-2013 when the Algo has already
            # triggered, expired, or been removed. Treat this as idempotent
            # success only after the authoritative open-Algo list confirms
            # that the exact order is no longer live.
            error_text = str(exc)
            if "-2011" in error_text or "-2013" in error_text:
                try:
                    live = await self.get_open_algo_orders(symbol=sym)
                except Exception as lookup_error:
                    raise BinanceDemoError(
                        "Algo cancellation outcome is uncertain; open-order verification failed."
                    ) from lookup_error
                requested_id = str(params.get("algoId") or "")
                requested_client_id = str(params.get("clientAlgoId") or "")
                still_live = any(
                    (requested_id and str(row.get("orderId") or row.get("algoId") or "") == requested_id)
                    or (requested_client_id and str(row.get("clientOrderId") or row.get("clientAlgoId") or "") == requested_client_id)
                    for row in live
                )
                if not still_live:
                    logger.info(
                        "BINANCE_ALGO_CANCEL_ALREADY_ABSENT symbol=%s algo_id=%s client_algo_id=%s",
                        sym, requested_id, requested_client_id,
                    )
                    return {
                        "symbol": sym, "orderId": requested_id or None,
                        "clientOrderId": requested_client_id or None,
                        "status": "NOT_FOUND_TERMINAL", "verified_absent": True,
                    }
            raise
        if not isinstance(result, dict):
            raise BinanceDemoError("Unexpected Binance Demo algo-cancel response.")
        normalized = self._normalize_algo_order(result)
        logger.info(
            "BINANCE_ALGO_CANCEL_RESPONSE symbol=%s algo_id=%s client_algo_id=%s status=%s",
            sym, normalized.get("orderId", ""), normalized.get("clientOrderId", ""),
            normalized.get("status", ""),
        )
        return normalized

    async def cancel_order(self, *, symbol: str, order_id: str | int | None = None, client_order_id: str | None = None) -> dict:
        sym = self._validate_symbol(symbol)
        if (order_id is None) == (client_order_id is None):
            raise BinanceDemoError("Provide exactly one of order_id or client_order_id.")
        params = {"symbol": sym}
        if order_id is not None:
            if not str(order_id).strip():
                raise BinanceDemoError("order_id must be non-empty.")
            params["orderId"] = str(order_id)
        else:
            params["origClientOrderId"] = self._validate_client_order_id(client_order_id)
        try:
            return await self._signed_request("DELETE", "/fapi/v1/order", params)
        except BinanceDemoError as ordinary_error:
            try:
                return await self.cancel_algo_order(
                    symbol=sym, algo_id=order_id, client_algo_id=client_order_id
                )
            except BinanceDemoError:
                raise ordinary_error

    async def get_position_mode(self, *, force_refresh: bool = False) -> dict:
        now = time.monotonic()
        cached = self._position_mode_cache
        if not force_refresh and cached is not None and now - self._position_mode_cached_at < self._position_mode_cache_ttl_seconds:
            return dict(cached)
        async with self._position_mode_lock:
            now = time.monotonic()
            cached = self._position_mode_cache
            if not force_refresh and cached is not None and now - self._position_mode_cached_at < self._position_mode_cache_ttl_seconds:
                return dict(cached)
            result = await self._signed_request("GET", "/fapi/v1/positionSide/dual", {}, request_timeout_seconds=1.5, retry_read_errors=False)
            if not isinstance(result, dict) or "dualSidePosition" not in result:
                raise BinanceDemoError("Position-mode response is invalid; protective order placement fails closed.")
            self._position_mode_cache = dict(result)
            self._position_mode_cached_at = time.monotonic()
            return dict(result)

    async def get_leverage_bracket_for_notional(self, *, symbol: str, notional: float) -> dict:
        """Fetch the symbol's signed Binance Futures leverage brackets and resolve the tier for notional."""
        sym = self._validate_symbol(symbol)
        try:
            amount = float(notional)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Invalid notional for leverage-bracket lookup.") from exc
        if not math.isfinite(amount) or amount <= 0:
            raise BinanceDemoError("Notional for leverage-bracket lookup must be positive and finite.")
        payload = await self._signed_request("GET", "/fapi/v1/leverageBracket", {"symbol": sym})
        rows = payload if isinstance(payload, list) else [payload] if isinstance(payload, dict) else []
        row = next((item for item in rows if isinstance(item, dict) and str(item.get("symbol", "")).upper() == sym), None)
        brackets = row.get("brackets") if row else None
        if not isinstance(brackets, list) or not brackets:
            raise BinanceDemoError("Binance did not return leverage brackets for the selected symbol.")
        parsed = []
        for item in brackets:
            if not isinstance(item, dict):
                continue
            try:
                floor = float(item["notionalFloor"])
                cap = float(item["notionalCap"])
                initial = int(item["initialLeverage"])
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(floor) and math.isfinite(cap) and floor >= 0 and cap > floor and initial >= 1:
                parsed.append((floor, cap, initial, item))
        parsed.sort(key=lambda entry: entry[0])
        match = next((entry for entry in parsed if entry[0] <= amount <= entry[1]), None)
        if match is None:
            raise BinanceDemoError("Order notional does not fit any Binance leverage bracket; execution blocked.")
        return {"symbol": sym, "notional": amount, "max_leverage": match[2], "bracket": match[3]}

    async def set_leverage(self, *, symbol: str, leverage: int) -> dict:
        sym = self._validate_symbol(symbol)
        if isinstance(leverage, bool) or not isinstance(leverage, int) or not 1 <= leverage <= 125:
            raise BinanceDemoError("Demo leverage must be an integer between 1 and 125.")
        result = await self._signed_request("POST", "/fapi/v1/leverage", {"symbol": sym, "leverage": leverage})
        if not isinstance(result, dict) or str(result.get("symbol", "")).upper() != sym:
            raise BinanceDemoError("Binance Demo leverage acknowledgement is invalid.")
        try:
            actual = int(result.get("leverage"))
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance Demo leverage acknowledgement is invalid.") from exc
        if actual != leverage:
            raise BinanceDemoError("Binance Demo did not confirm the requested leverage.")
        return result


    async def get_flow_cost_inputs(self, symbol: str) -> dict:
        """Return account taker commission and current funding inputs for Flow pricing."""
        sym = self._validate_symbol(symbol)
        # Commission and funding are independent reads; fetch concurrently so
        # Flow does not pay two sequential network round trips before entry.
        commission, funding = await asyncio.gather(
            self._signed_request(
                "GET", "/fapi/v1/commissionRate", {"symbol": sym},
                request_timeout_seconds=3.0, retry_read_errors=False,
            ),
            self._public_get(
                "/fapi/v1/premiumIndex", {"symbol": sym}, timeout_seconds=3.0,
            ),
        )
        try:
            taker_rate = float(commission.get("takerCommissionRate"))
        except (AttributeError, TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance account taker commission response is invalid.") from exc
        if not math.isfinite(taker_rate) or taker_rate < 0 or taker_rate >= 1:
            raise BinanceDemoError("Binance account taker commission rate is invalid.")
        try:
            funding_rate = float(funding.get("lastFundingRate"))
            next_funding_time = int(funding.get("nextFundingTime"))
            mark_price = float(funding.get("markPrice"))
        except (AttributeError, TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance funding/mark-price response is invalid.") from exc
        if not math.isfinite(funding_rate) or not math.isfinite(mark_price) or mark_price <= 0 or next_funding_time <= 0:
            raise BinanceDemoError("Binance funding/mark-price inputs are invalid.")
        return {
            "taker_fee_rate": taker_rate,
            "funding_rate": funding_rate,
            "next_funding_time_ms": next_funding_time,
            "mark_price": mark_price,
            "source": "BINANCE_DEMO_ACCOUNT_COMMISSION_AND_PREMIUM_INDEX",
        }

    async def get_mark_price(self, symbol: str) -> Decimal:
        """Return Binance MARK_PRICE as Decimal for conditional-trigger validation."""
        sym = self._validate_symbol(symbol)
        payload = await self._public_get("/fapi/v1/premiumIndex", {"symbol": sym}, timeout_seconds=3.0)
        try:
            mark = Decimal(str(payload.get("markPrice")))
        except (AttributeError, InvalidOperation, TypeError, ValueError) as exc:
            raise BinanceDemoError("Binance Demo mark-price response is invalid.") from exc
        if not mark.is_finite() or mark <= 0:
            raise BinanceDemoError("Binance Demo mark price must be positive and finite.")
        return mark

    async def normalize_protective_trigger(self, *, symbol: str, side: str, order_type: str, stop_price: float) -> str:
        """Quantize a trigger to the symbol tick size, rounding away from the market."""
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        kind = str(order_type or "").strip().upper()
        if direction not in {"BUY", "SELL"} or kind not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}:
            raise BinanceDemoError("Invalid protective trigger direction or type.")
        try:
            requested = Decimal(str(stop_price))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise BinanceDemoError("Protective trigger must be a valid decimal.") from exc
        if not requested.is_finite() or requested <= 0:
            raise BinanceDemoError("Protective trigger must be positive and finite.")
        info = await self.get_exchange_symbol_info(sym)
        filters = info.get("filters") if isinstance(info, dict) else None
        price_filter = next((item for item in filters or [] if isinstance(item, dict) and item.get("filterType") == "PRICE_FILTER"), None)
        try:
            tick = Decimal(str(price_filter["tickSize"]))
        except (KeyError, TypeError, InvalidOperation, ValueError) as exc:
            raise BinanceDemoError(f"Binance PRICE_FILTER tickSize is unavailable for {sym}.") from exc
        if not tick.is_finite() or tick <= 0:
            raise BinanceDemoError(f"Binance PRICE_FILTER tickSize is invalid for {sym}.")
        # Stops round away from the current market; targets round away from entry.
        round_up = (kind == "STOP_MARKET" and direction == "BUY") or (kind == "TAKE_PROFIT_MARKET" and direction == "SELL")
        units = (requested / tick).to_integral_value(rounding=ROUND_UP if round_up else ROUND_DOWN)
        normalized = units * tick
        if normalized <= 0:
            raise BinanceDemoError(f"Protective trigger rounds to zero for {sym}.")
        return format(normalized.normalize(), "f")

    def validate_protective_order_params(self, *, symbol: str, side: str, position_side: str, order_type: str, entry_price: float, stop_price: float, client_order_id: str) -> dict:
        """Validate a conditional-order payload locally without sending it to Binance."""
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        pos_side = str(position_side or "").strip().upper()
        kind = str(order_type or "").strip().upper()
        if direction not in {"BUY", "SELL"}:
            raise BinanceDemoError("Protective order side must be BUY or SELL.")
        if pos_side not in {"LONG", "SHORT"}:
            raise BinanceDemoError("position_side must be LONG or SHORT.")
        if kind not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}:
            raise BinanceDemoError("Only STOP_MARKET and TAKE_PROFIT_MARKET protective order types are allowed.")
        try:
            entry = float(entry_price)
            trigger = float(stop_price)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("entry_price and stop_price must be numeric and finite.") from exc
        if isinstance(entry_price, bool) or isinstance(stop_price, bool) or not math.isfinite(entry) or not math.isfinite(trigger) or entry <= 0 or trigger <= 0:
            raise BinanceDemoError("entry_price and stop_price must be positive and finite.")
        expected_side = "SELL" if pos_side == "LONG" else "BUY"
        if direction != expected_side:
            raise BinanceDemoError("Protective order must be opposite the position side.")
        if pos_side == "LONG":
            if kind == "STOP_MARKET" and trigger >= entry:
                raise BinanceDemoError("Long stop-loss trigger must be below entry.")
            if kind == "TAKE_PROFIT_MARKET" and trigger <= entry:
                raise BinanceDemoError("Long take-profit trigger must be above entry.")
        else:
            if kind == "STOP_MARKET" and trigger <= entry:
                raise BinanceDemoError("Short stop-loss trigger must be above entry.")
            if kind == "TAKE_PROFIT_MARKET" and trigger >= entry:
                raise BinanceDemoError("Short take-profit trigger must be below entry.")
        client_id = self._validate_client_order_id(client_order_id)
        return {"symbol": sym, "side": direction, "position_side": pos_side,
                "order_type": kind, "entry_price": entry, "trigger_price": trigger,
                "client_order_id": client_id, "close_position": True,
                "working_type": "MARK_PRICE"}

    async def place_protective_order(self, *, symbol: str, side: str, position_side: str, order_type: str, entry_price: float, stop_price: float, client_order_id: str, prevalidated_trigger_text: str | None = None) -> dict:
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        pos_side = str(position_side or "").strip().upper()
        kind = str(order_type or "").strip().upper()
        if direction not in {"BUY","SELL"}:
            raise BinanceDemoError("Protective order side must be BUY or SELL.")
        if pos_side not in {"LONG","SHORT"}:
            raise BinanceDemoError("position_side must be LONG or SHORT.")
        if kind not in {"STOP_MARKET","TAKE_PROFIT_MARKET"}:
            raise BinanceDemoError("Only STOP_MARKET and TAKE_PROFIT_MARKET protective order types are allowed.")
        try:
            entry = float(entry_price)
            trigger = float(stop_price)
        except (TypeError,ValueError,OverflowError) as exc:
            raise BinanceDemoError("entry_price and stop_price must be numeric and finite.") from exc
        if isinstance(entry_price,bool) or isinstance(stop_price,bool) or not math.isfinite(entry) or not math.isfinite(trigger) or entry <= 0 or trigger <= 0:
            raise BinanceDemoError("entry_price and stop_price must be positive and finite.")
        expected_side = "SELL" if pos_side == "LONG" else "BUY"
        if direction != expected_side:
            raise BinanceDemoError("Protective order must be opposite the position side.")
        if pos_side == "LONG":
            if kind == "STOP_MARKET" and trigger >= entry:
                raise BinanceDemoError("Long stop-loss trigger must be below entry.")
            if kind == "TAKE_PROFIT_MARKET" and trigger <= entry:
                raise BinanceDemoError("Long take-profit trigger must be above entry.")
        else:
            if kind == "STOP_MARKET" and trigger <= entry:
                raise BinanceDemoError("Short stop-loss trigger must be above entry.")
            if kind == "TAKE_PROFIT_MARKET" and trigger >= entry:
                raise BinanceDemoError("Short take-profit trigger must be below entry.")
        # These independent preflight reads used to run serially for each leg.
        # Fetch them concurrently so the SL and TP can reach Binance sooner while
        # retaining the same one-way, symbol-tick and MARK_PRICE safety checks.
        if prevalidated_trigger_text is None:
            mode, trigger_text, mark_price = await asyncio.gather(
                self.get_position_mode(),
                self.normalize_protective_trigger(
                    symbol=sym, side=direction, order_type=kind, stop_price=trigger,
                ),
                self.get_mark_price(sym),
            )
            if bool(mode["dualSidePosition"]):
                raise BinanceDemoError("Hedge mode is unsupported for closePosition protective orders; execution fails closed.")
        else:
            # Caller has performed one shared pair preflight and normalized this
            # leg against the current exchange tick. Avoid repeating identical
            # mode, exchangeInfo and mark-price requests for the sibling leg.
            trigger_text = str(prevalidated_trigger_text)
            if not trigger_text or not math.isfinite(float(trigger_text)) or float(trigger_text) <= 0:
                raise BinanceDemoError("Prevalidated protective trigger is invalid.")
            mark_price = None
        if mark_price is not None and bool(mode["dualSidePosition"]):
            raise BinanceDemoError("Hedge mode is unsupported for closePosition protective orders; execution fails closed.")
        normalized_trigger = Decimal(trigger_text)
        if mark_price is not None:
            if kind == "STOP_MARKET":
                market_valid = normalized_trigger < mark_price if direction == "SELL" else normalized_trigger > mark_price
            else:
                market_valid = normalized_trigger > mark_price if direction == "SELL" else normalized_trigger < mark_price
            if not market_valid:
                raise BinanceDemoError(
                    f"Protective {kind} trigger {trigger_text} is already crossed or immediately executable "
                    f"against MARK_PRICE {format(mark_price, 'f')} for {sym}; protection remains unresolved."
                )
        client_id = self._validate_client_order_id(client_order_id)
        params = {
            "algoType": "CONDITIONAL",
            "symbol": sym,
            "side": direction,
            "type": kind,
            "triggerPrice": trigger_text,
            "closePosition": "true",
            "workingType": "MARK_PRICE",
            "clientAlgoId": client_id,
        }
        result = await self._signed_request("POST", "/fapi/v1/algoOrder", params)
        if not isinstance(result, dict) or result.get("algoId") is None:
            raise BinanceDemoError("Binance Demo did not acknowledge the protective Algo order ID.")
        return self._normalize_algo_order(result)

    async def place_pre_entry_protection_probe_order(
        self, *, symbol: str, side: str, order_type: str, entry_price: float,
        stop_price: float, quantity: float, client_algo_id: str,
    ) -> dict:
        """Probe Binance's documented quantity+reduceOnly Algo contract while flat.

        This method is diagnostic only: it never submits an entry. Any accepted
        probe order must be cancelled and independently confirmed absent.
        """
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        kind = str(order_type or "").strip().upper()
        if direction not in {"BUY", "SELL"} or kind not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}:
            raise BinanceDemoError("Invalid pre-entry protection probe side or type.")
        try:
            qty = Decimal(str(quantity))
            entry = Decimal(str(entry_price))
            trigger = Decimal(str(stop_price))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise BinanceDemoError("Pre-entry protection probe values must be valid decimals.") from exc
        if not all(x.is_finite() and x > 0 for x in (qty, entry, trigger)):
            raise BinanceDemoError("Pre-entry protection probe quantity and prices must be positive and finite.")
        mode = await self.get_position_mode(force_refresh=True)
        if bool(mode.get("dualSidePosition")):
            raise BinanceDemoError("Pre-entry reduce-only Algo probe requires One-way position mode.")
        positions = await self.get_position_risk(symbol=sym)
        open_position = next((row for row in positions if str(row.get("symbol") or "").upper() == sym
                               and abs(float(row.get("positionAmt") or 0)) > 0), None)
        if open_position:
            raise BinanceDemoError("Protection compatibility probe requires a flat symbol; no probe order submitted.")
        mark = await self.get_mark_price(sym)
        if kind == "STOP_MARKET":
            trigger_valid = trigger < mark if direction == "SELL" else trigger > mark
        else:
            trigger_valid = trigger > mark if direction == "SELL" else trigger < mark
        if not trigger_valid:
            raise BinanceDemoError(
                f"Probe {kind} trigger {format(trigger, 'f')} is already crossed against MARK_PRICE {format(mark, 'f')}."
            )
        client_id = self._validate_client_order_id(client_algo_id)
        params = {
            "algoType": "CONDITIONAL", "symbol": sym, "side": direction,
            "type": kind, "quantity": format(qty.normalize(), "f"),
            "reduceOnly": "true", "triggerPrice": format(trigger.normalize(), "f"),
            "workingType": "MARK_PRICE", "clientAlgoId": client_id,
        }
        ack = await self._signed_request("POST", "/fapi/v1/algoOrder", params)
        if not isinstance(ack, dict) or ack.get("algoId") is None:
            raise BinanceDemoError("Binance did not acknowledge the reduce-only pre-entry probe Algo ID.")
        rows = await self.get_open_algo_orders(symbol=sym)
        matches = [row for row in rows if str(row.get("clientOrderId") or "") == client_id]
        if len(matches) != 1:
            raise BinanceDemoError("Accepted probe order was not uniquely visible in Binance openAlgoOrders.")
        row = matches[0]
        checks = {
            "symbol": str(row.get("symbol") or "").upper() == sym,
            "side": str(row.get("side") or "").upper() == direction,
            "type": str(row.get("type") or "").upper() == kind,
            "status": str(row.get("status") or "").upper() in {"NEW", "ACTIVE", "WORKING"},
            "reduce_only": str(row.get("reduceOnly") or "").lower() in {"true", "1"},
            "close_position_false": str(row.get("closePosition") or "").lower() not in {"true", "1"},
            "quantity": math.isclose(float(row.get("quantity") or row.get("origQty") or 0), float(qty), rel_tol=1e-9, abs_tol=1e-12),
            "trigger": math.isclose(float(row.get("stopPrice") or 0), float(trigger), rel_tol=1e-9, abs_tol=1e-12),
        }
        if not all(checks.values()):
            raise BinanceDemoError("Binance pre-entry probe verification failed: " + ",".join(k for k,v in checks.items() if not v))
        logger.warning(
            "FLOW_PRE_ENTRY_REDUCE_ONLY_PROBE_ACCEPTED symbol=%s type=%s client_algo_id=%s quantity=%s trigger=%s",
            sym, kind, client_id, format(qty, "f"), format(trigger, "f"),
        )
        return row

    async def place_stop_loss(self, *, symbol: str, side: str, position_side: str, entry_price: float, stop_price: float, client_order_id: str, prevalidated_trigger_text: str | None = None) -> dict:
        return await self.place_protective_order(symbol=symbol, side=side, position_side=position_side, order_type="STOP_MARKET", entry_price=entry_price, stop_price=stop_price, client_order_id=client_order_id, prevalidated_trigger_text=prevalidated_trigger_text)

    async def place_take_profit(self, *, symbol: str, side: str, position_side: str, entry_price: float, stop_price: float, client_order_id: str, prevalidated_trigger_text: str | None = None) -> dict:
        return await self.place_protective_order(symbol=symbol, side=side, position_side=position_side, order_type="TAKE_PROFIT_MARKET", entry_price=entry_price, stop_price=stop_price, client_order_id=client_order_id, prevalidated_trigger_text=prevalidated_trigger_text)

    async def place_trailing_stop_algo(
        self, *, symbol: str, side: str, quantity: float,
        activation_price: float, callback_rate: float, client_algo_id: str,
    ) -> dict:
        """Place a reduce-only Binance USD-M conditional trailing stop in one-way mode."""
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        if direction not in {"BUY", "SELL"}:
            raise BinanceDemoError("Trailing-stop side must be BUY or SELL.")
        try:
            qty, activation, callback = float(quantity), float(activation_price), float(callback_rate)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Trailing-stop quantity, activation price and callback rate must be numeric.") from exc
        if not all(math.isfinite(value) and value > 0 for value in (qty, activation, callback)):
            raise BinanceDemoError("Trailing-stop values must be positive and finite.")
        if not 0.1 <= callback <= 5.0:
            raise BinanceDemoError("Binance trailing-stop callback rate must be between 0.1% and 5%.")
        mode = await self.get_position_mode()
        if bool(mode.get("dualSidePosition")):
            raise BinanceDemoError("Trailing stop requires one-way position mode.")
        client_id = self._validate_client_order_id(client_algo_id)
        result = await self._signed_request("POST", "/fapi/v1/algoOrder", {
            "algoType": "CONDITIONAL", "symbol": sym, "side": direction,
            "type": "TRAILING_STOP_MARKET", "quantity": qty,
            "reduceOnly": "true", "activatePrice": activation,
            "callbackRate": callback, "workingType": "MARK_PRICE",
            "clientAlgoId": client_id, "newOrderRespType": "ACK",
        })
        if not isinstance(result, dict) or result.get("algoId") is None:
            raise BinanceDemoError("Binance Demo did not acknowledge the trailing Algo order ID.")
        return self._normalize_algo_order(result)

    async def close_position_market_order(self, *, symbol: str, position_side: str, side: str, quantity: float, client_order_id: str) -> dict:
        """Close a verified quantity in one-way mode using reduceOnly; never opens/reverses."""
        sym = self._validate_symbol(symbol)
        pos_side = str(position_side or "").strip().upper()
        direction = str(side or "").strip().upper()
        if pos_side not in {"LONG","SHORT"}:
            raise BinanceDemoError("position_side must be LONG or SHORT.")
        expected_side = "SELL" if pos_side == "LONG" else "BUY"
        if direction != expected_side:
            raise BinanceDemoError("Close order must be opposite the position side.")
        try:
            qty = float(quantity)
        except (TypeError,ValueError,OverflowError) as exc:
            raise BinanceDemoError("Close quantity must be positive and finite.") from exc
        if isinstance(quantity,bool) or not math.isfinite(qty) or qty <= 0:
            raise BinanceDemoError("Close quantity must be positive and finite.")
        client_id = self._validate_client_order_id(client_order_id)
        mode = await self.get_position_mode()
        if bool(mode["dualSidePosition"]):
            raise BinanceDemoError("Hedge mode is unsupported for reduce-only market closes; execution fails closed.")
        # Binance only permits closePosition=true on STOP_MARKET and
        # TAKE_PROFIT_MARKET. A MARKET close must use exact quantity + reduceOnly.
        params = {
            "symbol":sym,
            "side":direction,
            "type":"MARKET",
            "quantity":qty,
            "reduceOnly":"true",
            "newClientOrderId":client_id,
            "newOrderRespType":"RESULT",
        }
        return await self._signed_request("POST","/fapi/v1/order",params)

    async def start_user_data_stream(self) -> str:
        """Create or renew a Binance Futures Demo listenKey (API-key header only)."""
        self._require_credentials()
        client = await self._get_http_client()
        response = await client.post(
            f"{self.base_url}/fapi/v1/listenKey",
            headers={"X-MBX-APIKEY": self.api_key},
        )
        if response.is_error:
            raise BinanceDemoError(f"Binance Demo listenKey creation failed ({response.status_code}): {response.text[:300]}")
        payload = response.json()
        key = payload.get("listenKey") if isinstance(payload, dict) else None
        if not isinstance(key, str) or not key.strip():
            raise BinanceDemoError("Binance Demo returned an invalid listenKey.")
        return key

    async def keepalive_user_data_stream(self) -> None:
        """Extend the Futures Demo listenKey lifetime using the API-key header."""
        self._require_credentials()
        client = await self._get_http_client()
        response = await client.put(
            f"{self.base_url}/fapi/v1/listenKey",
            headers={"X-MBX-APIKEY": self.api_key},
        )
        if response.is_error:
            raise BinanceDemoError(f"Binance Demo listenKey keepalive failed ({response.status_code}): {response.text[:300]}")

    async def get_position_risk(self, *, symbol: str | None = None) -> list:
        params = {"symbol": self._validate_symbol(symbol)} if symbol else {}
        # V3 returns symbols with positions/open orders, enough for exposure reconciliation.
        result = await self._signed_request("GET", "/fapi/v3/positionRisk", params, request_timeout_seconds=1.5, retry_read_errors=False)
        if not isinstance(result, list) or any(not isinstance(row, dict) for row in result):
            raise BinanceDemoError("Unexpected Binance Demo V3 position-risk response shape.")
        return result

    async def ensure_isolated_margin(self, *, symbol: str) -> dict:
        """Require verified ISOLATED margin before any new entry; never switch an active symbol."""
        sym = self._validate_symbol(symbol)
        rows = await self.get_position_risk(symbol=sym)
        matches = [row for row in rows if str(row.get("symbol", "")).upper() == sym]
        if len(matches) > 1:
            raise BinanceDemoError(f"Cannot verify a unique Binance margin-mode row for {sym}; entry blocked.")
        row = matches[0] if matches else None
        mode = str((row or {}).get("marginType", "")).strip().upper()
        if mode == "ISOLATED":
            return {"symbol": sym, "margin_type": "ISOLATED", "verified": True, "changed": False}
        if mode and mode != "CROSSED":
            raise BinanceDemoError(f"Binance margin mode for {sym} is missing or unrecognized; entry blocked.")
        try:
            position_amt = float((row or {}).get("positionAmt", 0) or 0)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError(f"Cannot verify position quantity for {sym}; entry blocked.") from exc
        if not math.isfinite(position_amt) or position_amt != 0:
            raise BinanceDemoError(f"{sym} has an active Cross position; refusing to change its margin mode.")
        open_orders = await self.get_open_orders(symbol=sym)
        if open_orders:
            raise BinanceDemoError(f"{sym} has open orders; refusing to change its margin mode.")
        already_isolated = False
        try:
            result = await self._signed_request(
                "POST", "/fapi/v1/marginType", {"symbol": sym, "marginType": "ISOLATED"}
            )
        except BinanceDemoError as exc:
            # Binance returns -4046 when the symbol is already in the requested
            # margin mode. This is an idempotent success, not an entry failure.
            # Do not swallow any other exchange error.
            already_isolated = bool(re.search(r"""['"]code['"]\s*:\s*-4046\b""", str(exc)))
            if not already_isolated:
                raise
            result = None
        if not already_isolated and (
            not isinstance(result, dict) or str(result.get("code", "")) not in {"", "200"}
        ):
            raise BinanceDemoError(f"Binance did not acknowledge Isolated margin for {sym}.")
        verified_rows = await self.get_position_risk(symbol=sym)
        verified = [item for item in verified_rows if str(item.get("symbol", "")).upper() == sym]
        if len(verified) > 1:
            raise BinanceDemoError(f"Binance Isolated margin verification is ambiguous for {sym}; entry blocked.")
        if verified and str(verified[0].get("marginType", "")).strip().upper() != "ISOLATED":
            raise BinanceDemoError(f"Binance Isolated margin verification failed for {sym}; entry blocked.")
        # Binance -4046 explicitly means no change is needed because the
        # requested ISOLATED mode is already active. When flat symbols are
        # omitted from positionRisk, this exchange response is authoritative.
        verification_source = (
            "POSITION_RISK" if verified else
            "BINANCE_MARGIN_TYPE_ALREADY_SET" if already_isolated else
            "BINANCE_MARGIN_TYPE_ACK"
        )
        return {"symbol": sym, "margin_type": "ISOLATED", "verified": True,
                "changed": False if already_isolated else True,
                "verification_source": verification_source}

    async def get_user_trades(self, *, symbol: str, order_id: str | int | None = None,
                              start_time_ms: int | None = None, end_time_ms: int | None = None,
                              limit: int = 1000, from_id: int | None = None) -> list:
        sym = self._validate_symbol(symbol)
        params = {"symbol": sym}
        if from_id is not None:
            if int(from_id) < 0:
                raise BinanceDemoError("from_id must be non-negative.")
            params["fromId"] = int(from_id)
        if order_id is not None:
            if not str(order_id).strip():
                raise BinanceDemoError("order_id must be non-empty.")
            params["orderId"] = str(order_id)
        if start_time_ms is not None:
            params["startTime"] = int(start_time_ms)
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        if not 1 <= int(limit) <= 1000:
            raise BinanceDemoError("Trade-history limit must be between 1 and 1000.")
        params["limit"] = int(limit)
        result = await self._signed_request("GET", "/fapi/v1/userTrades", params)
        if not isinstance(result, list):
            raise BinanceDemoError("Unexpected user-trades response shape.")
        return result


    async def place_market_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: float,
        client_order_id: str | None = None,
    ) -> dict:
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        if direction not in {"BUY","SELL"}:
            raise BinanceDemoError("Market order side must be BUY or SELL.")
        try:
            qty = float(quantity)
        except (TypeError,ValueError,OverflowError) as exc:
            raise BinanceDemoError("quantity must be numeric and finite.") from exc
        if isinstance(quantity,bool) or not math.isfinite(qty) or qty <= 0:
            raise BinanceDemoError("quantity must be positive and finite.")
        params = {"symbol": sym,"side":direction,"type":"MARKET","quantity":qty,"newOrderRespType":"RESULT"}
        if client_order_id is not None:
            params["newClientOrderId"] = self._validate_client_order_id(client_order_id)
        return await self._signed_request("POST","/fapi/v1/order",params)
