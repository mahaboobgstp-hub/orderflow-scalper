import asyncio
import hashlib
import hmac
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
        self._exchange_info_cache_ttl_seconds = 900.0
        self._exchange_info_lock = asyncio.Lock()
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
                    detail = response.text[:500]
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
                                           expected_trigger: float) -> dict:
        """Independently verify an Algo order, falling back to its clientAlgoId.

        Binance Demo may reject an algoId lookup even when the acknowledged
        conditional order is retrievable by clientAlgoId. A failed lookup by
        exchange ID must not be treated as proof that the protection is absent.
        """
        sym = self._validate_symbol(symbol)
        if algo_id is None and client_algo_id is None:
            raise BinanceDemoError("Protective verification requires an algo_id or client_algo_id.")
        try:
            row = await self.get_algo_order(symbol=sym, algo_id=algo_id) if algo_id is not None else await self.get_algo_order(symbol=sym, client_algo_id=client_algo_id)
        except BinanceDemoError as algo_lookup_error:
            if client_algo_id is None or algo_id is None:
                raise
            try:
                row = await self.get_algo_order(symbol=sym, client_algo_id=client_algo_id)
            except BinanceDemoError as client_lookup_error:
                raise BinanceDemoError(
                    "Binance protective Algo order lookup failed by algoId and clientAlgoId: "
                    f"{client_lookup_error}"
                ) from algo_lookup_error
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
        result = await self._signed_request("DELETE", "/fapi/v1/algoOrder", params)
        if not isinstance(result, dict):
            raise BinanceDemoError("Unexpected Binance Demo algo-cancel response.")
        return self._normalize_algo_order(result)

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

    async def get_position_mode(self) -> dict:
        result = await self._signed_request("GET", "/fapi/v1/positionSide/dual", {}, request_timeout_seconds=1.5, retry_read_errors=False)
        if not isinstance(result, dict) or "dualSidePosition" not in result:
            raise BinanceDemoError("Position-mode response is invalid; protective order placement fails closed.")
        return result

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


    async def place_protective_order(self, *, symbol: str, side: str, position_side: str, order_type: str, entry_price: float, stop_price: float, client_order_id: str) -> dict:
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
        mode = await self.get_position_mode()
        if bool(mode["dualSidePosition"]):
            raise BinanceDemoError("Hedge mode is unsupported for closePosition protective orders; execution fails closed.")
        client_id = self._validate_client_order_id(client_order_id)
        params = {
            "algoType": "CONDITIONAL",
            "symbol": sym,
            "side": direction,
            "type": kind,
            "triggerPrice": trigger,
            "closePosition": "true",
            "workingType": "MARK_PRICE",
            "clientAlgoId": client_id,
        }
        result = await self._signed_request("POST", "/fapi/v1/algoOrder", params)
        if not isinstance(result, dict) or result.get("algoId") is None:
            raise BinanceDemoError("Binance Demo did not acknowledge the protective Algo order ID.")
        return self._normalize_algo_order(result)

    async def cancel_limit_order_confirmed(
        self, *, symbol: str, order_id: str | int | None = None,
        client_order_id: str | None = None,
    ) -> dict:
        """Cancel a standard LIMIT entry and verify its authoritative terminal state.

        A successful DELETE acknowledgement is not treated as proof of cancellation:
        Binance can race a fill against the cancel request. The follow-up GET is the
        source of truth, and FILLED is reported distinctly so callers must protect it.
        """
        sym = self._validate_symbol(symbol)
        if (order_id is None) == (client_order_id is None):
            raise BinanceDemoError("Provide exactly one of order_id or client_order_id.")
        cancel_result = await self.cancel_order(
            symbol=sym, order_id=order_id, client_order_id=client_order_id,
        )
        authoritative = await self.get_order(
            symbol=sym, order_id=order_id, client_order_id=client_order_id,
        )
        status = str(authoritative.get("status") or "").upper()
        if status not in {"CANCELED", "EXPIRED", "FILLED", "NEW", "PARTIALLY_FILLED"}:
            raise BinanceDemoError("LIMIT cancellation returned an unsupported or ambiguous exchange state.")
        if status in {"NEW", "PARTIALLY_FILLED"}:
            raise BinanceDemoError("LIMIT order remains executable after cancellation; entry state is not safe to release.")
        return {
            "status": "FILLED_DURING_CANCEL" if status == "FILLED" else "CANCELLED_CONFIRMED",
            "exchange_status": status,
            "cancel_acknowledgement": cancel_result,
            "order": authoritative,
        }


    async def place_trailing_stop(
        self, *, symbol: str, side: str, position_side: str, quantity: float,
        callback_rate: float, activation_price: float | None = None,
        client_order_id: str,
    ) -> dict:
        """Place a native Binance Algo trailing-stop for an existing one-way position."""
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        pos_side = str(position_side or "").strip().upper()
        if direction not in {"BUY", "SELL"} or pos_side not in {"LONG", "SHORT"}:
            raise BinanceDemoError("Trailing-stop direction or position side is invalid.")
        if direction != ("SELL" if pos_side == "LONG" else "BUY"):
            raise BinanceDemoError("Trailing stop must reduce the existing position.")
        try:
            qty = float(quantity)
            callback = float(callback_rate)
            activation = None if activation_price is None else float(activation_price)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Trailing-stop quantity, callback and activation price must be numeric.") from exc
        if isinstance(quantity, bool) or isinstance(callback_rate, bool) or not math.isfinite(qty) or qty <= 0:
            raise BinanceDemoError("Trailing-stop quantity must be positive and finite.")
        # Binance Futures callbackRate is expressed in percentage points, in [0.1, 5].
        if not math.isfinite(callback) or callback < 0.1 or callback > 5:
            raise BinanceDemoError("Binance trailing-stop callback rate must be between 0.1% and 5%.")
        if activation is not None and (isinstance(activation_price, bool) or not math.isfinite(activation) or activation <= 0):
            raise BinanceDemoError("Trailing-stop activation price must be positive and finite.")
        mode = await self.get_position_mode()
        if bool(mode["dualSidePosition"]):
            raise BinanceDemoError("Hedge mode is unsupported for this reduce-only trailing stop.")
        params = {
            "algoType": "CONDITIONAL", "symbol": sym, "side": direction,
            "type": "TRAILING_STOP_MARKET", "quantity": qty,
            "reduceOnly": "true", "callbackRate": callback,
            "workingType": "MARK_PRICE",
            "clientAlgoId": self._validate_client_order_id(client_order_id),
        }
        if activation is not None:
            params["activationPrice"] = activation
        result = await self._signed_request("POST", "/fapi/v1/algoOrder", params)
        if not isinstance(result, dict) or result.get("algoId") is None:
            raise BinanceDemoError("Binance Demo did not acknowledge the trailing-stop Algo order ID.")
        return self._normalize_algo_order(result)

    async def verify_trailing_stop_algo_order(
        self, *, symbol: str, algo_id: str | int | None = None,
        client_algo_id: str | None = None, expected_side: str,
        expected_quantity: float, expected_callback_rate: float,
        expected_activation_price: float | None = None,
    ) -> dict:
        """Verify a native trailing stop against Binance Algo Service state."""
        sym = self._validate_symbol(symbol)
        if (algo_id is None) == (client_algo_id is None):
            raise BinanceDemoError("Provide exactly one trailing-stop Algo identifier.")
        row = await self.get_algo_order(
            symbol=sym, **({"algo_id": algo_id} if algo_id is not None else {"client_algo_id": client_algo_id})
        )
        try:
            qty = float(row.get("quantity"))
            callback = float(row.get("callbackRate"))
            activation = row.get("activatePrice", row.get("activationPrice"))
            activation = None if activation in (None, "", "0", 0) else float(activation)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Binance trailing-stop response omitted verifiable quantity/callback fields.") from exc
        expected_qty = float(expected_quantity)
        expected_callback = float(expected_callback_rate)
        status = str(row.get("status", "")).upper()
        checks = {
            "symbol": str(row.get("symbol", "")).upper() == sym,
            "side": str(row.get("side", "")).upper() == str(expected_side).upper(),
            "type": str(row.get("type", "")).upper() == "TRAILING_STOP_MARKET",
            "quantity": math.isfinite(qty) and math.isclose(qty, expected_qty, rel_tol=1e-9, abs_tol=1e-10),
            "callback_rate": math.isfinite(callback) and math.isclose(callback, expected_callback, rel_tol=1e-9, abs_tol=1e-10),
            "status": status in {"NEW", "ACTIVE", "WORKING"},
        }
        if expected_activation_price is not None:
            checks["activation_price"] = activation is not None and math.isclose(
                activation, float(expected_activation_price), rel_tol=1e-9, abs_tol=1e-10
            )
        elif activation is not None:
            checks["activation_price_absent"] = False
        if not all(checks.values()):
            raise BinanceDemoError("Binance trailing-stop verification failed: " + ",".join(k for k, v in checks.items() if not v))
        return {**row, "verified": True, "verified_values": {
            "symbol": sym, "side": str(row.get("side", "")).upper(),
            "type": "TRAILING_STOP_MARKET", "quantity": qty,
            "callback_rate": callback, "activation_price": activation, "status": status,
        }}

    async def place_stop_loss(self, *, symbol: str, side: str, position_side: str, entry_price: float, stop_price: float, client_order_id: str) -> dict:
        return await self.place_protective_order(symbol=symbol, side=side, position_side=position_side, order_type="STOP_MARKET", entry_price=entry_price, stop_price=stop_price, client_order_id=client_order_id)

    async def place_take_profit(self, *, symbol: str, side: str, position_side: str, entry_price: float, stop_price: float, client_order_id: str) -> dict:
        return await self.place_protective_order(symbol=symbol, side=side, position_side=position_side, order_type="TAKE_PROFIT_MARKET", entry_price=entry_price, stop_price=stop_price, client_order_id=client_order_id)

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

    async def get_position_risk(self, *, symbol: str | None = None) -> list:
        params = {"symbol": self._validate_symbol(symbol)} if symbol else {}
        # V3 returns symbols with positions/open orders, enough for exposure reconciliation.
        result = await self._signed_request("GET", "/fapi/v3/positionRisk", params, request_timeout_seconds=1.5, retry_read_errors=False)
        if not isinstance(result, list) or any(not isinstance(row, dict) for row in result):
            raise BinanceDemoError("Unexpected Binance Demo V3 position-risk response shape.")
        return result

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

    async def place_limit_order(
        self, *, symbol: str, side: str, quantity: float, price: float,
        client_order_id: str, time_in_force: str = "GTC",
    ) -> dict:
        """Submit a real Binance Futures Demo LIMIT entry with an idempotent client ID."""
        sym = self._validate_symbol(symbol)
        direction = str(side or "").strip().upper()
        tif = str(time_in_force or "").strip().upper()
        if direction not in {"BUY", "SELL"}:
            raise BinanceDemoError("Limit order side must be BUY or SELL.")
        if tif not in {"GTC", "IOC", "FOK"}:
            raise BinanceDemoError("Limit order time-in-force must be GTC, IOC, or FOK.")
        try:
            qty, px = float(quantity), float(price)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError("Limit quantity and price must be numeric and finite.") from exc
        if isinstance(quantity, bool) or isinstance(price, bool) or not math.isfinite(qty) or not math.isfinite(px) or qty <= 0 or px <= 0:
            raise BinanceDemoError("Limit quantity and price must be positive and finite.")
        params = {
            "symbol": sym, "side": direction, "type": "LIMIT",
            "timeInForce": tif, "quantity": qty, "price": px,
            "newClientOrderId": self._validate_client_order_id(client_order_id),
            "newOrderRespType": "RESULT",
        }
        return await self._signed_request("POST", "/fapi/v1/order", params)
