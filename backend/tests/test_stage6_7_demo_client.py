import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_demo_book_ticker_validates_bid_ask_and_uses_demo_host(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def public_get(path, params=None, **kwargs):
        calls.append((path, params))
        return {"symbol":"BTCUSDT","bidPrice":"99999.9","askPrice":"100000.1"}

    monkeypatch.setattr(client,"_public_get",public_get)
    result = await client.get_book_ticker("BTCUSDT")
    assert result["bidPrice"] == "99999.9"
    assert calls[0][0] == "/fapi/v1/ticker/bookTicker"
    assert client.base_url == "https://demo-fapi.binance.com"


@pytest.mark.asyncio
async def test_demo_book_ticker_accepts_bounded_manual_preview_timeout(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def public_get(path, params=None, **kwargs):
        calls.append((path, params, kwargs))
        return {"symbol": "BTCUSDT", "bidPrice": "99999.9", "askPrice": "100000.1"}

    monkeypatch.setattr(client, "_public_get", public_get)
    await client.get_book_ticker("BTCUSDT", timeout_seconds=5.0)
    assert calls == [(
        "/fapi/v1/ticker/bookTicker",
        {"symbol": "BTCUSDT"},
        {"timeout_seconds": 5.0},
    )]


@pytest.mark.asyncio
async def test_demo_market_order_requests_result_response(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return {"orderId": 77, "status": "FILLED", "executedQty": "1", "cumQuote": "100"}

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.place_market_order(
        symbol="BTCUSDT", side="SELL", quantity=1, client_order_id="market_result_test"
    )
    assert result["status"] == "FILLED"
    assert calls == [("POST", "/fapi/v1/order", {
        "symbol": "BTCUSDT", "side": "SELL", "type": "MARKET",
        "quantity": 1.0, "newOrderRespType": "RESULT",
        "newClientOrderId": "market_result_test",
    })]


@pytest.mark.asyncio
async def test_demo_book_ticker_rejects_crossed_or_invalid_market(monkeypatch):
    client = BinanceDemoClient()

    async def crossed(*args,**kwargs):
        return {"bidPrice":"101","askPrice":"100"}

    monkeypatch.setattr(client,"_public_get",crossed)
    with pytest.raises(BinanceDemoError,match="bid/ask"):
        await client.get_book_ticker("BTCUSDT")


@pytest.mark.asyncio
async def test_demo_set_leverage_uses_signed_demo_endpoint_and_checks_ack(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method,path,params,**kwargs):
        calls.append((method,path,params))
        return {"symbol":"BTCUSDT","leverage":3,"maxNotionalValue":"100000"}

    monkeypatch.setattr(client,"_signed_request",signed)
    result = await client.set_leverage(symbol="BTCUSDT",leverage=3)
    assert result["leverage"] == 3
    assert calls == [("POST","/fapi/v1/leverage",{"symbol":"BTCUSDT","leverage":3})]


@pytest.mark.parametrize("leverage",[0,1.5,126,True])
@pytest.mark.asyncio
async def test_demo_set_leverage_rejects_invalid_leverage(leverage):
    client = BinanceDemoClient()
    with pytest.raises(BinanceDemoError,match="integer between"):
        await client.set_leverage(symbol="BTCUSDT",leverage=leverage)


@pytest.mark.asyncio
async def test_demo_set_leverage_rejects_unconfirmed_ack(monkeypatch):
    client = BinanceDemoClient()

    async def signed(*args,**kwargs):
        return {"symbol":"BTCUSDT","leverage":2}

    monkeypatch.setattr(client,"_signed_request",signed)
    with pytest.raises(BinanceDemoError,match="did not confirm"):
        await client.set_leverage(symbol="BTCUSDT",leverage=3)


@pytest.mark.asyncio
async def test_demo_leverage_bracket_uses_notional_specific_tier(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return [{
            "symbol": "ALTUSDT",
            "brackets": [
                {"bracket": 1, "initialLeverage": 75, "notionalFloor": 0, "notionalCap": 10000},
                {"bracket": 2, "initialLeverage": 25, "notionalFloor": 10000, "notionalCap": 50000},
            ],
        }]

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.get_leverage_bracket_for_notional(symbol="ALTUSDT", notional=25000)
    assert result["symbol"] == "ALTUSDT"
    assert result["max_leverage"] == 25
    assert result["bracket"]["bracket"] == 2
    assert calls == [("GET", "/fapi/v1/leverageBracket", {"symbol": "ALTUSDT"})]


@pytest.mark.asyncio
async def test_demo_leverage_bracket_rejects_notional_outside_all_tiers(monkeypatch):
    client = BinanceDemoClient()

    async def signed(*args, **kwargs):
        return [{"symbol": "ALTUSDT", "brackets": [
            {"bracket": 1, "initialLeverage": 50, "notionalFloor": 0, "notionalCap": 10000}
        ]}]

    monkeypatch.setattr(client, "_signed_request", signed)
    with pytest.raises(BinanceDemoError, match="does not fit"):
        await client.get_leverage_bracket_for_notional(symbol="ALTUSDT", notional=20000)


@pytest.mark.asyncio
async def test_demo_set_leverage_accepts_125_when_exchange_confirms(monkeypatch):
    client = BinanceDemoClient()

    async def signed(method, path, params, **kwargs):
        assert params["leverage"] == 125
        return {"symbol": "BTCUSDT", "leverage": 125, "maxNotionalValue": "10000"}

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.set_leverage(symbol="BTCUSDT", leverage=125)
    assert result["leverage"] == 125


@pytest.mark.asyncio
async def test_demo_account_snapshot_uses_v3_and_validates_equity_fields(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return {"totalWalletBalance": "100.0", "totalMarginBalance": "102.5", "assets": []}

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.get_account()
    assert result["totalWalletBalance"] == "100.0"
    assert calls == [("GET", "/fapi/v3/account", {})]


@pytest.mark.asyncio
async def test_demo_account_snapshot_rejects_invalid_equity(monkeypatch):
    client = BinanceDemoClient()

    async def signed(*args, **kwargs):
        return {"totalWalletBalance": "NaN", "totalMarginBalance": "100"}

    monkeypatch.setattr(client, "_signed_request", signed)
    with pytest.raises(BinanceDemoError, match="invalid totalWalletBalance"):
        await client.get_account()


@pytest.mark.asyncio
async def test_demo_position_risk_uses_v3_and_requires_list(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return [{"symbol": "BTCUSDT", "positionAmt": "0", "entryPrice": "0"}]

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.get_position_risk()
    assert result[0]["symbol"] == "BTCUSDT"
    assert calls == [("GET", "/fapi/v3/positionRisk", {})]


@pytest.mark.asyncio
async def test_demo_position_risk_rejects_malformed_response(monkeypatch):
    client = BinanceDemoClient()

    async def signed(*args, **kwargs):
        return {"symbol": "BTCUSDT"}

    monkeypatch.setattr(client, "_signed_request", signed)
    with pytest.raises(BinanceDemoError, match="V3 position-risk"):
        await client.get_position_risk()


@pytest.mark.asyncio
async def test_demo_limit_order_uses_real_futures_limit_endpoint_and_client_id(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return {"orderId": 88, "status": "NEW", "type": "LIMIT"}

    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.place_limit_order(
        symbol="BTCUSDT", side="BUY", quantity=0.01, price=90000,
        client_order_id="manual_limit_001",
    )
    assert result["status"] == "NEW"
    assert calls == [("POST", "/fapi/v1/order", {
        "symbol": "BTCUSDT", "side": "BUY", "type": "LIMIT",
        "timeInForce": "GTC", "quantity": 0.01, "price": 90000.0,
        "newClientOrderId": "manual_limit_001", "newOrderRespType": "RESULT",
    })]


@pytest.mark.asyncio
async def test_demo_limit_order_rejects_invalid_price_and_time_in_force():
    client = BinanceDemoClient()
    with pytest.raises(BinanceDemoError, match="positive and finite"):
        await client.place_limit_order(
            symbol="BTCUSDT", side="BUY", quantity=0.01, price=0,
            client_order_id="manual_limit_002",
        )
    with pytest.raises(BinanceDemoError, match="time-in-force"):
        await client.place_limit_order(
            symbol="BTCUSDT", side="BUY", quantity=0.01, price=90000,
            client_order_id="manual_limit_003", time_in_force="DAY",
        )


@pytest.mark.asyncio
async def test_demo_trailing_stop_uses_algo_service_and_reduce_only(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def position_mode():
        return {"dualSidePosition": False}

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        return {"algoId": 99, "algoStatus": "NEW", "orderType": "TRAILING_STOP_MARKET"}

    monkeypatch.setattr(client, "get_position_mode", position_mode)
    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.place_trailing_stop(
        symbol="BTCUSDT", side="SELL", position_side="LONG", quantity=0.01,
        callback_rate=0.5, activation_price=91000,
        client_order_id="manual_trail_001",
    )
    assert result["orderId"] == 99
    assert calls == [("POST", "/fapi/v1/algoOrder", {
        "algoType": "CONDITIONAL", "symbol": "BTCUSDT", "side": "SELL",
        "type": "TRAILING_STOP_MARKET", "quantity": 0.01,
        "reduceOnly": "true", "callbackRate": 0.5, "workingType": "MARK_PRICE",
        "clientAlgoId": "manual_trail_001", "activationPrice": 91000.0,
    })]


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_rate", [0, 0.09, 5.1, float("nan")])
async def test_demo_trailing_stop_rejects_invalid_callback_rate(callback_rate):
    client = BinanceDemoClient()

    async def position_mode():
        return {"dualSidePosition": False}

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(client, "get_position_mode", position_mode)
    try:
        with pytest.raises(BinanceDemoError, match="callback rate"):
            await client.place_trailing_stop(
                symbol="BTCUSDT", side="SELL", position_side="LONG",
                quantity=0.01, callback_rate=callback_rate,
                client_order_id="manual_trail_002",
            )
    finally:
        monkeypatch.undo()


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange_status,expected", [
    ("CANCELED", "CANCELLED_CONFIRMED"),
    ("EXPIRED", "CANCELLED_CONFIRMED"),
    ("FILLED", "FILLED_DURING_CANCEL"),
])
async def test_demo_limit_cancel_requires_authoritative_terminal_state(monkeypatch, exchange_status, expected):
    client = BinanceDemoClient()
    calls = []

    async def cancel(**kwargs):
        calls.append(("cancel", kwargs))
        return {"status": "CANCELED"}

    async def get_order(**kwargs):
        calls.append(("get", kwargs))
        return {"status": exchange_status, "executedQty": "0.01" if exchange_status == "FILLED" else "0"}

    monkeypatch.setattr(client, "cancel_order", cancel)
    monkeypatch.setattr(client, "get_order", get_order)
    result = await client.cancel_limit_order_confirmed(symbol="BTCUSDT", order_id=123)
    assert result["status"] == expected
    assert result["exchange_status"] == exchange_status
    assert [item[0] for item in calls] == ["cancel", "get"]


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange_status", ["NEW", "PARTIALLY_FILLED", "PENDING_CANCEL", "UNKNOWN"])
async def test_demo_limit_cancel_rejects_nonterminal_or_ambiguous_state(monkeypatch, exchange_status):
    client = BinanceDemoClient()

    async def cancel(**kwargs):
        return {"status": "CANCELED"}

    async def get_order(**kwargs):
        return {"status": exchange_status}

    monkeypatch.setattr(client, "cancel_order", cancel)
    monkeypatch.setattr(client, "get_order", get_order)
    with pytest.raises(BinanceDemoError, match="cancellation|ambiguous"):
        await client.cancel_limit_order_confirmed(symbol="BTCUSDT", order_id=123)
