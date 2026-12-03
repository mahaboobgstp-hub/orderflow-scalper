import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_demo_book_ticker_validates_bid_ask_and_uses_demo_host(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def public_get(path, params=None):
        calls.append((path, params))
        return {"symbol":"BTCUSDT","bidPrice":"99999.9","askPrice":"100000.1"}

    monkeypatch.setattr(client,"_public_get",public_get)
    result = await client.get_book_ticker("BTCUSDT")
    assert result["bidPrice"] == "99999.9"
    assert calls[0][0] == "/fapi/v1/ticker/bookTicker"
    assert client.base_url == "https://demo-fapi.binance.com"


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

    async def signed(method,path,params):
        calls.append((method,path,params))
        return {"symbol":"BTCUSDT","leverage":3,"maxNotionalValue":"100000"}

    monkeypatch.setattr(client,"_signed_request",signed)
    result = await client.set_leverage(symbol="BTCUSDT",leverage=3)
    assert result["leverage"] == 3
    assert calls == [("POST","/fapi/v1/leverage",{"symbol":"BTCUSDT","leverage":3})]


@pytest.mark.parametrize("leverage",[0,1.5,21,True])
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
