from types import SimpleNamespace

import pytest

from app.api.trade_replay import replay_chart


class ReplayClient:
    def __init__(self, agg, mark, contract, algos=None):
        self.responses = {
            "/fapi/v1/aggTrades": agg,
            "/fapi/v1/markPriceKlines": mark,
            "/fapi/v1/klines": contract,
        }
        self.algos = algos or []
        self.calls = []

    def _validate_symbol(self, symbol):
        return symbol.upper()

    async def _public_get(self, path, params):
        self.calls.append(path)
        return self.responses[path]

    async def get_all_algo_orders(self, **kwargs):
        return self.algos


def _candle(ts=1000):
    return [ts, "10", "12", "9", "11", "1", ts + 59999]


def _request(client):
    return SimpleNamespace(app=SimpleNamespace(
        state=SimpleNamespace(demo_order_service=SimpleNamespace(client=client))
    ))


@pytest.mark.asyncio
async def test_replay_chart_exposes_contract_candles_when_aggregate_trades_empty(monkeypatch):
    monkeypatch.setenv("ORDERFLOW_RESEARCH_TOKEN", "test-research-secret")
    client = ReplayClient([], [_candle()], [_candle()])
    result = await replay_chart(
        _request(client), None, "test-research-secret",
        "MAGMAUSDT", 120000, 11.0, "LONG", 1000, 10.0, "entry-1",
    )
    assert result["sample_count"] == 0
    assert result["replay_diagnostics"]["aggregate_trade_status"] == "NO_AGGREGATE_TRADES_IN_WINDOW"
    assert result["contract_price_source"] == "BINANCE_CONTRACT_KLINES_1M_OHLC"
    assert result["contract_price_candles"][0]["high"] == 12.0
    assert result["replay_diagnostics"]["protection_status"] == "NO_MATCHING_ENTRY_PROTECTION"


@pytest.mark.asyncio
async def test_replay_chart_marks_missing_entry_id_without_claiming_protection_lookup(monkeypatch):
    monkeypatch.setenv("ORDERFLOW_RESEARCH_TOKEN", "test-research-secret")
    client = ReplayClient([], [], [_candle()])
    result = await replay_chart(
        _request(client), None, "test-research-secret",
        "MAGMAUSDT", 120000, 11.0, "LONG", 1000, 10.0, None,
    )
    assert result["protection_scope"] == "UNAVAILABLE_ENTRY_ID"
    assert result["replay_diagnostics"]["protection_status"] == "ENTRY_ID_MISSING"
    assert client.calls == ["/fapi/v1/aggTrades", "/fapi/v1/markPriceKlines", "/fapi/v1/klines"]


@pytest.mark.asyncio
async def test_replay_chart_preserves_aggregate_trade_samples(monkeypatch):
    monkeypatch.setenv("ORDERFLOW_RESEARCH_TOKEN", "test-research-secret")
    client = ReplayClient([{"T": 1100, "p": "10.5", "q": "2"}], [], [_candle()])
    result = await replay_chart(
        _request(client), None, "test-research-secret",
        "MAGMAUSDT", 120000, 11.0, "LONG", 1000, 10.0, "entry-1",
    )
    assert result["sample_count"] == 1
    assert result["sample_source"] == "BINANCE_AGG_TRADES_POST_ENTRY"
    assert result["points"][0]["price"] == 10.5
