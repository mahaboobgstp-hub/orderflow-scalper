import pytest

from app.services.flow_trade_reporting import collect_demo_report, build_trade_workbook


class DemoHistoryClient:
    def __init__(self):
        self.queried_symbols = []

    async def _signed_request(self, method, path, params):
        assert method == "GET"
        assert path == "/fapi/v1/income"
        return [
            {"symbol": "XRPUSDT", "incomeType": "COMMISSION", "income": "-0.02", "asset": "USDT", "time": 1700000000000, "tranId": 1},
            {"symbol": "ADAUSDT", "incomeType": "FUNDING_FEE", "income": "0.01", "asset": "USDT", "time": 1700000000000, "tranId": 2},
            {"symbol": "", "incomeType": "TRANSFER", "income": "10", "asset": "USDT", "time": 1700000000000, "tranId": 3},
        ]

    async def get_user_trades(self, *, symbol, **kwargs):
        self.queried_symbols.append(symbol)
        return [{
            "id": len(self.queried_symbols), "orderId": len(self.queried_symbols),
            "time": 1700000000000, "buyer": True, "price": "1",
            "qty": "2", "quoteQty": "2", "realizedPnl": "0",
            "commission": "0.001", "commissionAsset": "USDT", "maker": False,
        }]

    async def get_all_orders(self, *, symbol, **kwargs):
        return [{"orderId": len(self.queried_symbols), "clientOrderId": "manual-test", "symbol": symbol}]

    async def get_all_algo_orders(self, *, symbol, **kwargs):
        return []

    async def get_position_risk(self):
        return []


@pytest.mark.asyncio
async def test_report_discovers_symbols_outside_flow_watchlist():
    client = DemoHistoryClient()
    report = await collect_demo_report(client, ["BTCUSDT"], 1699999999999, 1700000000001)

    assert client.queried_symbols == ["ADAUSDT", "BTCUSDT", "XRPUSDT"]
    assert report["summary"]["symbols_queried"] == ["ADAUSDT", "BTCUSDT", "XRPUSDT"]
    assert len(report["trades"]) == 3
    assert report["summary"]["commissions_usdt"] == pytest.approx(0.02)
    assert report["summary"]["funding_net"] == pytest.approx(0.01)

    workbook = build_trade_workbook(report, "from", "to")
    assert workbook[:2] == b"PK"


class PaginatedIncomeClient(DemoHistoryClient):
    def __init__(self):
        super().__init__()
        self.income_starts = []

    async def _signed_request(self, method, path, params):
        self.income_starts.append(params["startTime"])
        if len(self.income_starts) == 1:
            return [
                {"symbol": "XRPUSDT", "incomeType": "COMMISSION", "income": "-0.01",
                 "asset": "USDT", "time": 100, "tranId": i}
                for i in range(1000)
            ]
        return [{"symbol": "ADAUSDT", "incomeType": "FUNDING_FEE", "income": "0.01",
                 "asset": "USDT", "time": 101, "tranId": 1001}]


@pytest.mark.asyncio
async def test_income_history_paginates_by_supported_time_window():
    client = PaginatedIncomeClient()
    report = await collect_demo_report(client, [], 1, 200)

    assert client.income_starts == [1, 101]
    assert report["summary"]["symbols_queried"] == ["ADAUSDT", "XRPUSDT"]


class PaginatedTradeClient(DemoHistoryClient):
    def __init__(self):
        super().__init__()
        self.trade_calls = []

    async def get_user_trades(self, *, symbol, **kwargs):
        self.trade_calls.append(dict(kwargs))
        if len(self.trade_calls) == 1:
            return [
                {"id": i + 1, "orderId": i + 1, "time": 100,
                 "buyer": True, "price": "1", "qty": "1", "quoteQty": "1",
                 "realizedPnl": "0", "commission": "0.001",
                 "commissionAsset": "USDT", "maker": False}
                for i in range(1000)
            ]
        return [{
            "id": 1001, "orderId": 1001, "time": 201,
            "buyer": True, "price": "1", "qty": "1", "quoteQty": "1",
            "realizedPnl": "0", "commission": "0.001",
            "commissionAsset": "USDT", "maker": False,
        }]


@pytest.mark.asyncio
async def test_trade_pagination_does_not_combine_from_id_with_time_filters():
    client = PaginatedTradeClient()
    await collect_demo_report(client, ["BTCUSDT"], 1, 200)

    assert client.trade_calls[0]["start_time_ms"] == 1
    assert client.trade_calls[0]["end_time_ms"] == 200
    assert "from_id" not in client.trade_calls[0]
    assert client.trade_calls[1]["from_id"] == 1001
    assert "start_time_ms" not in client.trade_calls[1]
    assert "end_time_ms" not in client.trade_calls[1]



class AlgoExitAttributionClient(DemoHistoryClient):
    async def _signed_request(self, method, path, params):
        assert path == "/fapi/v1/income"
        return [{"symbol": "ETHUSDT", "incomeType": "COMMISSION", "income": "-0.02",
                 "asset": "USDT", "time": 1700000000000, "tranId": 1}]

    async def get_user_trades(self, *, symbol, **kwargs):
        return [{
            "id": 9001, "orderId": 777, "time": 1700000000000,
            "buyer": False, "price": "2000", "qty": "0.1", "quoteQty": "200",
            "realizedPnl": "0.5", "commission": "0.01",
            "commissionAsset": "USDT", "maker": False,
        }]

    async def get_all_orders(self, *, symbol, **kwargs):
        # Binance standard allOrders does not contain the separate Algo ID.
        return []

    async def get_all_algo_orders(self, *, symbol, **kwargs):
        return [{
            "algoId": 12345, "clientAlgoId": "flowxtpETHUSDT123",
            "actualOrderId": "777", "symbol": symbol,
            "orderType": "TAKE_PROFIT_MARKET", "algoStatus": "TRIGGERED",
        }]


@pytest.mark.asyncio
async def test_flow_exit_fill_is_attributed_through_algo_actual_order_id():
    client = AlgoExitAttributionClient()
    report = await collect_demo_report(client, [], 1699999999999, 1700000000001)

    assert len(report["trades"]) == 1
    assert report["trades"][0]["Trade Source"] == "FLOW"
    assert report["trades"][0]["Realized P&L (USDT)"] == pytest.approx(0.5)
    assert any(order.get("isAlgoOrder") for order in report["orders"])



@pytest.mark.parametrize("client_algo_id", [
    "pxslETHUSDT123", "pxtpETHUSDT123", "flowxslETHUSDT123",
    "flowxtpETHUSDT123",
])
@pytest.mark.asyncio
async def test_current_flow_protective_algo_prefixes_are_attributed_to_flow(client_algo_id):
    class CurrentFlowAlgoClient(AlgoExitAttributionClient):
        async def get_all_algo_orders(self, *, symbol, **kwargs):
            return [{
                "algoId": 12345, "clientAlgoId": client_algo_id,
                "actualOrderId": "777", "symbol": symbol,
                "orderType": "STOP_MARKET", "algoStatus": "TRIGGERED",
            }]

    report = await collect_demo_report(
        CurrentFlowAlgoClient(), [], 1699999999999, 1700000000001
    )
    assert report["trades"][0]["Trade Source"] == "FLOW"



@pytest.mark.parametrize("client_order_id", [
    "tmr1234567890",
    "erv1234567890",
    "msvA1234567890",
    "emg1234567890",
    "pstfail_1234567890",
    "protfail_1234567890",
    "protection_fallback_1234567890",
])
@pytest.mark.asyncio
async def test_independent_flow_market_exit_fills_are_attributed_to_flow(client_order_id):
    class IndependentExitClient(AlgoExitAttributionClient):
        async def get_all_orders(self, *, symbol, **kwargs):
            return [{
                "orderId": 777,
                "clientOrderId": client_order_id,
                "symbol": symbol,
                "side": "SELL",
                "type": "MARKET",
                "status": "FILLED",
            }]

        async def get_all_algo_orders(self, *, symbol, **kwargs):
            return []

    report = await collect_demo_report(
        IndependentExitClient(), [], 1699999999999, 1700000000001
    )
    assert len(report["trades"]) == 1
    assert report["trades"][0]["Trade Source"] == "FLOW"
    assert report["trades"][0]["Realized P&L (USDT)"] == pytest.approx(0.5)
    assert report["trades"][0]["Commission (USDT)"] == pytest.approx(0.01)
