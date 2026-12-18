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

    async def get_position_risk(self):
        return []


@pytest.mark.asyncio
async def test_report_discovers_symbols_outside_flow_watchlist():
    client = DemoHistoryClient()
    report = await collect_demo_report(client, ["BTCUSDT"], 1, 2)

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
