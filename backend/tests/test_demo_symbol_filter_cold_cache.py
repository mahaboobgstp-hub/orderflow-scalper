import pytest

from app.execution.binance_demo_client import BinanceDemoError
from app.execution.order_service import DemoOrderService


@pytest.mark.asyncio
async def test_symbol_filters_warm_cold_exchange_info_cache():
    class ColdCacheClient:
        def __init__(self):
            self.fetches = 0

        def get_cached_exchange_symbol_info(self, symbol):
            raise BinanceDemoError("Binance exchange rules are not loaded in memory.")

        async def get_exchange_symbol_info(self, symbol):
            self.fetches += 1
            assert symbol == "ETHUSDT"
            return {
                "symbol": "ETHUSDT",
                "status": "TRADING",
                "orderTypes": ["LIMIT", "MARKET"],
                "filters": [
                    {"filterType": "MARKET_LOT_SIZE", "stepSize": "0.01", "minQty": "0.01", "maxQty": "100000"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5", "applyToMarket": True},
                ],
            }

    client = ColdCacheClient()
    service = DemoOrderService(client=client, risk_ledger=object())

    filters = await service.get_symbol_filters("ethusdt")

    assert client.fetches == 1
    assert filters == {
        "quantity_step": 0.01,
        "min_quantity": 0.01,
        "max_quantity": 100000.0,
        "price_tick": 0.0001,
        "min_notional": 5.0,
        "max_notional": 0.0,
        "symbol_status": "TRADING",
    }
