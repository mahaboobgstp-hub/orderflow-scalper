import asyncio

from scripts import binance_entry_protection_relationship_audit as audit
from scripts.binance_entry_protection_relationship_audit import _flow_identity


def test_flow_entry_and_protection_ids_share_attempt_suffix():
    # Flow client IDs intentionally use the first eight symbol characters.
    assert _flow_identity("flowv1MAGMAUSD123456789", "MAGMAUSDT") == ("ENTRY", "123456789")
    assert _flow_identity("flowxslMAGMAUSD123456789", "MAGMAUSDT") == ("SL", "123456789")
    assert _flow_identity("flowxtpMAGMAUSD123456789", "MAGMAUSDT") == ("TP", "123456789")


def test_unrelated_or_malformed_ids_are_not_linked():
    assert _flow_identity("manual-order-123", "MAGMAUSDT") is None
    assert _flow_identity("flowxslBTCUSDT123456789", "MAGMAUSDT") is None
    assert _flow_identity("flowv1MAGMAUSDnotdigits", "MAGMAUSDT") is None


def test_single_orphan_magma_protection_is_reported_without_mutation(monkeypatch):
    class FakeClient:
        closed = False

        async def get_position_risk(self, symbol=None):
            return []

        async def get_open_orders(self, symbol):
            return [{
                "symbol": "MAGMAUSDT", "clientOrderId": "flowxslMAGMAUSD123456789",
                "side": "SELL", "type": "STOP_MARKET", "status": "NEW",
                "algoId": 77, "isAlgoOrder": True,
            }]

        async def get_all_orders(self, **kwargs):
            return []

        async def get_all_algo_orders(self, **kwargs):
            return [{
                "symbol": "MAGMAUSDT", "clientOrderId": "flowxslMAGMAUSD123456789",
                "side": "SELL", "type": "STOP_MARKET", "status": "NEW", "algoId": 77,
            }]

        async def aclose(self):
            self.closed = True

    fake = FakeClient()
    monkeypatch.setattr(audit, "BinanceDemoClient", lambda: fake)
    result = asyncio.run(audit.run_relationship_audit(symbol_filter="MAGMAUSDT"))
    assert result["summary"]["failed"] == 1
    assert result["summary"]["orphan_protection_legs"] == 1
    assert result["symbols"][0]["orphan_open_flow_protections"][0]["algoId"] == 77
    assert result["market_entries_submitted"] == 0
    assert result["orders_cancelled"] == 0
    assert result["orders_modified"] == 0
    assert fake.closed
