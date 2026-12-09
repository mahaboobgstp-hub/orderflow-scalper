import asyncio
import time

import pytest

from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.binance_demo_client import BinanceDemoError
from app.execution.risk_ledger import ReservationRejected, SQLiteRiskLedger


class FakeDemoClient:
    def __init__(self, mode="FILLED"):
        self.mode = mode
        self.cancelled = False
        self.events = []
        self.dual_side = False
        self.position_amount = "0"
        self.last_entry_side = "BUY"
        self.open_orders = []

    async def get_position_mode(self):
        self.events.append("position_mode")
        return {"dualSidePosition": self.dual_side}

    async def get_position_risk(self, **kwargs):
        self.events.append("position_risk")
        if self.position_amount is None:
            return []
        return [{"symbol": kwargs.get("symbol", "BTCUSDT"), "positionAmt": self.position_amount}]

    async def get_open_orders(self, **kwargs):
        self.events.append("open_orders")
        return self.open_orders

    async def get_book_ticker(self, symbol):
        self.events.append("book_ticker")
        return {"symbol": symbol, "bidPrice": "100000", "askPrice": "100000"}

    async def set_leverage(self, **kwargs):
        self.events.append("set_leverage")
        return {"symbol": kwargs["symbol"], "leverage": kwargs["leverage"]}

    async def get_exchange_info(self):
        return {"symbols": [{
            "symbol": "BTCUSDT",
            "status": "TRADING",
            "orderTypes": ["MARKET"],
            "filters": [{
                "filterType": "MARKET_LOT_SIZE",
                "minQty": "0.001",
                "maxQty": "1000",
                "stepSize": "0.001",
            }, {
                "filterType": "PRICE_FILTER",
                "tickSize": "0.10",
            }],
        }]}

    async def place_market_order(self, **kwargs):
        self.events.append("place_market_order")
        self.last_entry_side = kwargs["side"]
        if self.mode == "TIMEOUT":
            raise TimeoutError("ambiguous submission")
        filled = "0.005" if self.mode == "PARTIAL" else "0.01"
        self.position_amount = filled if kwargs["side"] == "BUY" else "-" + filled
        if self.mode == "PARTIAL":
            return {"orderId": 101, "status": "PARTIALLY_FILLED", "executedQty": filled, "cumQuote": "500"}
        if self.mode == "CANCEL_RACE":
            return {"orderId": 101, "status": "NEW", "executedQty": "0", "cumQuote": "0"}
        return {"orderId": 101, "status": "FILLED", "executedQty": filled, "cumQuote": "1000"}

    async def cancel_order(self, **kwargs):
        self.cancelled = True
        if self.mode == "CANCEL_RACE":
            raise BinanceDemoError("Binance rejected cancellation because order is no longer open.")
        return {"status": "CANCELED"}

    async def get_order(self, **kwargs):
        self.events.append("get_order")
        if kwargs.get("client_order_id"):
            return {"orderId": 201, "status": "CANCELED"}
        if self.mode in {"FILLED", "CANCEL_RACE"}:
            return {
                "orderId": 101, "status": "FILLED",
                "executedQty": "0.01", "cumQuote": "1000",
                "avgPrice": "100000",
            }
        return {
            "orderId": 101, "status": "CANCELED",
            "executedQty": "0.005", "cumQuote": "500",
            "avgPrice": "100000",
        }

    async def place_stop_loss(self, **kwargs):
        self.events.append("place_stop_loss")
        return {"orderId": 201, "status": "NEW"}

    async def place_take_profit(self, **kwargs):
        self.events.append("place_take_profit")
        return {"orderId": 202, "status": "NEW"}

    async def verify_protective_algo_order(self, **kwargs):
        role_type = kwargs["expected_type"]
        return {
            "orderId": str(kwargs["algo_id"]), "status": "NEW", "verified": True,
            "verified_values": {
                "symbol": kwargs["symbol"], "side": kwargs["expected_side"],
                "type": role_type, "trigger_price": float(kwargs["expected_trigger"]),
                "status": "NEW", "algo_id": str(kwargs["algo_id"]),
                "close_position": True,
            },
        }

    async def close_position_market_order(self, **kwargs):
        self.events.append("close_position_market_order")
        qty = str(kwargs["quantity"])
        self.position_amount = "0"
        return {"orderId":303,"status":"FILLED","executedQty":qty,"avgPrice":"101"}

    async def get_user_trades(self, **kwargs):
        if str(kwargs.get("order_id")) == "101":
            qty = "0.005" if self.mode == "PARTIAL" else "0.01"
            quote = "500" if self.mode == "PARTIAL" else "1000"
            return [{"id": 9001, "orderId": 101, "qty": qty, "price": str(float(quote) / float(qty)), "quoteQty": quote, "realizedPnl":"0","commission":"0.04"}]
        if str(kwargs.get("order_id")) == "303":
            return [{"id": 9002, "orderId": 303, "qty":"0.01","price":"101","quoteQty":"1.01","realizedPnl":"1","commission":"0.04"}]
        return []



def _service(tmp_path, mode="FILLED"):
    ledger = SQLiteRiskLedger(str(tmp_path / "coordinator.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = FakeDemoClient(mode)
    return DemoOrderService(client=client, risk_ledger=ledger), ledger, client


@pytest.mark.asyncio
async def test_guarded_demo_coordinator_reserves_fills_and_confirms_both_protections(tmp_path):
    service, ledger, _ = _service(tmp_path)
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-success",
        client_order_id="entry_coordinator_success",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert result["status"] == "PROTECTED"
    assert result["protection"]["protected"] is True
    assert ledger.get_reservation("coordinator-success")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is False



@pytest.mark.asyncio
async def test_manual_same_direction_addon_verifies_aggregate_exchange_position(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-addon-aggregate.sqlite3"))
    ledger.set_kill_switch(True, "AUTONOMOUS_RECONCILIATION_INCOMPLETE")
    existing = ledger.reserve_entry(
        idempotency_key="manual-existing",
        client_order_id="manual_existing",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submitted("manual-existing", "500", now_ms=1001)
    ledger.record_fill(
        "manual-existing", fill_id="manual-existing-fill",
        quantity=0.01, notional=1000, order_id="500", now_ms=1002,
    )
    for role, trigger, client_id, algo_id, order_type in (
        ("STOP_LOSS", 95000, "manual_existing_stop", "algo-stop-500", "STOP_MARKET"),
        ("TAKE_PROFIT", 105000, "manual_existing_take", "algo-take-500", "TAKE_PROFIT_MARKET"),
    ):
        protection_id = f"manual-existing:{role}"
        ledger.register_protection(
            "manual-existing", role=role, side="SELL",
            trigger_price=trigger, client_order_id=client_id, now_ms=1003,
        )
        ledger.mark_protection_submitted(protection_id, algo_id, now_ms=1004)
        ledger.confirm_protection(
            protection_id,
            exchange_order_id=algo_id,
            exchange_status="NEW",
            verified_values={
                "symbol": "BTCUSDT", "side": "SELL", "type": order_type,
                "trigger_price": trigger, "status": "NEW",
            },
            position_quantity=0.01,
            now_ms=1005,
        )

    class AddOnClient(FakeDemoClient):
        def __init__(self):
            super().__init__()
            self.addon_number = 0
            self.current_order_id = None

        async def place_market_order(self, **kwargs):
            prior_amount = float(self.position_amount or 0)
            self.addon_number += 1
            self.current_order_id = str(600 + self.addon_number)
            result = await super().place_market_order(**kwargs)
            filled_amount = float(result.get("executedQty") or 0)
            net_amount = prior_amount + filled_amount if kwargs["side"] == "BUY" else prior_amount - filled_amount
            self.position_amount = str(net_amount)
            result["orderId"] = int(self.current_order_id)
            return result

        async def get_order(self, **kwargs):
            result = await super().get_order(**kwargs)
            if kwargs.get("order_id") is not None and self.current_order_id:
                result["orderId"] = int(self.current_order_id)
            return result

        async def get_user_trades(self, **kwargs):
            if str(kwargs.get("order_id")) == str(self.current_order_id):
                return [{
                    "id": 9100 + self.addon_number,
                    "orderId": int(self.current_order_id),
                    "qty": "0.01", "price": "100000", "quoteQty": "1000",
                    "realizedPnl": "0", "commission": "0.04",
                }]
            return await super().get_user_trades(**kwargs)

    client = AddOnClient()
    client.position_amount = "0.01"
    client.open_orders = [
        {"clientOrderId": "manual_existing_stop", "algoId": "algo-stop-500", "status": "NEW"},
        {"clientOrderId": "manual_existing_take", "algoId": "algo-take-500", "status": "NEW"},
    ]
    service = DemoOrderService(client=client, risk_ledger=ledger)
    await service._exchange_state_lock.acquire()
    try:
        result = await asyncio.wait_for(
            service.execute_protected_demo_order(
                idempotency_key="manual-addon",
                client_order_id="manual_addon",
                symbol="BTCUSDT", side="BUY", quantity=0.01,
                entry_price=100000, stop_loss_price=94500,
                take_profit_price=106000, leverage=1, equity=12000,
                execution_mode="MANUAL_DEMO",
            ),
            timeout=1,
        )
    finally:
        service._exchange_state_lock.release()
    assert result["status"] == "PROTECTED"
    assert result["protection"]["protected"] is True
    assert result["aggregate_protection_inherited"] is True
    assert result["aggregate_protection_owner_idempotency_key"] == "manual-existing"
    assert result["aggregate_position_quantity"] == 0.02
    inherited_triggers = {item["role"]: item["trigger_price"] for item in result["protection"]["orders"]}
    assert inherited_triggers == {"STOP_LOSS": 95000, "TAKE_PROFIT": 105000}
    assert ledger.get_reservation("manual-addon")["status"] == "OPEN"
    assert "place_stop_loss" not in client.events
    assert "place_take_profit" not in client.events
    exchange_verification = await service.verify_manual_aggregate_protection("manual-addon")
    assert exchange_verification["status"] == "EXCHANGE_VERIFIED"
    assert exchange_verification["aggregate_quantity"] == 0.02
    assert exchange_verification["protection_owner_idempotency_key"] == "manual-existing"
    assert all(exit_order["close_position"] for exit_order in exchange_verification["exits"])

    second_addon = await service.execute_protected_demo_order(
        idempotency_key="manual-addon-second",
        client_order_id="manual_addon_second",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
        execution_mode="MANUAL_DEMO",
    )
    assert second_addon["status"] == "PROTECTED"
    assert second_addon["aggregate_protection_owner_idempotency_key"] == "manual-existing"
    assert second_addon["aggregate_position_quantity"] == 0.03
    assert "place_stop_loss" not in client.events
    assert "place_take_profit" not in client.events
    second_verification = await service.verify_manual_aggregate_protection("manual-addon-second")
    assert second_verification["aggregate_quantity"] == 0.03
    # The unrelated autonomous persistent halt is not modified by manual flow.
    assert ledger.kill_switch_status()["active"] is True
    assert "set_kill_switch" not in client.events


@pytest.mark.asyncio
async def test_manual_multi_entry_close_flattens_net_and_closes_all_reservations(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-group-close.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    for key, order_id in (("manual-close-a", "500"), ("manual-close-b", "600")):
        ledger.reserve_entry(
            idempotency_key=key,
            client_order_id="client_" + key,
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
        )
        ledger.mark_submitted(key, order_id, now_ms=1001)
        ledger.record_fill(
            key, fill_id="fill_" + key, quantity=0.01,
            notional=1000, order_id=order_id, now_ms=1002,
        )
    for role, trigger, client_id, algo_id, order_type in (
        ("STOP_LOSS", 95000, "manual_close_stop", "algo-close-stop", "STOP_MARKET"),
        ("TAKE_PROFIT", 105000, "manual_close_take", "algo-close-take", "TAKE_PROFIT_MARKET"),
    ):
        protection_id = f"manual-close-a:{role}"
        ledger.register_protection(
            "manual-close-a", role=role, side="SELL",
            trigger_price=trigger, client_order_id=client_id, now_ms=1003,
        )
        ledger.mark_protection_submitted(protection_id, algo_id, now_ms=1004)
        ledger.confirm_protection(
            protection_id, exchange_order_id=algo_id, exchange_status="NEW",
            verified_values={
                "symbol":"BTCUSDT","side":"SELL","type":order_type,
                "trigger_price":trigger,"status":"NEW",
            },
            position_quantity=0.01, now_ms=1005,
        )

    class AggregateCloseClient(FakeDemoClient):
        def __init__(self):
            super().__init__()
            self.position_amount = "0.02"

        async def close_position_market_order(self, **kwargs):
            self.events.append("close_position_market_order")
            self.position_amount = "0"
            return {"orderId":303,"status":"FILLED","executedQty":str(kwargs["quantity"]),"avgPrice":"101"}

        async def get_user_trades(self, **kwargs):
            order_id = str(kwargs.get("order_id"))
            if order_id in {"500", "600"}:
                return [{
                    "id": 9100 if order_id == "500" else 9101,
                    "orderId": int(order_id), "qty":"0.01", "price":"100000",
                    "quoteQty":"1000", "realizedPnl":"0", "commission":"0.04",
                }]
            if order_id == "303":
                return [{
                    "id": 9102, "orderId":303, "qty":"0.02", "price":"101",
                    "quoteQty":"2.02", "realizedPnl":"2", "commission":"0.08",
                }]
            return []

    client = AggregateCloseClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)
    await service._exchange_state_lock.acquire()
    try:
        result = await asyncio.wait_for(
            service.close_protected_demo_position(
                "manual-close-b",
                close_client_order_id="manual_group_close",
                now_ms=1010,
            ),
            timeout=1,
        )
    finally:
        service._exchange_state_lock.release()
    assert result["status"] == "CLOSED"
    assert result["risk_ledger"]["status"] == "CLOSED"
    assert len(result["risk_ledger"]["closed_reservations"]) == 2
    assert ledger.get_reservation("manual-close-a")["status"] == "CLOSED"
    assert ledger.get_reservation("manual-close-b")["status"] == "CLOSED"
    assert client.position_amount == "0"
    assert client.events.count("close_position_market_order") == 1
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_manual_idempotency_key_cannot_resubmit_after_submission_boundary(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-idempotent-submit.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="manual-duplicate-submit",
        client_order_id="manual_duplicate_submit",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submission_started("manual-duplicate-submit", now_ms=1001)
    client = FakeDemoClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)
    with pytest.raises(OrderRejected, match="submission boundary was already crossed"):
        await service.execute_protected_demo_order(
            idempotency_key="manual-duplicate-submit",
            client_order_id="manual_duplicate_submit",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
            execution_mode="MANUAL_DEMO",
        )
    assert "place_market_order" not in client.events
    assert ledger.get_reservation("manual-duplicate-submit")["status"] == "UNKNOWN"
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_manual_addon_rejects_existing_unprotected_net_position_before_submission(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-addon-unprotected.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="manual-unprotected-existing",
        client_order_id="manual_unprotected_existing",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submitted("manual-unprotected-existing", "501", now_ms=1001)
    ledger.record_fill(
        "manual-unprotected-existing", fill_id="manual-unprotected-fill",
        quantity=0.01, notional=1000, order_id="501", now_ms=1002,
    )
    client = FakeDemoClient()
    client.position_amount = "0.01"
    service = DemoOrderService(client=client, risk_ledger=ledger)
    with pytest.raises(OrderRejected, match="exactly one confirmed aggregate"):
        await service.execute_protected_demo_order(
            idempotency_key="manual-addon-blocked",
            client_order_id="manual_addon_blocked",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
            execution_mode="MANUAL_DEMO",
        )
    assert "place_market_order" not in client.events
    assert ledger.get_reservation("manual-addon-blocked") is None
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_pretrade_slippage_guard_rejects_adverse_quote_before_reservation_or_order(tmp_path):
    service, ledger, client = _service(tmp_path)
    async def adverse_quote(symbol):
        return {"symbol": symbol, "bidPrice": "100000", "askPrice": "100500"}
    client.get_book_ticker = adverse_quote
    with pytest.raises(OrderRejected, match="slippage guard"):
        await service.execute_protected_demo_order(
            idempotency_key="slippage-rejected",
            client_order_id="entry_slippage_rejected",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("slippage-rejected") is None
    assert "place_market_order" not in client.events

@pytest.mark.asyncio
async def test_guarded_demo_coordinator_keeps_unknown_submission_reserved_and_halted(tmp_path):
    service, ledger, _ = _service(tmp_path, "TIMEOUT")
    with pytest.raises(OrderRejected, match="outcome is unknown"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-timeout",
            client_order_id="entry_coordinator_timeout",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("coordinator-timeout")["status"] == "UNKNOWN"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_guarded_demo_coordinator_cancels_remainder_and_protects_partial_fill(tmp_path):
    service, ledger, client = _service(tmp_path, "PARTIAL")
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-partial",
        client_order_id="entry_coordinator_partial",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert client.cancelled is True
    assert result["status"] == "PROTECTED"
    reservation = ledger.get_reservation("coordinator-partial")
    assert reservation["status"] == "OPEN"
    assert reservation["filled_quantity"] == pytest.approx(0.005)
    assert result["protection"]["protected"] is True


@pytest.mark.asyncio
async def test_market_order_cancel_race_recovers_authoritative_filled_order(tmp_path):
    service, ledger, client = _service(tmp_path, "CANCEL_RACE")
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-cancel-race",
        client_order_id="entry_coordinator_cancel_race",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert client.cancelled is True
    assert result["status"] == "PROTECTED"
    assert ledger.get_reservation("coordinator-cancel-race")["status"] == "OPEN"
    assert ledger.get_reservation("coordinator-cancel-race")["filled_quantity"] == pytest.approx(0.01)
    assert ledger.kill_switch_status()["active"] is False




class FakeRecoveryClient:
    api_key = "demo-test-key"
    api_secret = "demo-test-secret"

    def __init__(self, positions=None, open_orders=None):
        self.positions = positions or []
        self.open_orders = open_orders or []

    async def get_order(self, **kwargs):
        return {"orderId": 301, "status": "CANCELED", "executedQty": "0", "cumQuote": "0"}

    async def get_position_risk(self, **kwargs):
        return self.positions

    async def get_all_open_orders(self):
        return self.open_orders

    async def get_open_orders(self, **kwargs):
        return self.open_orders

    async def get_all_orders(self, **kwargs):
        return []

    async def get_user_trades(self, **kwargs):
        return []


@pytest.mark.asyncio
async def test_startup_reconciliation_releases_only_exchange_confirmed_zero_fill_cancel(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "startup-reconcile.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-zero-fill",
        client_order_id="restart_zero_fill",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000,
    )
    service = DemoOrderService(client=FakeRecoveryClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is True
    assert ledger.get_reservation("restart-zero-fill")["status"] == "RELEASED"
    assert ledger.kill_switch_status()["active"] is True
    assert result["kill_switch_cleared"] is False



@pytest.mark.asyncio
async def test_restart_reconciles_manually_closed_demo_position_from_complete_trade_evidence(tmp_path):
    class ExternallyClosedClient(FakeRecoveryClient):
        api_key = "demo-test-key"
        api_secret = "demo-test-secret"

        async def get_position_risk(self, **kwargs):
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]

        async def get_open_orders(self, **kwargs):
            return []

        async def get_user_trades(self, **kwargs):
            return [
                {"orderId": 501, "buyer": True, "qty": "0.01", "realizedPnl": "0", "commission": "0.04"},
                {"orderId": 502, "buyer": False, "qty": "0.01", "realizedPnl": "1.5", "commission": "0.04"},
            ]

    ledger = SQLiteRiskLedger(str(tmp_path / "manual-close-reconcile.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    now_ms = int(time.time() * 1000)
    ledger.reserve_entry(
        idempotency_key="manual-close-reconcile",
        client_order_id="manual_close_entry",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, now_ms=now_ms,
    )
    ledger.mark_submitted("manual-close-reconcile", "501", now_ms=now_ms + 1)
    ledger.record_fill(
        "manual-close-reconcile", fill_id="entry-fill-501",
        quantity=0.01, notional=1000, order_id="501", now_ms=now_ms + 2,
    )
    service = DemoOrderService(client=ExternallyClosedClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is True, result
    assert ledger.get_reservation("manual-close-reconcile")["status"] == "CLOSED"
    assert ledger.kill_switch_status()["active"] is True
    assert result["kill_switch_cleared"] is False


@pytest.mark.asyncio
async def test_restart_does_not_close_external_position_without_exact_offsetting_trade_quantity(tmp_path):
    class IncompleteCloseClient(FakeRecoveryClient):
        api_key = "demo-test-key"
        api_secret = "demo-test-secret"

        async def get_position_risk(self, **kwargs):
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]

        async def get_open_orders(self, **kwargs):
            return []

        async def get_user_trades(self, **kwargs):
            return [
                {"orderId": 501, "buyer": True, "qty": "0.01", "realizedPnl": "0", "commission": "0.04"},
                {"orderId": 502, "buyer": False, "qty": "0.009", "realizedPnl": "1.5", "commission": "0.04"},
            ]

    ledger = SQLiteRiskLedger(str(tmp_path / "manual-close-incomplete.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    now_ms = int(time.time() * 1000)
    ledger.reserve_entry(
        idempotency_key="manual-close-incomplete",
        client_order_id="manual_close_incomplete",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, now_ms=now_ms,
    )
    ledger.mark_submitted("manual-close-incomplete", "501", now_ms=now_ms + 1)
    ledger.record_fill(
        "manual-close-incomplete", fill_id="entry-fill-501",
        quantity=0.01, notional=1000, order_id="501", now_ms=now_ms + 2,
    )
    service = DemoOrderService(client=IncompleteCloseClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert ledger.get_reservation("manual-close-incomplete")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is True

@pytest.mark.asyncio
async def test_startup_reconciliation_without_credentials_keeps_reservation_and_halt(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "startup-no-creds.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-no-creds",
        client_order_id="restart_no_creds",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000,
    )

    class NoCredentials:
        api_key = ""
        api_secret = ""

    service = DemoOrderService(client=NoCredentials(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert ledger.get_reservation("restart-no-creds")["status"] == "RESERVED"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_demo_execution_preflights_one_way_flat_state_and_confirms_leverage(tmp_path):
    service, ledger, client = _service(tmp_path)
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-preflight",
        client_order_id="entry_preflight",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=2, equity=12000,
    )
    assert result["status"] == "PROTECTED"
    assert client.events.index("position_mode") < client.events.index("position_risk")
    assert client.events.index("position_risk") < client.events.index("open_orders")
    assert client.events.index("open_orders") < client.events.index("set_leverage")
    assert client.events.index("set_leverage") < client.events.index("place_market_order")
    assert ledger.get_reservation("coordinator-preflight")["status"] == "OPEN"


@pytest.mark.asyncio
async def test_demo_execution_rejects_hedge_mode_before_reserving(tmp_path):
    service, ledger, client = _service(tmp_path)
    client.dual_side = True
    with pytest.raises(OrderRejected, match="Hedge mode"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-hedge",
            client_order_id="entry_hedge",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("coordinator-hedge") is None


@pytest.mark.asyncio
async def test_demo_execution_rejects_existing_position_and_open_orders(tmp_path):
    service, ledger, client = _service(tmp_path)
    client.position_amount = "0.01"
    with pytest.raises(OrderRejected, match="flat"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-existing-position",
            client_order_id="entry_existing",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("coordinator-existing-position") is None

    client.position_amount = "0"
    client.open_orders = [{"orderId": 777}]
    with pytest.raises(OrderRejected, match="open orders"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-existing-order",
            client_order_id="entry_existing_order",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("coordinator-existing-order") is None


@pytest.mark.asyncio
async def test_demo_execution_rejects_fractional_leverage(tmp_path):
    service, ledger, _ = _service(tmp_path)
    with pytest.raises(OrderRejected, match="integer"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-fractional-lev",
            client_order_id="entry_fractional_lev",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1.5, equity=12000,
        )
    assert ledger.get_reservation("coordinator-fractional-lev") is None


@pytest.mark.asyncio
async def test_demo_symbol_filter_reader_returns_market_precision(tmp_path):
    service, _, _ = _service(tmp_path)
    filters = await service.get_symbol_filters("BTCUSDT")
    assert filters["quantity_step"] == 0.001
    assert filters["min_quantity"] == 0.001
    assert filters["max_quantity"] == 1000
    assert filters["price_tick"] == 0.1


@pytest.mark.asyncio
async def test_protected_demo_position_close_cancels_protection_and_reconciles_net_pnl(tmp_path):
    service, ledger, client = _service(tmp_path)
    opened = await service.execute_protected_demo_order(
        idempotency_key="coordinator-close",
        client_order_id="entry_coordinator_close",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert opened["status"] == "PROTECTED"
    closed = await service.close_protected_demo_position(
        "coordinator-close", close_client_order_id="close_coordinator_1", now_ms=2000,
    )
    assert closed["status"] == "CLOSED"
    assert closed["protection_cancelled"] is True
    assert closed["exchange_position_flat"] is True
    assert closed["net_realized_pnl"] == pytest.approx(0.92)
    assert ledger.get_reservation("coordinator-close")["status"] == "CLOSED"
    assert client.position_amount == "0"


@pytest.mark.asyncio
async def test_close_demo_position_mismatch_keeps_reservation_and_activates_kill_switch(tmp_path):
    service, ledger, client = _service(tmp_path)
    await service.execute_protected_demo_order(
        idempotency_key="coordinator-close-mismatch",
        client_order_id="entry_close_mismatch",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    client.position_amount = "0.02"
    with pytest.raises(OrderRejected,match="does not match"):
        await service.close_protected_demo_position(
            "coordinator-close-mismatch",close_client_order_id="close_mismatch",now_ms=2000,
        )
    assert ledger.get_reservation("coordinator-close-mismatch")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_restart_reconciliation_detects_orphaned_position_without_ledger_reservation(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "orphan-position.sqlite3"))
    service = DemoOrderService(
        client=FakeRecoveryClient(positions=[{"symbol":"ETHUSDT","positionAmt":"0.2"}]),
        risk_ledger=ledger,
    )
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION" in str(result["failures"])
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_restart_reconciliation_detects_orphaned_open_order_without_ledger_reservation(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "orphan-order.sqlite3"))
    service = DemoOrderService(
        client=FakeRecoveryClient(open_orders=[{"symbol":"BTCUSDT","clientOrderId":"orphan-order"}]),
        risk_ledger=ledger,
    )
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION" in str(result["failures"])
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_restart_reconciliation_rejects_nonfinite_exchange_position_amount(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "invalid-position.sqlite3"))
    service = DemoOrderService(
        client=FakeRecoveryClient(positions=[{"symbol":"BTCUSDT","positionAmt":"NaN"}]),
        risk_ledger=ledger,
    )
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION" in str(result["failures"])
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_historical_breach_prevents_overall_complete_when_no_active_positions(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "historical-breach.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="historical-breach",
        client_order_id="historical_breach_order",
        symbol="ARIAUSDT", side="SELL", quantity=2426,
        entry_price=0.205, stop_loss_price=0.21,
        leverage=1, equity=12000,
    )
    with ledger._connection() as conn:
        conn.execute(
            "UPDATE risk_reservations SET status='CLOSED', filled_quantity=2426, "
            "filled_notional=498.39744, risk_breach_reason='TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL', "
            "exchange_order_id='391457058' WHERE idempotency_key='historical-breach'"
        )
        conn.commit()

    service = DemoOrderService(client=FakeRecoveryClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()

    assert result["active_state_complete"] is True
    assert result["active_positions_or_reservations"] == 0
    assert result["historical_breach_audit_complete"] is False
    assert result["historical_breach_count"] == 1
    assert result["historical_breaches"][0]["audit_status"] == "PENDING_AUTHORITATIVE_EXCHANGE_AND_PROTECTION_AUDIT"
    assert result["complete"] is False
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_unknown_reservation_releases_only_after_exchange_proves_order_absent(tmp_path):
    class MissingOrderClient(FakeRecoveryClient):
        def __init__(self):
            super().__init__(positions=[{"symbol":"ZECUSDT","positionAmt":"0"}])

        async def get_order(self, **kwargs):
            raise BinanceDemoError('Binance Demo API error (400): {"code":-2013,"msg":"Order does not exist."}')

    ledger = SQLiteRiskLedger(str(tmp_path / "unknown-absent.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="unknown-absent",
        client_order_id="unknown_absent",
        symbol="ZECUSDT", side="BUY", quantity=0.001,
        entry_price=823.86, stop_loss_price=815.62,
        leverage=1, equity=12000,
    )
    ledger.mark_unknown("unknown-absent")
    service = DemoOrderService(client=MissingOrderClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["failures"] == [], result["failures"]
    assert result["complete"] is True, result
    assert result["reconciled"] == 1
    assert ledger.get_reservation("unknown-absent")["status"] == "RELEASED"
    assert ledger.kill_switch_status()["active"] is True
    assert result["kill_switch_cleared"] is False


@pytest.mark.asyncio
async def test_unknown_reservation_stays_halted_when_trade_evidence_exists(tmp_path):
    class AmbiguousOrderClient(FakeRecoveryClient):
        def __init__(self):
            super().__init__(positions=[{"symbol":"ZECUSDT","positionAmt":"0"}])

        async def get_order(self, **kwargs):
            raise BinanceDemoError('Binance Demo API error (400): {"code":-2013,"msg":"Order does not exist."}')

        async def get_user_trades(self, **kwargs):
            return [{"id":1,"qty":"0.001","quoteQty":"0.82","time":12345}]

    ledger = SQLiteRiskLedger(str(tmp_path / "unknown-trade-evidence.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="unknown-trade-evidence",
        client_order_id="unknown_trade_evidence",
        symbol="ZECUSDT", side="BUY", quantity=0.001,
        entry_price=823.86, stop_loss_price=815.62,
        leverage=1, equity=12000,
    )
    ledger.mark_unknown("unknown-trade-evidence")
    service = DemoOrderService(client=AmbiguousOrderClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is False
    assert ledger.get_reservation("unknown-trade-evidence")["status"] == "UNKNOWN"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_startup_reconciliation_reads_postgres_recovery_reservations_key(tmp_path):
    class PostgresShapeLedger(SQLiteRiskLedger):
        def recover_after_restart(self, now_ms=None):
            snapshot = super().recover_after_restart(now_ms=now_ms)
            return {"reservations": snapshot.get("active_reservations", [])}

    class MissingOrderClient(FakeRecoveryClient):
        def __init__(self):
            super().__init__(positions=[{"symbol":"ZECUSDT","positionAmt":"0"}])

        async def get_order(self, **kwargs):
            raise BinanceDemoError('Binance Demo API error (400): {"code":-2013,"msg":"Order does not exist."}')

    ledger = PostgresShapeLedger(str(tmp_path / "postgres-recovery-shape.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="postgres-shape-unknown",
        client_order_id="postgres_shape_unknown",
        symbol="ZECUSDT", side="BUY", quantity=0.001,
        entry_price=823.86, stop_loss_price=815.62,
        leverage=1, equity=12000,
    )
    ledger.mark_unknown("postgres-shape-unknown")
    service = DemoOrderService(client=MissingOrderClient(), risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    assert result["complete"] is True, result
    assert result["reconciled"] == 1
    assert ledger.get_reservation("postgres-shape-unknown")["status"] == "RELEASED"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_historical_breach_resolution_requires_closed_flat_and_no_open_orders(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "historical-resolution.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="aria-historical-breach",
        client_order_id="aria_historical_breach",
        symbol="ARIAUSDT", side="SELL", quantity=2426,
        entry_price=0.20544, stop_loss_price=0.20707,
        leverage=5, equity=4975.24,
    )
    with ledger._connection() as conn:
        conn.execute(
            "UPDATE risk_reservations SET status='CLOSED', filled_quantity=2426, "
            "filled_notional=498.39744, risk_breach_reason='TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL', "
            "exchange_order_id='391457058' WHERE idempotency_key='aria-historical-breach'"
        )
        conn.commit()

    class ContainmentClient:
        api_key = "demo-key"
        api_secret = "demo-secret"

        def __init__(self, position="0", open_orders=None, algo_orders=None):
            self.position = position
            self.open_orders = open_orders or []
            self.algo_orders = algo_orders or []

        async def get_position_risk(self, *, symbol):
            return [{"symbol": symbol, "positionAmt": self.position,
                     "entryPrice": "0", "markPrice": "0", "unRealizedProfit": "0"}]

        async def get_open_orders(self, *, symbol):
            return self.open_orders

        async def get_all_algo_orders(self, **kwargs):
            return self.algo_orders

    service = DemoOrderService(client=ContainmentClient(position="0.01"), risk_ledger=ledger)
    with pytest.raises(OrderRejected, match="non-flat"):
        await service.resolve_historical_breach(
            idempotency_key="aria-historical-breach",
            resolution_notes="Operator confirms incident investigated and contained.",
        )

    service.client.position = "0"
    service.client.open_orders = [{"orderId": "still-open"}]
    with pytest.raises(OrderRejected, match="open orders remain"):
        await service.resolve_historical_breach(
            idempotency_key="aria-historical-breach",
            resolution_notes="Operator confirms incident investigated and contained.",
        )

    service.client.open_orders = []
    result = await service.resolve_historical_breach(
        idempotency_key="aria-historical-breach",
        resolution_notes="Missing stop-loss confirmed. Position is flat and all orders are reconciled.",
    )
    assert result["resolution_status"] == "RESOLVED"
    assert result["exchange_snapshot"]["exchange_position"]["positionAmt"] == "0"
    assert result["exchange_snapshot"]["original_stop_loss_breach_preserved"] is True
    assert ledger.get_reservation("aria-historical-breach")["risk_breach_reason"] == "TOTAL_EXPOSURE_LIMIT_BREACHED_AFTER_FILL"
    assert ledger.list_historical_breach_resolutions()[0]["resolution_status"] == "RESOLVED"



@pytest.mark.asyncio
async def test_restart_releases_reserved_entry_only_after_exchange_proves_absence():
    class AbsentReservedClient(FakeRecoveryClient):
        async def get_order(self, *, symbol, client_order_id=None, order_id=None):
            raise BinanceDemoError("Binance error -2013: Order does not exist.")
        async def get_all_orders(self, *, symbol, start_time_ms, end_time_ms, limit=1000):
            return []
        async def get_user_trades(self, *, symbol, order_id=None, start_time_ms=None, end_time_ms=None, limit=1000):
            return []
        async def get_position_risk(self, symbol=None):
            return [{"symbol": "ICNTUSDT", "positionAmt": "0"}]
        async def get_open_orders(self, symbol=None):
            return []

    ledger = SQLiteRiskLedger(":memory:")
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="reserved-never-submitted",
        client_order_id="client-never-submitted",
        symbol="ICNTUSDT", side="BUY", quantity=10,
        entry_price=0.2, stop_loss_price=0.19,
        leverage=2, equity=1000, now_ms=1796551730108,
    )
    client = AbsentReservedClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)
    result = await service.reconcile_persisted_state()
    row = ledger.get_reservation("reserved-never-submitted")
    assert row["status"] == "RELEASED"
    assert row["filled_quantity"] == 0
    assert result["complete"] is True



@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed_role,error",
    [
        ("STOP_MARKET", TimeoutError("protective order lookup timed out")),
        ("TAKE_PROFIT_MARKET", BinanceDemoError("protective order is CANCELLED")),
    ],
)
async def test_protective_order_timeout_or_cancellation_forces_verified_emergency_close(
    tmp_path, failed_role, error
):
    class InjectedProtectionFailureClient(FakeDemoClient):
        async def verify_protective_algo_order(self, **kwargs):
            if kwargs["expected_type"] == failed_role:
                raise error
            return await super().verify_protective_algo_order(**kwargs)

    ledger = SQLiteRiskLedger(str(tmp_path / f"protection-failure-{failed_role}.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = InjectedProtectionFailureClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    with pytest.raises(OrderRejected, match="emergency reduce-only close was confirmed"):
        await service.execute_protected_demo_order(
            idempotency_key=f"protection-failure-{failed_role}",
            client_order_id=("entry_prot_fail_sl" if failed_role == "STOP_MARKET" else "entry_prot_fail_tp"),
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )

    assert client.position_amount == "0"
    assert ledger.kill_switch_status()["active"] is True
    # A successful emergency close is not permission to clear the halt or
    # silently certify the original protective-order workflow.
    assert ledger.get_reservation(f"protection-failure-{failed_role}")["status"] == "OPEN"
    assert ledger.protection_status(f"protection-failure-{failed_role}")["protected"] is False


@pytest.mark.asyncio
async def test_protective_order_failure_with_unconfirmed_emergency_close_stays_halted(tmp_path):
    class UnconfirmedEmergencyCloseClient(FakeDemoClient):
        async def verify_protective_algo_order(self, **kwargs):
            raise TimeoutError("protective order lookup timed out")

        async def close_position_market_order(self, **kwargs):
            self.events.append("close_position_market_order")
            return {"orderId": 303, "status": "NEW", "executedQty": "0"}

    ledger = SQLiteRiskLedger(str(tmp_path / "unconfirmed-emergency.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = UnconfirmedEmergencyCloseClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    with pytest.raises(OrderRejected, match="emergency close is unconfirmed"):
        await service.execute_protected_demo_order(
            idempotency_key="unconfirmed-emergency",
            client_order_id="entry_unconfirmed_emergency",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )

    assert client.position_amount == "0.01"
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.get_reservation("unconfirmed-emergency")["status"] == "OPEN"


@pytest.mark.asyncio
async def test_restart_protection_timeout_is_not_accepted_as_verified(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "restart-protection-timeout.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-protection-timeout",
        client_order_id="restart_protection_entry",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000,
    )
    ledger.mark_submitted("restart-protection-timeout", "501")
    ledger.record_fill(
        "restart-protection-timeout", fill_id="restart-protection-fill",
        quantity=0.01, notional=1000, order_id="501",
    )
    for role, side, trigger, order_id, kind in (
        ("STOP_LOSS", "SELL", 95000, "601", "STOP_MARKET"),
        ("TAKE_PROFIT", "SELL", 105000, "602", "TAKE_PROFIT_MARKET"),
    ):
        protection_id = f"restart-protection-timeout:{role}"
        ledger.register_protection(
            "restart-protection-timeout", role=role, side=side,
            trigger_price=trigger, client_order_id=f"restart_{role.lower()}",
        )
        ledger.mark_protection_submitted(protection_id, order_id)
        ledger.confirm_protection(
            protection_id, exchange_order_id=order_id, exchange_status="NEW",
            verified_values={
                "symbol": "BTCUSDT", "side": side, "type": kind,
                "trigger_price": trigger, "status": "NEW", "algo_id": order_id,
            },
            position_quantity=0.01,
        )

    class RestartTimeoutClient(FakeRecoveryClient):
        api_key = "demo-test-key"
        api_secret = "demo-test-secret"

        async def get_position_risk(self, **kwargs):
            return [{"symbol": "BTCUSDT", "positionAmt": "0.01"}]

        async def get_all_open_orders(self):
            return []

        async def verify_protective_algo_order(self, **kwargs):
            raise TimeoutError("Binance Demo Algo order lookup timed out after restart")

    service = DemoOrderService(
        client=RestartTimeoutClient(positions=[{"symbol": "BTCUSDT", "positionAmt": "0.01"}]),
        risk_ledger=ledger,
    )
    result = await service.reconcile_persisted_state()

    assert result["complete"] is False
    assert result["failures"]
    assert ledger.kill_switch_status()["active"] is True
    # Previously stored verification evidence must not override a failed
    # fresh exchange read after restart.
    assert ledger.protection_status("restart-protection-timeout")["protected"] is True


@pytest.mark.asyncio
async def test_direct_protected_execution_preflight_timeout_creates_no_reservation():
    class TimeoutClient:
        async def get_exchange_info(self):
            await asyncio.sleep(0.05)
            raise asyncio.TimeoutError("preflight timed out")

    class CountingLedger:
        def __init__(self):
            self.reserve_calls = 0

        def reserve_entry(self, **kwargs):
            self.reserve_calls += 1
            return {"status": "RESERVED"}

    ledger = CountingLedger()
    service = DemoOrderService(client=TimeoutClient(), risk_ledger=ledger)
    with pytest.raises(asyncio.TimeoutError):
        await service.execute_protected_demo_order(
            idempotency_key="direct-preflight-timeout",
            client_order_id="direct_preflight_1",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.01,
            entry_price=100000,
            stop_loss_price=99000,
            take_profit_price=102000,
            leverage=1,
            equity=10000,
            preflight_timeout_seconds=1,
        )
    assert ledger.reserve_calls == 0


@pytest.mark.asyncio
async def test_demo_preflight_accepts_successful_empty_v3_flat_snapshot(tmp_path):
    service, ledger, client = _service(tmp_path)
    original = client.get_position_risk
    calls = {"count": 0}

    async def empty_flat_then_filled(**kwargs):
        calls["count"] += 1
        if calls["count"] == 1:
            return []
        return await original(**kwargs)

    client.get_position_risk = empty_flat_then_filled
@pytest.mark.asyncio
async def test_demo_entry_accepts_empty_v3_position_rows_as_verified_flat(tmp_path):
    service, ledger, client = _service(tmp_path)
    # Binance USD-M Futures V3 omits symbols that have no position and no
    # open orders. A successful empty response is a valid flat snapshot.
    client.position_amount = None
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-empty-v3-flat",
        client_order_id="entry_empty_v3_flat",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert result["status"] == "PROTECTED"
    assert ledger.get_reservation("coordinator-empty-v3-flat")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_percentage_protection_is_recalculated_from_authoritative_average_fill(tmp_path):
    class DifferentFillPriceClient(FakeDemoClient):
        def __init__(self):
            super().__init__()
            self.stop_args = None
            self.take_args = None

        async def place_market_order(self, **kwargs):
            self.events.append("place_market_order")
            self.last_entry_side = kwargs["side"]
            self.position_amount = "0.01"
            # Binance's immediate RESULT acknowledgement may omit both fill
            # notional fields even though the order is already FILLED.
            return {"orderId": 101, "status": "FILLED", "executedQty": "0.01"}

        async def get_order(self, **kwargs):
            self.events.append("get_order_authoritative")
            return {
                "orderId": 101, "status": "FILLED",
                "executedQty": "0.01", "cumQuote": "1010", "avgPrice": "101000",
            }

        async def get_user_trades(self, **kwargs):
            if str(kwargs.get("order_id")) == "101":
                return [{"id": 9001, "orderId": 101, "qty": "0.01", "price": "101000", "quoteQty": "1010", "realizedPnl": "0", "commission": "0.04"}]
            return []

        async def place_stop_loss(self, **kwargs):
            self.stop_args = kwargs
            return {"orderId": 201, "status": "NEW"}

        async def place_take_profit(self, **kwargs):
            self.take_args = kwargs
            return {"orderId": 202, "status": "NEW"}

    ledger = SQLiteRiskLedger(str(tmp_path / "fill-based-protection.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = DifferentFillPriceClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)
    result = await service.execute_protected_demo_order(
        idempotency_key="fill-based-percentage-protection",
        client_order_id="entry_fill_based_pct",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=99000,
        take_profit_price=102000, stop_loss_pct=1, take_profit_pct=2,
        leverage=1, equity=12000,
    )
    assert result["status"] == "PROTECTED"
    assert "get_order_authoritative" in client.events
    assert client.events.index("get_order_authoritative") > client.events.index("place_market_order")
    assert client.stop_args["stop_price"] == pytest.approx(99990)
    assert client.take_args["stop_price"] == pytest.approx(103020)
    assert result["reservation"]["entry_price"] == pytest.approx(101000)
    assert result["protection"]["protected"] is True



def test_post_fill_stop_rebase_rechecks_risk_and_halts_on_breach(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "stop-rebase-risk-breach.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="stop-rebase-risk-breach",
        client_order_id="stop_rebase_breach",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=99000,
        leverage=1, equity=12000,
    )
    ledger.mark_submission_started("stop-rebase-risk-breach")
    ledger.mark_submitted("stop-rebase-risk-breach", "101")
    ledger.record_fill(
        "stop-rebase-risk-breach", fill_id="BINANCE:101:9001",
        quantity=0.01, notional=1010, order_id="101",
    )

    with pytest.raises(ReservationRejected, match="POST_FILL_STOP_REBASE_RISK_BREACH"):
        ledger.rebase_filled_position_risk(
            "stop-rebase-risk-breach", entry_price=101000, stop_loss_price=90000,
        )

    reservation = ledger.get_reservation("stop-rebase-risk-breach")
    assert reservation["stop_loss_price"] == pytest.approx(90000)
    assert reservation["risk_cash"] > reservation["max_risk_per_trade_cash"]
    assert reservation["risk_breach_reason"]
    assert ledger.kill_switch_status()["active"] is True


def _seed_manual_owner_with_protection(ledger, key="manual-recovery-owner", order_id="500"):
    ledger.reserve_entry(
        idempotency_key=key,
        client_order_id="client_" + key,
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submitted(key, order_id, now_ms=1001)
    ledger.record_fill(
        key, fill_id="fill_" + key, quantity=0.01,
        notional=1000, order_id=order_id, now_ms=1002,
    )
    for role, trigger, client_id, algo_id, order_type in (
        ("STOP_LOSS", 95000, "recovery_owner_stop", "algo-recovery-stop", "STOP_MARKET"),
        ("TAKE_PROFIT", 105000, "recovery_owner_take", "algo-recovery-take", "TAKE_PROFIT_MARKET"),
    ):
        protection_id = f"{key}:{role}"
        ledger.register_protection(
            key, role=role, side="SELL", trigger_price=trigger,
            client_order_id=client_id, now_ms=1003,
        )
        ledger.mark_protection_submitted(protection_id, algo_id, now_ms=1004)
        ledger.confirm_protection(
            protection_id, exchange_order_id=algo_id, exchange_status="NEW",
            verified_values={
                "symbol":"BTCUSDT","side":"SELL","type":order_type,
                "trigger_price":trigger,"status":"NEW",
            },
            position_quantity=0.01, now_ms=1005,
        )


class ManualRecoveryClient(FakeDemoClient):
    def __init__(self, *, position_amount="0", history=None, trades=None):
        super().__init__()
        self.position_amount = str(position_amount)
        self.order_history = history or []
        self.recovery_trades = trades or []
        self.recovery_order_id = None

    async def get_all_orders(self, **kwargs):
        return self.order_history

    async def get_user_trades(self, **kwargs):
        if self.recovery_order_id is not None and str(kwargs.get("order_id")) == str(self.recovery_order_id):
            return self.recovery_trades
        return await super().get_user_trades(**kwargs)

    async def place_stop_loss(self, **kwargs):
        self.events.append("place_stop_loss")
        self.open_orders.append({
            "clientOrderId": kwargs["client_order_id"],
            "algoId": "recovered-stop-901",
            "status": "NEW",
        })
        return {"orderId":"recovered-stop-901","status":"NEW"}

    async def place_take_profit(self, **kwargs):
        self.events.append("place_take_profit")
        self.open_orders.append({
            "clientOrderId": kwargs["client_order_id"],
            "algoId": "recovered-take-902",
            "status": "NEW",
        })
        return {"orderId":"recovered-take-902","status":"NEW"}


@pytest.mark.asyncio
async def test_manual_unknown_order_absence_is_proven_without_global_halt(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-unknown-absent.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    _seed_manual_owner_with_protection(ledger)
    ledger.reserve_entry(
        idempotency_key="manual-unknown-absent",
        client_order_id="manual_unknown_absent",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submission_started("manual-unknown-absent", now_ms=1006)
    ledger.mark_unknown("manual-unknown-absent", now_ms=1007)
    client = ManualRecoveryClient(position_amount="0.01")
    client.open_orders = [
        {"clientOrderId":"recovery_owner_stop","algoId":"algo-recovery-stop","status":"NEW"},
        {"clientOrderId":"recovery_owner_take","algoId":"algo-recovery-take","status":"NEW"},
    ]
    service = DemoOrderService(client=client, risk_ledger=ledger)
    await service._exchange_state_lock.acquire()
    try:
        result = await asyncio.wait_for(
            service.reconcile_manual_demo_reservation("manual-unknown-absent"),
            timeout=1,
        )
    finally:
        service._exchange_state_lock.release()
    assert result["status"] == "RELEASED"
    assert result["exchange_order_found"] is False
    assert ledger.get_reservation("manual-unknown-absent")["status"] == "RELEASED"
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_manual_partial_addon_recovery_reuses_existing_aggregate_protection(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-partial-recovery.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    _seed_manual_owner_with_protection(ledger)
    ledger.reserve_entry(
        idempotency_key="manual-partial-addon",
        client_order_id="manual_partial_addon",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submission_started("manual-partial-addon", now_ms=1006)
    ledger.mark_unknown("manual-partial-addon", now_ms=1007)
    history = [{
        "clientOrderId":"manual_partial_addon","orderId":601,"status":"CANCELED",
        "executedQty":"0.005","cumQuote":"500","avgPrice":"100000",
    }]
    trades = [{
        "id":9601,"orderId":601,"qty":"0.005","quoteQty":"500",
        "price":"100000","realizedPnl":"0","commission":"0.02",
    }]
    client = ManualRecoveryClient(position_amount="0.015", history=history, trades=trades)
    client.recovery_order_id = 601
    client.open_orders = [
        {"clientOrderId":"recovery_owner_stop","algoId":"algo-recovery-stop","status":"NEW"},
        {"clientOrderId":"recovery_owner_take","algoId":"algo-recovery-take","status":"NEW"},
    ]
    service = DemoOrderService(client=client, risk_ledger=ledger)
    result = await service.reconcile_manual_demo_reservation("manual-partial-addon")
    assert result["status"] == "EXCHANGE_VERIFIED"
    assert result["aggregate_quantity"] == pytest.approx(0.015)
    assert result["protection_owner_idempotency_key"] == "manual-recovery-owner"
    assert ledger.get_reservation("manual-partial-addon")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_manual_first_entry_restart_recovery_restores_both_planned_exits(tmp_path):
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-first-entry-recovery.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="manual-first-entry-recovery",
        client_order_id="manual_first_recovery",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submission_started("manual-first-entry-recovery", now_ms=1001)
    ledger.mark_unknown("manual-first-entry-recovery", now_ms=1002)
    for role, trigger, client_id in (
        ("STOP_LOSS", 95000, "manual_first_recovery_stop"),
        ("TAKE_PROFIT", 105000, "manual_first_recovery_take"),
    ):
        ledger.register_protection(
            "manual-first-entry-recovery", role=role, side="SELL",
            trigger_price=trigger, client_order_id=client_id, now_ms=1003,
        )
    history = [{
        "clientOrderId":"manual_first_recovery","orderId":701,"status":"FILLED",
        "executedQty":"0.01","cumQuote":"1000","avgPrice":"100000",
    }]
    trades = [{
        "id":9701,"orderId":701,"qty":"0.01","quoteQty":"1000",
        "price":"100000","realizedPnl":"0","commission":"0.04",
    }]
    client = ManualRecoveryClient(position_amount="0.01", history=history, trades=trades)
    client.recovery_order_id = 701
    service = DemoOrderService(client=client, risk_ledger=ledger)
    result = await service.reconcile_manual_demo_reservation("manual-first-entry-recovery")
    assert result["status"] == "EXCHANGE_VERIFIED"
    assert result["aggregate_quantity"] == pytest.approx(0.01)
    assert {item["role"] for item in result["exits"]} == {"STOP_LOSS","TAKE_PROFIT"}
    assert all(item["close_position"] for item in result["exits"])
    assert "place_stop_loss" in client.events
    assert "place_take_profit" in client.events
    assert ledger.kill_switch_status()["active"] is False

@pytest.mark.parametrize("algo_status", ["NEW", "TRIGGERED", "CANCELED", "EXPIRED"])
@pytest.mark.asyncio
async def test_historical_algo_candidates_never_count_as_verified_protection(tmp_path, algo_status):
    ledger = SQLiteRiskLedger(str(tmp_path / f"historical-algo-{algo_status}.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    now_ms = int(time.time() * 1000)
    ledger.reserve_entry(
        idempotency_key="historical-algo-breach",
        client_order_id="historical_algo_entry",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, now_ms=now_ms,
    )
    with ledger._connection() as conn:
        conn.execute(
            "UPDATE risk_reservations SET status='CLOSED', filled_quantity=0.01, "
            "filled_notional=1000, risk_breach_reason='TEST_PROTECTIVE_GAP', "
            "exchange_order_id='7001' WHERE idempotency_key='historical-algo-breach'"
        )
        conn.commit()

    class HistoricalAlgoClient(FakeRecoveryClient):
        async def get_order(self, **kwargs):
            return {
                "orderId": 7001, "status": "FILLED",
                "executedQty": "0.01", "cumQuote": "1000",
            }

        async def get_user_trades(self, **kwargs):
            return [{
                "id": 7002, "orderId": 7001, "qty": "0.01",
                "price": "100000", "quoteQty": "1000",
            }]

        async def get_all_algo_orders(self, **kwargs):
            return [
                {
                    "algoId": 7101, "clientAlgoId": "historical_stop",
                    "symbol": "BTCUSDT", "side": "SELL",
                    "orderType": "STOP_MARKET", "triggerPrice": "95000",
                    "algoStatus": algo_status, "closePosition": True,
                },
                {
                    "algoId": 7102, "clientAlgoId": "historical_take",
                    "symbol": "BTCUSDT", "side": "SELL",
                    "orderType": "TAKE_PROFIT_MARKET", "triggerPrice": "105000",
                    "algoStatus": algo_status, "closePosition": True,
                },
            ]

    service = DemoOrderService(
        client=HistoricalAlgoClient(positions=[], open_orders=[]),
        risk_ledger=ledger,
    )
    result = await service.reconcile_persisted_state()
    breach = result["historical_breaches"][0]
    assert breach["protection_candidate_count"] == 2
    assert breach["protective_order_audit"] == "MISSING_OR_UNVERIFIED"
    assert "verified" not in breach
    assert result["historical_breach_audit_complete"] is False
    assert result["complete"] is False

@pytest.mark.parametrize("terminal_status", ["TRIGGERED", "CANCELED", "EXPIRED"])
@pytest.mark.asyncio
async def test_restart_recovery_rejects_terminal_algo_history_as_protection(tmp_path, terminal_status):
    db_path = str(tmp_path / f"restart-terminal-{terminal_status}.sqlite3")
    ledger = SQLiteRiskLedger(db_path)
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-terminal-protection",
        client_order_id="restart_terminal_entry",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        leverage=1, equity=12000, execution_mode="MANUAL_DEMO",
        now_ms=1000,
    )
    ledger.mark_submitted("restart-terminal-protection", "8001", now_ms=1001)
    ledger.record_fill(
        "restart-terminal-protection", fill_id="restart-terminal-fill",
        quantity=0.01, notional=1000, order_id="8001", now_ms=1002,
    )
    for role, trigger, client_id, algo_id in (
        ("STOP_LOSS", 95000, "restart_terminal_stop", "8101"),
        ("TAKE_PROFIT", 105000, "restart_terminal_take", "8102"),
    ):
        protection_id = f"restart-terminal-protection:{role}"
        ledger.register_protection(
            "restart-terminal-protection", role=role, side="SELL",
            trigger_price=trigger, client_order_id=client_id, now_ms=1003,
        )
        ledger.mark_protection_submitted(protection_id, algo_id, now_ms=1004)

    # Re-open the same durable ledger to simulate a backend process restart.
    restarted = SQLiteRiskLedger(db_path)

    class TerminalHistoryClient(FakeRecoveryClient):
        def __init__(self):
            super().__init__(positions=[{"symbol": "BTCUSDT", "positionAmt": "0.01"}], open_orders=[])
            self.placed = []

        async def get_all_algo_orders(self, **kwargs):
            return [
                {
                    "algoId": "8101", "clientAlgoId": "restart_terminal_stop",
                    "symbol": "BTCUSDT", "side": "SELL",
                    "orderType": "STOP_MARKET", "triggerPrice": "95000",
                    "algoStatus": terminal_status, "closePosition": True,
                },
                {
                    "algoId": "8102", "clientAlgoId": "restart_terminal_take",
                    "symbol": "BTCUSDT", "side": "SELL",
                    "orderType": "TAKE_PROFIT_MARKET", "triggerPrice": "105000",
                    "algoStatus": terminal_status, "closePosition": True,
                },
            ]

        async def place_stop_loss(self, **kwargs):
            self.placed.append("STOP_LOSS")
            return {"algoId": "9991", "status": "NEW"}

        async def place_take_profit(self, **kwargs):
            self.placed.append("TAKE_PROFIT")
            return {"algoId": "9992", "status": "NEW"}

    client = TerminalHistoryClient()
    service = DemoOrderService(client=client, risk_ledger=restarted)
    with pytest.raises(OrderRejected, match="could not confirm STOP_LOSS"):
        await service.reconcile_manual_demo_reservation("restart-terminal-protection")

    assert client.placed == []
    assert restarted.protection_status("restart-terminal-protection")["protected"] is False
    assert restarted.protection_status("restart-terminal-protection")["orders"][0]["status"] == "UNKNOWN"
