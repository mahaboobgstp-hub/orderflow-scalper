import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
from app.execution.momentum_exit import MomentumExitState


class NoProtectionIOClient:
    base_url = "https://demo-fapi.binance.com"

    def __init__(self):
        self.algo_reads = 0
        self.verification_calls = 0
        self.algo_mutations = 0
        self.position_reads = 0

    async def get_open_algo_orders(self, **kwargs):
        self.algo_reads += 1
        raise AssertionError("protection orders must not be re-read after initial verification")

    async def verify_protective_algo_order(self, **kwargs):
        self.verification_calls += 1
        raise AssertionError("protection verification must be one-time")

    async def cancel_algo_order(self, **kwargs):
        self.algo_mutations += 1
        raise AssertionError("Flow must never cancel verified or unverified protection here")

    async def place_stop_loss(self, **kwargs):
        self.algo_mutations += 1
        raise AssertionError("Flow must never retry a protection order")

    async def place_take_profit(self, **kwargs):
        self.algo_mutations += 1
        raise AssertionError("Flow must never retry a protection order")


class NoNetworkOrderService:
    pass


@pytest.mark.asyncio
async def test_verified_flow_pair_is_not_reverified_during_position_monitoring():
    client = NoProtectionIOClient()
    engine = IndependentFlowExecutionEngine(client, NoNetworkOrderService())
    engine.exit_states["HOMEUSDT"] = MomentumExitState(
        symbol="HOMEUSDT", side="BUY", entry_price=0.014,
        quantity=1000, peak_price=0.014, trough_price=0.014,
        protective_order_id="sl-1", protective_trigger=0.0138,
        take_profit_order_id="tp-1", take_profit_trigger=0.0142,
        protection_status="PROTECTED",
    )

    ui = {}
    await engine._manage_open_position(
        "HOMEUSDT",
        {"symbol": "HOMEUSDT", "positionAmt": "1000", "entryPrice": "0.014", "markPrice": "0.0141"},
        {"price": 0.0141, "captured_at_ms": 1234},
        ui,
    )

    assert ui["exit_status"] == "MONITORING_PAIRED_BRACKET"
    assert ui["protective_stop_verified"] is True
    assert ui["take_profit_verified"] is True
    assert client.algo_reads == client.verification_calls == client.algo_mutations == 0


@pytest.mark.asyncio
async def test_failed_initial_flow_pair_is_not_retried_or_modified_by_position_monitoring():
    client = NoProtectionIOClient()
    engine = IndependentFlowExecutionEngine(client, NoNetworkOrderService())
    engine.exit_states["HOMEUSDT"] = MomentumExitState(
        symbol="HOMEUSDT", side="BUY", entry_price=0.014,
        quantity=1000, peak_price=0.014, trough_price=0.014,
        protective_order_id="sl-1", protective_trigger=0.0138,
        take_profit_order_id=None, take_profit_trigger=0.0142,
        protection_status="FIRST_ATTEMPT_PROTECTION_FAILED",
        protection_error="TP initial verification failed",
    )

    ui = {}
    await engine._manage_open_position(
        "HOMEUSDT",
        {"symbol": "HOMEUSDT", "positionAmt": "1000", "entryPrice": "0.014", "markPrice": "0.0141"},
        {"price": 0.0141, "captured_at_ms": 1234},
        ui,
    )

    assert ui["exit_status"] == "PROTECTION_VERIFICATION_FAILED_NO_RETRY"
    assert ui["protection_status"] == "FIRST_ATTEMPT_PROTECTION_FAILED"
    assert client.algo_reads == client.verification_calls == client.algo_mutations == 0


@pytest.mark.asyncio
async def test_nonterminal_binance_algo_event_is_telemetry_only():
    client = NoProtectionIOClient()
    engine = IndependentFlowExecutionEngine(client, NoNetworkOrderService())
    engine.exit_states["HOMEUSDT"] = MomentumExitState(
        symbol="HOMEUSDT", side="BUY", entry_price=0.014,
        quantity=1000, peak_price=0.014, trough_price=0.014,
        protective_order_id="sl-1", protective_trigger=0.0138,
        take_profit_order_id="tp-1", take_profit_trigger=0.0142,
        protection_status="PROTECTED",
    )

    await engine._on_private_algo_event({
        "e": "ALGO_UPDATE",
        "o": {"s": "HOMEUSDT", "aid": "tp-1", "X": "NEW", "o": "TAKE_PROFIT_MARKET"},
    })

    assert client.algo_reads == client.verification_calls == client.algo_mutations == 0
    assert engine.exit_states["HOMEUSDT"].protection_status == "PROTECTED"


@pytest.mark.asyncio
async def test_triggering_algo_event_only_refreshes_position_not_protection_orders():
    class TriggerClient(NoProtectionIOClient):
        async def get_position_risk(self, **kwargs):
            self.position_reads += 1
            return [{"symbol": "HOMEUSDT", "positionAmt": "1000", "entryPrice": "0.014"}]

    client = TriggerClient()
    engine = IndependentFlowExecutionEngine(client, NoNetworkOrderService())
    engine.exit_states["HOMEUSDT"] = MomentumExitState(
        symbol="HOMEUSDT", side="BUY", entry_price=0.014,
        quantity=1000, peak_price=0.014, trough_price=0.014,
        protective_order_id="sl-1", protective_trigger=0.0138,
        take_profit_order_id="tp-1", take_profit_trigger=0.0142,
        protection_status="PROTECTED",
    )
    engine.open_positions["HOMEUSDT"] = {"symbol": "HOMEUSDT", "quantity": 1000}
    engine.owned_positions["HOMEUSDT"] = {
        "symbol": "HOMEUSDT", "order_id": "entry-1", "side": "BUY", "quantity": 1000
    }

    await engine._on_private_algo_event({
        "e": "ALGO_UPDATE",
        "o": {"s": "HOMEUSDT", "aid": "tp-1", "X": "TRIGGERING", "o": "TAKE_PROFIT_MARKET"},
    })

    assert client.position_reads == 1
    assert client.algo_reads == client.verification_calls == client.algo_mutations == 0
    assert "HOMEUSDT" in engine.open_positions
