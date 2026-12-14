import asyncio
import pytest
from types import SimpleNamespace
import app.main as main_module

from app.main import app, execute_autonomous_demo_candidate


class FakeDemoClient:
    def __init__(self):
        self.bracket_calls = []

    async def get_book_ticker(self, symbol):
        return {"symbol": symbol, "bidPrice": "99.9", "askPrice": "100.1"}

    async def get_account(self):
        return {"totalWalletBalance": "1000", "availableBalance": "800"}

    async def get_leverage_bracket_for_notional(self, *, symbol, notional):
        self.bracket_calls.append((symbol, notional))
        return {"symbol": symbol, "notional": notional, "max_leverage": 10}


class FakeUnifiedMarketData:
    def get_book(self, exchange, symbol):
        now = int(__import__("time").time() * 1000)
        return {
            "synchronized": True, "stale": False, "integrity_error": None,
            "received_timestamp_ms": now, "best_bid": 99.9, "best_ask": 100.1,
        }


class FakeRiskEngine:
    def __init__(self):
        self.limits = None
        self.leverage_inputs = []
        self.requested_quantities = []

    def calculate(self, candidate, *, account_equity, stop_loss_pct, leverage, requested_quantity, filters, now_ms, max_adverse_slippage_pct=0.25):
        self.leverage_inputs.append(leverage)
        self.requested_quantities.append(requested_quantity)
        quantity = 1.0 if leverage == 20 else 0.5
        return {
            "status": "SIZED",
            "sizing": {
                "quantity": quantity,
                "notional": quantity * float(candidate["reference_price"]),
                "fee_rate": 0.0004,
            },
        }

    def reserve(self, candidate, sizing, *, now_ms):
        raise AssertionError("Autonomous route must not create reservations; coordinator owns this lifecycle.")


class FakeDemoOrderService:
    def __init__(self, client):
        self.client = client
        self.execution_args = None

    async def get_symbol_filters(self, symbol):
        return {"max_quantity": 10, "price_tick": 0.1}

    async def execute_protected_demo_order(self, **kwargs):
        self.execution_args = kwargs
        return {"status": "PROTECTED", "mode": "BINANCE_FUTURES_DEMO_ONLY"}


class FakeLedger:
    def kill_switch_status(self):
        return {"active": False}


class FakeProtectiveExit:
    def plan(self, fill, *, stop_loss_pct, take_profit_pct, price_tick):
        return {
            "status": "PROTECTION_PLANNED",
            "plan": {"stop_loss_price": 99.0, "take_profit_price": 102.0},
        }


@pytest.mark.asyncio
async def test_control_requested_leverage_falls_back_to_symbol_notional_bracket(monkeypatch):
    client = FakeDemoClient()
    risk_engine = FakeRiskEngine()
    order_service = FakeDemoOrderService(client)
    monkeypatch.setattr(main_module, "settings", SimpleNamespace(execution_enabled=True, max_order_quantity=10.0))
    monkeypatch.setattr(app.state, "demo_risk_storage_ready", True, raising=False)
    monkeypatch.setattr(app.state, "demo_risk_storage_provider", "supabase_postgres", raising=False)
    monkeypatch.setattr(app.state, "demo_risk_ledger", FakeLedger(), raising=False)
    monkeypatch.setattr(app.state, "demo_order_service", order_service, raising=False)
    monkeypatch.setattr(app.state, "phase6_risk_engine", risk_engine, raising=False)
    monkeypatch.setattr(app.state, "protective_exit_engine", FakeProtectiveExit(), raising=False)
    monkeypatch.setattr(app.state, "unified_market_data", FakeUnifiedMarketData(), raising=False)

    result = await execute_autonomous_demo_candidate(
        {
            "status": "ELIGIBLE_DEMO_CANDIDATE",
            "candidate_id": "leverage-fallback-test",
            "symbol": "ALTUSDT",
            "side": "BUY",
            "exchange": "binance",
            "expires_at_ms": int(__import__("time").time() * 1000) + 5000,
        },
        {
            "demo_auto_execution_enabled": True,
            "entry_mode": "AUTONOMOUS_DEMO",
            "requested_leverage": 20,
            "initial_stop_loss_pct": 0.25,
            "take_profit_pct": 0.5,
            "margin_allocation_pct": 10.0,
            "min_risk_reward": 2.0,
            "risk_per_trade_pct": 0.5,
            "max_daily_loss_pct": 1.0,
            "max_open_positions": 1,
            "max_total_exposure_pct": 10.0,
            "max_position_notional_pct": 10.0,
            "max_total_open_risk_pct": 0.5,
            "max_trades_per_day": 3,
            "max_consecutive_losses": 2,
        },
    )

    assert result["status"] == "PROTECTED_DEMO_POSITION"
    assert result["requested_leverage"] == 20
    assert result["effective_leverage"] == 10
    assert result["binance_max_leverage_for_notional"] == 10
    assert result["leverage_fallback_applied"] is True
    assert risk_engine.leverage_inputs == [20, 10]
    assert risk_engine.requested_quantities[0] == pytest.approx(1600.0 / 100.1)
    assert risk_engine.requested_quantities[1] == pytest.approx(800.0 / 100.1)
    assert order_service.execution_args["leverage"] == 10
    assert risk_engine.limits.max_daily_loss_pct == 1.0
    assert risk_engine.limits.max_total_exposure_pct == 10.0
    assert risk_engine.limits.max_position_notional_pct == 10.0
    assert risk_engine.limits.max_total_open_risk_pct == 0.5
    assert risk_engine.limits.max_trades_per_day == 3
    assert risk_engine.limits.max_open_positions == 1
    assert risk_engine.limits.max_consecutive_losses == 2
    assert risk_engine.limits.max_risk_per_trade_pct == 0.5


@pytest.mark.asyncio
async def test_fresh_candidate_is_not_expired_by_slow_successful_preflight(monkeypatch):
    class SlowAccountClient(FakeDemoClient):
        async def get_account(self):
            await asyncio.sleep(1.2)
            return await super().get_account()

    client = SlowAccountClient()
    risk_engine = FakeRiskEngine()
    order_service = FakeDemoOrderService(client)
    monkeypatch.setattr(main_module, "settings", SimpleNamespace(execution_enabled=True, max_order_quantity=10.0))
    monkeypatch.setattr(app.state, "demo_risk_storage_ready", True, raising=False)
    monkeypatch.setattr(app.state, "demo_risk_storage_provider", "supabase_postgres", raising=False)
    monkeypatch.setattr(app.state, "demo_risk_ledger", FakeLedger(), raising=False)
    monkeypatch.setattr(app.state, "demo_order_service", order_service, raising=False)
    monkeypatch.setattr(app.state, "phase6_risk_engine", risk_engine, raising=False)
    monkeypatch.setattr(app.state, "protective_exit_engine", FakeProtectiveExit(), raising=False)
    monkeypatch.setattr(app.state, "unified_market_data", FakeUnifiedMarketData(), raising=False)

    result = await execute_autonomous_demo_candidate(
        {
            "status": "ELIGIBLE_DEMO_CANDIDATE", "candidate_id": "slow-preflight-fresh-signal",
            "symbol": "ALTUSDT", "side": "BUY", "exchange": "binance",
            "reference_price": 100.0, "expires_at_ms": int(__import__("time").time() * 1000) + 1000,
        },
        {
            "demo_auto_execution_enabled": True, "entry_mode": "AUTONOMOUS_DEMO",
            "requested_leverage": 20, "initial_stop_loss_pct": 0.25, "take_profit_pct": 0.5,
            "margin_allocation_pct": 10.0, "min_risk_reward": 2.0,
            "risk_per_trade_pct": 0.5, "max_daily_loss_pct": 1.0, "max_open_positions": 1,
            "max_total_exposure_pct": 10.0, "max_position_notional_pct": 10.0,
            "max_total_open_risk_pct": 0.5, "max_trades_per_day": 3,
            "max_consecutive_losses": 2, "demo_preflight_timeout_seconds": 4,
        },
    )
    assert result["status"] == "PROTECTED_DEMO_POSITION"
    assert order_service.execution_args is not None


@pytest.mark.asyncio
async def test_autonomous_final_quote_timeout_occurs_before_coordinator_reservation(monkeypatch):
    class SlowFinalQuoteClient(FakeDemoClient):
        def __init__(self):
            super().__init__()
            self.quote_calls = 0

        async def get_book_ticker(self, symbol):
            self.quote_calls += 1
            if self.quote_calls == 3:
                await asyncio.sleep(2)
            return await super().get_book_ticker(symbol)

    client = SlowFinalQuoteClient()
    risk_engine = FakeRiskEngine()
    order_service = FakeDemoOrderService(client)
    monkeypatch.setattr(main_module, "settings", SimpleNamespace(execution_enabled=True, max_order_quantity=10.0))
    monkeypatch.setattr(app.state, "demo_risk_storage_ready", True, raising=False)
    monkeypatch.setattr(app.state, "demo_risk_storage_provider", "supabase_postgres", raising=False)
    monkeypatch.setattr(app.state, "demo_risk_ledger", FakeLedger(), raising=False)
    monkeypatch.setattr(app.state, "demo_order_service", order_service, raising=False)
    monkeypatch.setattr(app.state, "phase6_risk_engine", risk_engine, raising=False)
    monkeypatch.setattr(app.state, "protective_exit_engine", FakeProtectiveExit(), raising=False)
    monkeypatch.setattr(app.state, "unified_market_data", FakeUnifiedMarketData(), raising=False)

    result = await execute_autonomous_demo_candidate(
        {
            "status": "ELIGIBLE_DEMO_CANDIDATE", "candidate_id": "final-quote-timeout",
            "symbol": "ALTUSDT", "side": "BUY", "exchange": "binance",
            "reference_price": 100.0, "expires_at_ms": int(__import__("time").time() * 1000) + 60000,
        },
        {
            "demo_auto_execution_enabled": True, "entry_mode": "AUTONOMOUS_DEMO",
            "requested_leverage": 20, "initial_stop_loss_pct": 0.25, "take_profit_pct": 0.5, "margin_allocation_pct": 10.0, "min_risk_reward": 2.0,
            "risk_per_trade_pct": 0.5, "max_daily_loss_pct": 1.0, "max_open_positions": 1,
            "max_total_exposure_pct": 10.0, "max_position_notional_pct": 10.0,
            "max_total_open_risk_pct": 0.5, "max_trades_per_day": 3,
            "max_consecutive_losses": 2, "demo_preflight_timeout_seconds": 1,
        },
    )
    assert result["status"] == "REJECTED"
    assert result["reason"] == "BINANCE_PREFLIGHT_TIMEOUT"
    assert order_service.execution_args is None
