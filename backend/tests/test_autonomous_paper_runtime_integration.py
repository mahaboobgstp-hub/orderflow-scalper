import asyncio
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
from app.services.controlled_paper_session import ControlledPaperSession
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine
from app.services.paper_trading import PaperTradingEngine
from app.services.risk_management import RiskManagementEngine

class MarketData:
    def get_book(self, exchange, symbol):
        return {"synchronized":True,"stale":False,"integrity_error":False,"bids":[[99,10]],"asks":[[101,10]]}
    def get_recent_trades(self, exchange, symbol, limit):
        return [{"price":100,"quantity":1,"side":"buy"} for _ in range(20)]

class Detector:
    def __init__(self, output): self.output=output
    def analyze(self,*args): return self.output

def build_runtime(session):
    flow={"metrics":{"delta_ratio":0.9,"price_move_pct":0.5,"momentum_activity":"ACCELERATING"},"trade_count":40}
    return AutonomousPaperRuntime(
        scanner=None,paper_engine=PaperTradingEngine(10000),
        config={"max_open_positions":3,"max_daily_loss_pct":2,"max_consecutive_losses":3,
                "risk_per_trade_pct":0.5,"max_total_exposure_pct":25,"max_leverage":3,
                "initial_stop_loss_pct":1,"trailing_stop_enabled":True,"trailing_stop_pct":1,
                "trailing_take_profit_enabled":True,"trailing_take_profit_activation_pct":1,
                "trailing_take_profit_pct":0.5},
        watchlist=["BTCUSDT"],market_data=MarketData(),
        imbalance=Detector({"metrics":{"weighted_imbalance":0.9},"quality":{"score":90}}),
        absorption=Detector({"metrics":{"buy_absorption_score":0,"sell_absorption_score":0.8},"quality":{"score":90}}),
        zones=Detector({"zones":[{"interaction_state":"BREAKOUT_UP","zone_price":100}]}),
        trade_flow=Detector(flow),risk_engine=RiskManagementEngine(),
        decision_engine=NineLayerDecisionEngine({"decision_score_threshold":55}),
        validation_session=session)

def market_fixture():
    return {"symbol":"BTCUSDT","last_price":100,"spread_pct":0.02,"quote_volume_24h":50_000_000,
            "range_24h_pct":3,"price_change_24h_pct":25,"suitability_score":90}

def test_disabled_controlled_session_does_not_block_demo_runtime_or_create_paper_orders():
    s=ControlledPaperSession({"enabled":False})
    runtime=build_runtime(s)
    result=runtime._evaluate_symbol(market_fixture(),{"score":40,"confidence":70,"reasons":["synthetic"]})
    assert result["decision"]=="BUY"
    assert "controlled_session_gate" not in result
    assert "paper_execution" not in result
    assert result["demo_execution"]["status"]=="NOT_ATTEMPTED"
    assert runtime.paper_engine.account()["open_position_count"]==0
    assert runtime.paper_engine.orders==[]


def test_autonomous_scan_risk_gate_fails_closed_without_authenticated_demo_account():
    runtime=build_runtime(None)
    book=runtime.market_data.get_book("binance","BTCUSDT")
    evidence={"book":book,"trades":runtime.market_data.get_recent_trades("binance","BTCUSDT",500),
        "provenance":{"scan_id":"scan-no-account","book_received_at_ms":int(__import__("time").time()*1000)}}
    result=runtime._evaluate_symbol(market_fixture(),{"score":40,"confidence":70},evidence_snapshot=evidence)
    risk_layer=result["layers"]["risk_execution"]
    assert result["decision"]=="REJECT"
    assert risk_layer["data"]["gate_status"]=="BLOCK"
    assert "BINANCE_DEMO_ACCOUNT_RISK_SNAPSHOT_UNAVAILABLE" in risk_layer["data"]["blockers"]


def test_autonomous_scan_risk_gate_uses_binance_demo_account_snapshot_not_simulator_equity():
    runtime=build_runtime(None)
    book=runtime.market_data.get_book("binance","BTCUSDT")
    evidence={"book":book,"trades":runtime.market_data.get_recent_trades("binance","BTCUSDT",500),
        "provenance":{"scan_id":"scan-demo-account","book_received_at_ms":int(__import__("time").time()*1000)}}
    demo_snapshot={"account_equity":5000,"risk_limit_basis_equity":4500,"positions":{},
        "closed_trades":[],"orders":[],"fee_rate":0.0004}
    result=runtime._evaluate_symbol(market_fixture(),{"score":40,"confidence":70},
        evidence_snapshot=evidence,demo_risk_snapshot=demo_snapshot)
    risk_layer=result["layers"]["risk_execution"]
    assert risk_layer["data"]["equity"]==5000
    assert risk_layer["data"]["risk_limit_basis_equity"]==4500
    assert risk_layer["data"]["mode"]=="BINANCE_FUTURES_DEMO_ONLY"

class TraceRepository:
    def __init__(self, fail_first_decision=False):
        self.decision_calls = 0
        self.signal_calls = 0
        self.fail_first_decision = fail_first_decision

    async def decision(self, symbol, decision, **kwargs):
        self.decision_calls += 1
        if self.fail_first_decision and self.decision_calls == 1:
            raise RuntimeError("temporary insert failure")
        return [{"id": f"decision-{self.decision_calls}"}]

    async def signal(self, symbol, side, signal_type, **kwargs):
        self.signal_calls += 1
        return [{"id": f"signal-{self.signal_calls}"}]


def trace_runtime(repository):
    return AutonomousPaperRuntime(scanner=None, paper_engine=PaperTradingEngine(10000),
        config={}, watchlist=[], repository=repository)


def trace_decision():
    return {"symbol":"BTCUSDT","decision":"BUY","side":"BUY","score":82,
        "consensus_ratio":0.9,"layers":{},"demo_execution":{"status":"PROTECTED_DEMO_POSITION"}}


def test_runtime_trace_exposes_persistence_record_ids_and_deduplicates():
    repository = TraceRepository()
    runtime = trace_runtime(repository)
    first = trace_decision()
    asyncio.run(runtime._persist_decision(first))
    assert first["decision_persistence"] == {"status":"PERSISTED","record_id":"decision-1"}
    assert first["signal_persistence"] == {"status":"PERSISTED","record_id":"signal-1"}

    second = trace_decision()
    asyncio.run(runtime._persist_decision(second))
    assert second["decision_persistence"] == {"status":"UNCHANGED","record_id":"decision-1"}
    assert second["signal_persistence"] == {"status":"UNCHANGED","record_id":"signal-1"}
    assert repository.decision_calls == 1
    assert repository.signal_calls == 1


def test_runtime_retries_failed_decision_persistence_without_falsely_caching():
    repository = TraceRepository(fail_first_decision=True)
    runtime = trace_runtime(repository)
    first = trace_decision()
    asyncio.run(runtime._persist_decision(first))
    assert first["decision_persistence"]["status"] == "ERROR"
    assert first["decision_persistence"]["record_id"] is None

    second = trace_decision()
    asyncio.run(runtime._persist_decision(second))
    assert second["decision_persistence"] == {"status":"PERSISTED","record_id":"decision-2"}
    assert repository.decision_calls == 2


def test_stage62_candidate_is_explicitly_binance_demo_and_not_authorized_until_execution():
    session = ControlledPaperSession({"enabled": True})
    runtime = build_runtime(session)
    result = runtime._evaluate_symbol(
        market_fixture(),
        {"score": 40, "confidence": 70, "reasons": ["synthetic"]},
    )

    qualification = result["signal_to_trade"]
    assert qualification["stage"] == "6.2"
    assert qualification["status"] == "ELIGIBLE"
    candidate = qualification["candidate"]
    assert candidate["symbol"] == "BTCUSDT"
    assert candidate["side"] == "BUY"
    assert candidate["mode"] == "BINANCE_FUTURES_DEMO_CANDIDATE"
    assert candidate["execution_authorized"] is False
    assert candidate["order_placement_attempted"] is False
    # Candidate qualification alone does not submit a Binance Demo order.
    assert runtime.paper_engine.account()["open_position_count"] == 0
    assert runtime.paper_engine.orders == []
    assert runtime.status()["automatic_exchange_order_execution"] is False


def test_runtime_coalesces_and_persists_decisions_in_background():
    async def scenario():
        repository = TraceRepository()
        runtime = trace_runtime(repository)
        older = trace_decision()
        newer = trace_decision()
        newer["score"] = 91
        runtime._queue_decision_persistence([older, newer])
        assert runtime._persistence_task is not None
        assert runtime.status()["persistence_worker_running"] is True
        await runtime._persistence_task
        assert repository.decision_calls == 1
        assert runtime.status()["persistence_pending_count"] == 0

    asyncio.run(scenario())


class DemoReadinessLedger:
    def __init__(self, active=False):
        self.active=active

    def kill_switch_status(self):
        return {"active":self.active,"reason":"TEST_HALT" if self.active else None}


def ready_demo_runtime():
    runtime=trace_runtime(None)
    runtime.risk_engine=RiskManagementEngine()
    runtime.config.update({
        "entry_mode":"AUTONOMOUS_DEMO",
        "demo_auto_execution_enabled":True,
        "exchange_enabled":{"binance":True,"bybit":False,"delta":False},
    })
    runtime.demo_execution_server_enabled=True
    runtime.demo_risk_storage_ready=True
    runtime.demo_risk_ledger=DemoReadinessLedger(active=False)
    runtime.demo_risk_reconciliation={"complete":True,"failures":[]}
    runtime.demo_execution_callback=lambda candidate, config: {"status":"PROTECTED_DEMO_POSITION"}
    runtime._running=True
    return runtime


def test_automatic_demo_execution_status_requires_every_gate_and_running_runtime():
    runtime=ready_demo_runtime()
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is True
    assert status["automatic_demo_execution_blockers"] == []


def test_automatic_demo_execution_status_fails_closed_when_persistent_kill_switch_is_active():
    runtime=ready_demo_runtime()
    runtime.demo_risk_ledger=DemoReadinessLedger(active=True)
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is False
    assert "PERSISTENT_RISK_KILL_SWITCH_ACTIVE" in status["automatic_demo_execution_blockers"]

def test_runtime_status_reads_durable_demo_ledger_once_per_response():
    runtime=ready_demo_runtime()

    class CountingLedger(DemoReadinessLedger):
        def __init__(self):
            super().__init__(active=False)
            self.read_count=0
        def kill_switch_status(self):
            self.read_count += 1
            return {"active": False, "reason": None}

    ledger=CountingLedger()
    runtime.demo_risk_ledger=ledger
    status=runtime.status()

    assert status["risk_kill_switch"]["active"] is False
    assert status["automatic_exchange_order_execution"] is True
    assert status["automatic_demo_execution_blockers"] == []
    assert ledger.read_count == 1


def test_automatic_demo_execution_is_independent_of_retired_global_reconciliation():
    runtime=ready_demo_runtime()
    runtime.demo_risk_reconciliation={"complete":False,"failures":["LEGACY_DIAGNOSTIC"]}
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is True
    assert "BINANCE_DEMO_RECONCILIATION_INCOMPLETE" not in status["automatic_demo_execution_blockers"]
    assert status["global_reconciliation"]["status"] == "RETIRED"


def test_automatic_demo_execution_status_fails_closed_when_server_feature_flag_is_off():
    runtime=ready_demo_runtime()
    runtime.demo_execution_server_enabled=False
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is False
    assert "SERVER_DEMO_EXECUTION_FEATURE_FLAG_OFF" in status["automatic_demo_execution_blockers"]


def test_automatic_demo_execution_status_fails_closed_when_runtime_is_stopped_or_paused():
    runtime=ready_demo_runtime()
    runtime._running=False
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is False
    assert "AUTONOMOUS_RUNTIME_NOT_RUNNING" in status["automatic_demo_execution_blockers"]
    runtime._running=True
    runtime._paused=True
    status=runtime.status()
    assert status["automatic_exchange_order_execution"] is False


class CaptureRuntimeRiskGate:
    def __init__(self):
        self.kwargs = None

    def evaluate_runtime_gate(self, **kwargs):
        self.kwargs = kwargs
        return {"allowed": True, "blockers": [], "gate_status": "PASS"}


def _risk_gate_evidence(runtime, scan_id):
    book = runtime.market_data.get_book("binance", "BTCUSDT")
    return {
        "book": book,
        "trades": runtime.market_data.get_recent_trades("binance", "BTCUSDT", 500),
        "provenance": {
            "scan_id": scan_id,
            "book_received_at_ms": int(__import__("time").time() * 1000),
        },
    }


def test_demo_preliminary_risk_gate_does_not_assume_full_per_trade_budget():
    runtime = build_runtime(None)
    gate = CaptureRuntimeRiskGate()
    runtime.risk_engine = gate
    snapshot = {
        "account_equity": 5000,
        "risk_limit_basis_equity": 4500,
        "positions": {},
        "closed_trades": [],
        "orders": [],
        "fee_rate": 0.0004,
    }

    runtime._evaluate_symbol(
        market_fixture(),
        {"score": 40, "confidence": 70},
        evidence_snapshot=_risk_gate_evidence(runtime, "demo-preliminary-risk"),
        demo_risk_snapshot=snapshot,
    )

    assert gate.kwargs is not None
    assert gate.kwargs["proposed_trade_risk_cash"] == 0.0
    assert gate.kwargs["proposed_notional"] == 0.0
    assert gate.kwargs["proposed_leverage"] == 1.0
    assert gate.kwargs["account_equity"] == 5000
    assert gate.kwargs["risk_limit_basis_equity"] == 4500


def test_diagnostic_risk_gate_uses_zero_unsized_proposal_before_final_sizing():
    runtime = build_runtime(None)
    gate = CaptureRuntimeRiskGate()
    runtime.risk_engine = gate

    runtime._evaluate_symbol(
        market_fixture(),
        {"score": 40, "confidence": 70},
    )

    assert gate.kwargs is not None
    assert gate.kwargs["proposed_trade_risk_cash"] == 0.0
    assert gate.kwargs["proposed_notional"] == 0.0
    assert gate.kwargs["proposed_leverage"] == 1.0


def test_preliminary_zero_sized_proposal_does_not_disable_final_risk_guardrails():
    engine = RiskManagementEngine()
    engine.set_kill_switch(True, "TEST_OPERATOR_HALT")
    result = engine.evaluate_runtime_gate(
        account_equity=5000,
        closed_trades=[],
        orders=[],
        positions={},
        symbol="BTCUSDT",
        config={"risk_per_trade_pct": 0.5, "cooldown_seconds": 0},
        synchronized_book=True,
        proposed_trade_risk_cash=0.0,
        proposed_notional=0.0,
        proposed_leverage=1.0,
        now_ms=1796710000000,
    )

    assert result["allowed"] is False
    assert "RISK_KILL_SWITCH_ACTIVE" in result["blockers"]


def test_runtime_status_reports_realized_demo_trade_performance_from_closed_ledger_rows():
    runtime = ready_demo_runtime()

    class PerformanceLedger(DemoReadinessLedger):
        def __init__(self):
            super().__init__(active=False)
        def closed_trades_today(self, now_ms=None):
            return [
                {"symbol": "BTCUSDT", "net_pnl": "12.50"},
                {"symbol": "ETHUSDT", "net_pnl": "-4.25"},
                {"symbol": "SOLUSDT", "net_pnl": "0"},
                {"symbol": "BADUSDT", "net_pnl": "not-a-number"},
            ]
        def closed_trades_last_24h(self, now_ms=None):
            return [
                {"symbol": "BTCUSDT", "net_pnl": "8.00"},
                {"symbol": "ETHUSDT", "net_pnl": "-2.50"},
                {"symbol": "BADUSDT", "net_pnl": "invalid"},
            ]
        def status(self, now_ms=None):
            return {
                "kill_switch": {"active": False, "reason": None},
                "active_reservations": 0,
                "open_positions": 0,
                "reservations": [],
                "closed_trades": [
                    {"symbol": "BTCUSDT", "net_pnl": "12.50"},
                    {"symbol": "ETHUSDT", "net_pnl": "-4.25"},
                    {"symbol": "SOLUSDT", "net_pnl": "0"},
                    {"symbol": "BADUSDT", "net_pnl": "not-a-number"},
                ],
            }

    runtime.demo_risk_ledger = PerformanceLedger()
    status = runtime.status()
    performance = status["demo_trade_performance"]
    assert performance["source"] == "POSTGRES_CLOSED_TRADES_UTC_DAY"
    assert performance["closed_trades"] == 3
    assert performance["winning_trades"] == 1
    assert performance["losing_trades"] == 1
    assert performance["breakeven_trades"] == 1
    assert performance["win_rate_percent"] == 33.33
    assert performance["realized_net_pnl"] == 8.25
    assert performance["last_24h_query_status"] == "AVAILABLE"
    assert performance["last_24h_closed_trades"] == 2
    assert performance["last_24h_realized_net_pnl"] == 5.5
    assert performance["last_24h_period"] == "ROLLING_24_HOURS"
    assert performance["gross_profit_and_loss"] is None
