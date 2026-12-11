import pytest
import time
from fastapi import HTTPException
from app.main import app, paper_submit_order, PaperOrderRequest, risk_engine_status
from app.services.risk_management import RiskManagementEngine
from app.services.paper_trading import PaperTradingEngine

@pytest.mark.anyio
async def test_phase_e_emergency_halt_blocks_manual_paper_order():
    old_risk=getattr(app.state,"risk_management_engine",None)
    old_paper=getattr(app.state,"paper_trading_engine",None)
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"test halt")
    app.state.risk_management_engine=risk
    app.state.paper_trading_engine=PaperTradingEngine(10000)
    try:
        request=PaperOrderRequest(symbol="BTCUSDT",side="long",quantity=0.01,price=50000,stop_loss_price=49000)
        with pytest.raises(HTTPException) as exc:
            await paper_submit_order(request)
        assert exc.value.status_code==423
        assert app.state.paper_trading_engine.account()["open_position_count"]==0
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper

@pytest.mark.anyio
async def test_phase_e_manual_paper_order_allowed_when_halt_clear():
    old_risk=getattr(app.state,"risk_management_engine",None)
    old_paper=getattr(app.state,"paper_trading_engine",None)
    app.state.risk_management_engine=RiskManagementEngine()
    app.state.paper_trading_engine=PaperTradingEngine(10000)
    try:
        request=PaperOrderRequest(symbol="BTCUSDT",side="long",quantity=0.01,price=50000,stop_loss_price=49000)
        result=await paper_submit_order(request)
        assert result["order"]["status"]=="FILLED_SIMULATED"
        assert app.state.paper_trading_engine.account()["open_position_count"]==1
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper

@pytest.mark.anyio
async def test_phase_e_manual_entry_requires_stop_loss():
    old_risk=getattr(app.state,"risk_management_engine",None); old_paper=getattr(app.state,"paper_trading_engine",None)
    app.state.risk_management_engine=RiskManagementEngine(); app.state.paper_trading_engine=PaperTradingEngine(10000)
    try:
        request=PaperOrderRequest(symbol="BTCUSDT",side="long",quantity=0.01,price=50000)
        with pytest.raises(HTTPException) as exc: await paper_submit_order(request)
        assert exc.value.status_code==422
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper

@pytest.mark.anyio
async def test_phase_e_manual_entry_rejects_excess_trade_risk():
    old_risk=getattr(app.state,"risk_management_engine",None); old_paper=getattr(app.state,"paper_trading_engine",None)
    app.state.risk_management_engine=RiskManagementEngine(); app.state.paper_trading_engine=PaperTradingEngine(10000)
    try:
        request=PaperOrderRequest(symbol="BTCUSDT",side="long",quantity=0.01,price=50000,stop_loss_price=40000)
        with pytest.raises(HTTPException) as exc: await paper_submit_order(request)
        assert exc.value.status_code==409
        assert "PROPOSED_TRADE_RISK_EXCEEDS_PER_TRADE_LIMIT" in exc.value.detail["blockers"]
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper

@pytest.mark.anyio
async def test_phase_e_manual_entry_rejects_portfolio_exposure_over_cap():
    old_risk=getattr(app.state,"risk_management_engine",None); old_paper=getattr(app.state,"paper_trading_engine",None)
    app.state.risk_management_engine=RiskManagementEngine(); app.state.paper_trading_engine=PaperTradingEngine(10000)
    try:
        request=PaperOrderRequest(symbol="BTCUSDT",side="long",quantity=0.06,price=50000,stop_loss_price=49900)
        with pytest.raises(HTTPException) as exc: await paper_submit_order(request)
        assert exc.value.status_code==409
        assert "TOTAL_EXPOSURE_LIMIT_WOULD_BE_EXCEEDED" in exc.value.detail["blockers"]
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper

@pytest.mark.anyio
async def test_phase_e_emergency_halt_keeps_runtime_running_for_position_management(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_engine_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine()
    class RuntimeStub:
        def __init__(self):
            self.risk_engine=risk; self.stop_called=False
        def status(self): return {"state":"RUNNING"}
        async def stop(self): self.stop_called=True
    stub=RuntimeStub()
    operator_control.set_runtime(stub)
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        response=await operator_control.engine_command(operator_control.EngineCommandRequest(command="EMERGENCY_HALT"),"test-control-token")
        assert response["applied"] is True
        assert response["engine_state"]=="RUNNING"
        assert risk.kill_switch_status()["active"] is True
        assert stub.stop_called is False
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["engine_state"]=old_engine_state
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated

@pytest.mark.anyio
async def test_persistent_demo_kill_switch_activation_persists_and_blocks_entries(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine()
    class RepoStub:
        def __init__(self): self.calls=[]
        async def engine_state(self,**kwargs): self.calls.append(kwargs); return True
    class DemoLedgerStub:
        def __init__(self): self.active=False; self.calls=[]
        def set_kill_switch(self,active,reason):
            self.calls.append((active,reason)); self.active=active
            return {"active":active,"reason":reason}
    class RuntimeStub:
        def __init__(self):
            self.risk_engine=risk
            self.repository=RepoStub()
            self.demo_risk_ledger=DemoLedgerStub()
            self.demo_risk_storage_ready=True
        def status(self): return {"state":"RUNNING"}
    stub=RuntimeStub(); operator_control.set_runtime(stub)
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        response=await operator_control.activate_risk_kill_switch("test-control-token")
        assert response["activated"] is True and response["persisted"] is True
        assert risk.kill_switch_status()["active"] is True
        assert stub.demo_risk_ledger.active is True
        assert stub.demo_risk_ledger.calls[0][0] is True
        assert stub.repository.calls[-1]["execution_enabled"] is False
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated


@pytest.mark.anyio
async def test_persistent_demo_kill_switch_activation_fails_closed_without_verified_ledger(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    risk=RiskManagementEngine()
    class RuntimeStub:
        risk_engine=risk
        demo_risk_ledger=None
        demo_risk_storage_ready=False
        def status(self): return {"state":"STOPPED"}
    operator_control.set_runtime(RuntimeStub())
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        with pytest.raises(HTTPException) as exc:
            await operator_control.activate_risk_kill_switch("test-control-token")
        assert exc.value.status_code==503
        assert risk.kill_switch_status()["active"] is True
    finally:
        operator_control.set_runtime(old_runtime)


@pytest.mark.anyio
async def test_phase_e_kill_switch_reset_persists_before_clearing(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime; old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"]); old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"persisted test halt")
    class RepoStub:
        def __init__(self): self.calls=[]
        async def engine_state(self,**kwargs): self.calls.append(kwargs); return True
    class RuntimeStub:
        def __init__(self): self.risk_engine=risk; self.repository=RepoStub()
        def status(self): return {"state":"STOPPED"}
    stub=RuntimeStub(); operator_control.set_runtime(stub)
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        response=await operator_control.reset_risk_kill_switch("test-control-token")
        assert response["reset"] is True and response["persisted"] is True
        assert risk.kill_switch_status()["active"] is False
        assert stub.repository.calls[-1]["state"]["risk_kill_switch"]["active"] is False
    finally:
        operator_control.set_runtime(old_runtime); operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events; operator_control.state["updated_at"]=old_updated

@pytest.mark.anyio
async def test_phase_e_kill_switch_reset_fails_closed_on_persistence_failure(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime; old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"]); old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"persist failure test")
    class RepoStub:
        async def engine_state(self,**kwargs): return False
    class RuntimeStub:
        def __init__(self): self.risk_engine=risk; self.repository=RepoStub()
        def status(self): return {"state":"STOPPED"}
    operator_control.set_runtime(RuntimeStub())
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        with pytest.raises(HTTPException) as exc: await operator_control.reset_risk_kill_switch("test-control-token")
        assert exc.value.status_code==503
        assert risk.kill_switch_status()["active"] is True
    finally:
        operator_control.set_runtime(old_runtime); operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events; operator_control.state["updated_at"]=old_updated

@pytest.mark.anyio
async def test_phase_e_persistence_worker_restores_halt_state():
    from app.services.paper_persistence import PaperPersistenceWorker
    class RepoStub:
        async def load_paper_state(self):
            return {"snapshot":{"risk_kill_switch":{"active":True,"reason":"persisted emergency"},"paper_account":{}},
                    "open_positions":[]}
    worker=PaperPersistenceWorker(repo=RepoStub())
    engine=PaperTradingEngine(10000)
    await worker.restore_state(engine)
    assert worker.risk_control_state["active"] is True
    assert worker.risk_control_state["reason"]=="persisted emergency"

@pytest.mark.anyio
async def test_phase_e_state_recovery_failure_activates_fail_closed_halt():
    from app.services.paper_persistence import PaperPersistenceWorker
    class RepoStub:
        async def load_paper_state(self): raise RuntimeError("storage unavailable")
    worker=PaperPersistenceWorker(repo=RepoStub())
    engine=PaperTradingEngine(10000)
    await worker.restore_state(engine)
    assert worker.risk_control_state["active"] is True
    assert worker.risk_control_state["reason"]=="RISK_CONTROL_STATE_UNAVAILABLE"

@pytest.mark.anyio
async def test_phase_e_risk_status_reports_live_paper_metrics(monkeypatch):
    from app.services import operator_control
    old_risk=getattr(app.state,"risk_management_engine",None); old_paper=getattr(app.state,"paper_trading_engine",None)
    old_config=dict(operator_control.state["config"])
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"telemetry test halt")
    paper=PaperTradingEngine(10000)
    paper.closed_trades.append({"net_pnl":-200,"closed_at_ms":int(time.time()*1000)})
    app.state.risk_management_engine=risk; app.state.paper_trading_engine=paper
    try:
        result=await risk_engine_status("test-control-token")
        gate=result["live_portfolio_gate"]
        assert gate["daily_realized_loss"]>=200
        assert "DAILY_LOSS_LIMIT_REACHED" in gate["blockers"]
        assert gate["kill_switch"]["active"] is True
        assert result["execution_enabled"] is False
    finally:
        if old_risk is None: delattr(app.state,"risk_management_engine")
        else: app.state.risk_management_engine=old_risk
        if old_paper is None: delattr(app.state,"paper_trading_engine")
        else: app.state.paper_trading_engine=old_paper
        operator_control.state["config"].clear(); operator_control.state["config"].update(old_config)

@pytest.mark.anyio
async def test_phase_e_live_risk_telemetry_requires_control_token(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    with pytest.raises(HTTPException) as exc:
        await risk_engine_status()
    assert exc.value.status_code==401

@pytest.mark.anyio
async def test_phase_e_legacy_paper_snapshot_without_halt_flag_fails_closed():
    from app.services.paper_persistence import PaperPersistenceWorker
    class RepoStub:
        async def load_paper_state(self):
            return {"snapshot":{"paper_account":{"version":1,"mode":"PAPER_ONLY"}},"open_positions":[]}
    worker=PaperPersistenceWorker(repo=RepoStub())
    await worker.restore_state(PaperTradingEngine(10000))
    assert worker.risk_control_state["active"] is True
    assert worker.risk_control_state["reason"]=="RISK_CONTROL_STATE_MISSING"

@pytest.mark.anyio
async def test_phase_e_exchange_enabled_config_uses_exchange_keys(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_store=operator_control.config_store
    old_version=operator_control.config_version
    old_config=dict(operator_control.state["config"])
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    class StoreStub:
        async def select(self, *args, **kwargs):
            return []
        async def insert(self, *args, **kwargs):
            return None
        async def update(self, *args, **kwargs):
            return None
    operator_control.set_runtime(None)
    operator_control.set_config_store(StoreStub())
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        request=operator_control.ConfigRequest(config={"exchange_enabled":{"binance":True,"bybit":False,"delta":False}})
        result=await operator_control.update_config(request,"test-control-token")
        assert result["accepted"] is True
        assert result["persisted"] is True
        assert operator_control.state["config"]["exchange_enabled"]["binance"] is True
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.set_config_store(old_store)
        operator_control.config_version=old_version
        operator_control.state["config"].clear()
        operator_control.state["config"].update(old_config)
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated


@pytest.mark.anyio
async def test_phase_e_reset_clears_demo_lock_only_after_complete_reconciliation(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"paper halt")
    class RepoStub:
        async def engine_state(self,**kwargs): return True
    class DemoLedgerStub:
        def __init__(self): self.active=True; self.calls=[]
        def status(self): return {"active_reservations":0,"open_positions":0}
        def set_kill_switch(self,active,reason):
            self.calls.append((active,reason)); self.active=active
            return {"active":active,"reason":reason}
        def kill_switch_status(self): return {"active":self.active,"reason":None}
    class RuntimeStub:
        def __init__(self):
            self.risk_engine=risk
            self.repository=RepoStub()
            self.demo_risk_ledger=DemoLedgerStub()
            self.demo_risk_storage_ready=True
            self.demo_risk_reconciliation={"complete":True}
        def status(self): return {"state":"STOPPED"}
    stub=RuntimeStub(); operator_control.set_runtime(stub)
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        result=await operator_control.reset_risk_kill_switch("test-control-token")
        assert result["reset"] is True
        assert stub.demo_risk_ledger.active is False
        assert stub.demo_risk_ledger.calls[0][0] is False
        assert risk.kill_switch_status()["active"] is False
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated


@pytest.mark.anyio
async def test_phase_e_demo_reset_refuses_unresolved_reservations(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"paper halt")
    class RepoStub:
        async def engine_state(self,**kwargs): return True
    class DemoLedgerStub:
        def status(self): return {"active_reservations":1,"open_positions":0}
        def set_kill_switch(self,*args,**kwargs): raise AssertionError("must not reset")
    class RuntimeStub:
        risk_engine=risk
        repository=RepoStub()
        demo_risk_ledger=DemoLedgerStub()
        demo_risk_storage_ready=True
        demo_risk_reconciliation={"complete":True}
        def status(self): return {"state":"STOPPED"}
    operator_control.set_runtime(RuntimeStub())
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        with pytest.raises(HTTPException) as exc:
            await operator_control.reset_risk_kill_switch("test-control-token")
        assert exc.value.status_code==409
        assert risk.kill_switch_status()["active"] is True
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated


@pytest.mark.anyio
async def test_phase_e_demo_reset_ignores_retired_global_reconciliation_when_ledger_is_clear(monkeypatch):
    from app.services import operator_control
    old_runtime=operator_control.runtime
    old_state=operator_control.state["engine_state"]
    old_events=list(operator_control.state["events"])
    old_updated=operator_control.state["updated_at"]
    risk=RiskManagementEngine(); risk.set_kill_switch(True,"paper halt")
    class RepoStub:
        async def engine_state(self,**kwargs): return True
    class DemoLedgerStub:
        def __init__(self): self.active=True; self.calls=[]
        def status(self): return {"active_reservations":0,"open_positions":0}
        def set_kill_switch(self,active,reason):
            self.calls.append((active,reason)); self.active=active
            return {"active":active,"reason":None if not active else reason}
    class RuntimeStub:
        risk_engine=risk
        repository=RepoStub()
        demo_risk_ledger=DemoLedgerStub()
        demo_risk_storage_ready=True
        demo_risk_reconciliation={"complete":False}
        def status(self): return {"state":"STOPPED"}
    stub=RuntimeStub(); operator_control.set_runtime(stub)
    monkeypatch.setenv("CONTROL_API_TOKEN","test-control-token")
    try:
        result=await operator_control.reset_risk_kill_switch("test-control-token")
        assert result["reset"] is True
        assert stub.demo_risk_ledger.active is False
        assert stub.demo_risk_ledger.calls[0][0] is False
        assert risk.kill_switch_status()["active"] is False
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["engine_state"]=old_state
        operator_control.state["events"]=old_events
        operator_control.state["updated_at"]=old_updated
