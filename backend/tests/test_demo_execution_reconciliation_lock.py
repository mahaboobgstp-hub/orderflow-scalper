import asyncio

import pytest

from app.execution.order_service import DemoOrderService
from app.execution.risk_ledger import SQLiteRiskLedger


@pytest.mark.asyncio
async def test_private_stream_reconciliation_waits_for_entry_protection_lifecycle(tmp_path, monkeypatch):
    service = DemoOrderService(
        client=object(),
        risk_ledger=SQLiteRiskLedger(str(tmp_path / "serialized-state.sqlite3")),
    )
    execution_started = asyncio.Event()
    release_execution = asyncio.Event()
    reconciliation_started = asyncio.Event()

    async def fake_execute(**kwargs):
        execution_started.set()
        await release_execution.wait()
        return {"status": "PROTECTED"}

    async def fake_reconcile():
        reconciliation_started.set()
        return {"complete": True}

    monkeypatch.setattr(service, "_execute_protected_demo_order_locked", fake_execute)
    monkeypatch.setattr(service, "_reconcile_persisted_state_locked", fake_reconcile)

    execution = asyncio.create_task(
        service.execute_protected_demo_order(
            idempotency_key="serialized-demo-entry",
            client_order_id="serialized_demo_entry",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.001,
            entry_price=100000,
            stop_loss_price=99500,
            take_profit_price=101000,
            leverage=1,
            equity=1000,
        )
    )
    await execution_started.wait()

    reconciliation = asyncio.create_task(service.reconcile_persisted_state())
    await asyncio.sleep(0)

    assert not reconciliation_started.is_set()
    assert not reconciliation.done()

    release_execution.set()
    result, reconciled = await asyncio.gather(execution, reconciliation)

    assert result["status"] == "PROTECTED"
    assert reconciled["complete"] is True
    assert reconciliation_started.is_set()


@pytest.mark.asyncio
async def test_new_protected_entry_waits_for_in_progress_reconciliation(tmp_path, monkeypatch):
    service = DemoOrderService(
        client=object(),
        risk_ledger=SQLiteRiskLedger(str(tmp_path / "serialized-reconcile.sqlite3")),
    )
    reconciliation_started = asyncio.Event()
    release_reconciliation = asyncio.Event()
    execution_started = asyncio.Event()

    async def fake_reconcile():
        reconciliation_started.set()
        await release_reconciliation.wait()
        return {"complete": True}

    async def fake_execute(**kwargs):
        execution_started.set()
        return {"status": "PROTECTED"}

    monkeypatch.setattr(service, "_reconcile_persisted_state_locked", fake_reconcile)
    monkeypatch.setattr(service, "_execute_protected_demo_order_locked", fake_execute)

    reconciliation = asyncio.create_task(service.reconcile_persisted_state())
    await reconciliation_started.wait()

    execution = asyncio.create_task(
        service.execute_protected_demo_order(
            idempotency_key="serialized-demo-entry-2",
            client_order_id="serialized_demo_entry_2",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.001,
            entry_price=100000,
            stop_loss_price=99500,
            take_profit_price=101000,
            leverage=1,
            equity=1000,
        )
    )
    await asyncio.sleep(0)

    assert not execution_started.is_set()
    assert not execution.done()

    release_reconciliation.set()
    reconciled, result = await asyncio.gather(reconciliation, execution)

    assert reconciled["complete"] is True
    assert result["status"] == "PROTECTED"
    assert execution_started.is_set()


@pytest.mark.asyncio
async def test_independent_symbols_can_execute_protected_lifecycles_concurrently(tmp_path, monkeypatch):
    service = DemoOrderService(
        client=object(),
        risk_ledger=SQLiteRiskLedger(str(tmp_path / "parallel-symbols.sqlite3")),
    )
    started = set()
    both_started = asyncio.Event()
    release = asyncio.Event()

    async def fake_execute(**kwargs):
        started.add(kwargs["symbol"])
        if len(started) == 2:
            both_started.set()
        await release.wait()
        return {"status": "PROTECTED"}

    monkeypatch.setattr(service, "_execute_protected_demo_order_locked", fake_execute)

    def submit(symbol):
        return service.execute_protected_demo_order(
            idempotency_key=f"parallel-{symbol}",
            client_order_id=f"parallel-{symbol}",
            symbol=symbol,
            side="BUY",
            quantity=0.001,
            entry_price=100000,
            stop_loss_price=99500,
            take_profit_price=101000,
            leverage=1,
            equity=1000,
        )

    first = asyncio.create_task(submit("BTCUSDT"))
    second = asyncio.create_task(submit("ETHUSDT"))
    await asyncio.wait_for(both_started.wait(), timeout=1)
    assert started == {"BTCUSDT", "ETHUSDT"}
    release.set()
    results = await asyncio.gather(first, second)
    assert all(result["status"] == "PROTECTED" for result in results)


@pytest.mark.asyncio
async def test_same_symbol_protected_lifecycles_remain_serialized(tmp_path, monkeypatch):
    service = DemoOrderService(
        client=object(),
        risk_ledger=SQLiteRiskLedger(str(tmp_path / "same-symbol.sqlite3")),
    )
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    second_started = asyncio.Event()
    calls = 0

    async def fake_execute(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await release_first.wait()
        else:
            second_started.set()
        return {"status": "PROTECTED"}

    monkeypatch.setattr(service, "_execute_protected_demo_order_locked", fake_execute)

    def submit(key):
        return service.execute_protected_demo_order(
            idempotency_key=key,
            client_order_id=key,
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.001,
            entry_price=100000,
            stop_loss_price=99500,
            take_profit_price=101000,
            leverage=1,
            equity=1000,
        )

    first = asyncio.create_task(submit("same-symbol-first"))
    await first_started.wait()
    second = asyncio.create_task(submit("same-symbol-second"))
    await asyncio.sleep(0)
    assert not second_started.is_set()
    release_first.set()
    results = await asyncio.gather(first, second)
    assert all(result["status"] == "PROTECTED" for result in results)
    assert second_started.is_set()
