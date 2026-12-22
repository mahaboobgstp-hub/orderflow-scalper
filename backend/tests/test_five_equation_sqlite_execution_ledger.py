from app.execution.five_equation_execution_ledger import FiveEquationExecutionLedger


def test_five_equation_sqlite_journal_round_trips_pair_intent(tmp_path):
    path = tmp_path / "demo-ledger.sqlite3"
    ledger = FiveEquationExecutionLedger(str(path))
    state = {
        "strategy_id": "FIVE_EQUATION",
        "side": "BUY",
        "entry_price": 100.25,
        "quantity": 2.0,
        "protective_trigger": 99.8,
        "take_profit_trigger": 101.1,
        "pending_client_algo_id": "sl-stable-1",
        "pending_take_profit_client_algo_id": "tp-stable-1",
        "protection_status": "PAIR_INTENT_RETAINED",
    }
    ledger.save_position(symbol="BTCUSDT", order_id="entry-1", state=state)
    ledger.record_event(symbol="BTCUSDT", event_type="PAIR_INTENT", payload={"sl": 99.8, "tp": 101.1})

    # Re-open as if the application process restarted.
    restored = FiveEquationExecutionLedger(str(path)).load_positions()
    assert len(restored) == 1
    assert restored[0]["symbol"] == "BTCUSDT"
    assert restored[0]["order_id"] == "entry-1"
    assert restored[0]["state"]["pending_client_algo_id"] == "sl-stable-1"
    assert restored[0]["state"]["pending_take_profit_client_algo_id"] == "tp-stable-1"
    assert restored[0]["state"]["protection_status"] == "PAIR_INTENT_RETAINED"


def test_five_equation_sqlite_journal_deletes_closed_position(tmp_path):
    ledger = FiveEquationExecutionLedger(str(tmp_path / "ledger.sqlite3"))
    ledger.save_position(symbol="ETHUSDT", order_id="entry-2", state={"strategy_id": "FIVE_EQUATION"})
    ledger.delete_position("ETHUSDT")
    assert ledger.load_positions() == []


def test_five_equation_decisions_are_journaled_to_sqlite_without_supabase():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index('logger.info("FIVE_EQUATION_DECISION %s", telemetry)')
    end = source.index("async def _evaluate_symbol", start)
    decision_writer = source[start:end]

    assert 'event_type="FIVE_EQUATION_DECISION"' in decision_writer
    assert "self.execution_ledger.record_event(" in decision_writer
    assert "FIVE_EQUATION_SQLITE_DECISION_CHECKPOINT" in decision_writer
