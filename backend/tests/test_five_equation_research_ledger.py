import pytest

from app.execution.five_equation_research_ledger import FiveEquationResearchLedger
from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor


def test_research_ledger_freezes_prediction_and_records_actual_ticks(tmp_path):
    ledger = FiveEquationResearchLedger(str(tmp_path / "research.sqlite3"))
    ledger.open_prediction(
        trade_id="entry-1", symbol="BTCUSDT", side="BUY",
        entry_time_ms=1000, entry_price=1.0, predicted_target=1.10,
        predicted_duration_ms=10000, predicted_reversal_ms=8000,
        stop_loss=0.98, take_profit=1.10,
        metadata={"prediction_frozen": True},
    )
    ledger.record_tick(symbol="BTCUSDT", price=1.02, exchange_time_ms=1100,
                       received_time_ms=1110, quantity=2, aggressor="BUY", exchange_trade_id="t1")
    ledger.record_tick(symbol="BTCUSDT", price=1.08, exchange_time_ms=1300,
                       received_time_ms=1310, quantity=1, aggressor="BUY", exchange_trade_id="t2")
    ledger.record_tick(symbol="BTCUSDT", price=1.06, exchange_time_ms=1500,
                       received_time_ms=1510, quantity=3, aggressor="SELL", exchange_trade_id="t3")
    result = ledger.snapshot("entry-1")
    assert result["predicted_target"] == 1.10
    assert result["predicted_duration_ms"] == 10000
    assert result["tick_count"] == 3
    assert result["max_favourable_price"] == 1.08
    assert result["first_reversal_tick"]["tick_no"] == 3
    assert result["ticks_survived_before_first_reversal"] == 2
    assert result["milliseconds_until_first_reversal"] == 500
    assert result["target_reached"] is False


@pytest.mark.asyncio
async def test_private_stream_dispatches_conditional_algo_updates():
    received = []
    async def on_event(event):
        received.append(event["e"])
    algo_events = []
    async def on_algo_event(event):
        algo_events.append(event["e"])
    monitor = BinanceDemoUserDataMonitor(client=object(), on_event=on_event, on_algo_event=on_algo_event)
    await monitor._handle_event({"e": "ALGO_UPDATE", "E": 123, "o": {"s": "BTCUSDT", "X": "NEW"}})
    await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "E": 124, "o": {"s": "BTCUSDT", "X": "FILLED"}})
    assert received == ["ORDER_TRADE_UPDATE"]
    assert algo_events == ["ALGO_UPDATE"]
