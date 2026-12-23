from app.services.independent_exit_suite import IndependentExitSuite


def position(suite, trade_id="t1"):
    suite.register_position({
        "trade_id": trade_id, "symbol": "BTCUSDT", "side": "BUY",
        "entry_price": 100, "quantity": 0.1,
        "take_profit": 110, "stop_loss": 95, "entered_at_ms": 1000,
    })


def test_time_exit_ignores_profit_or_loss():
    suite = IndependentExitSuite()
    position(suite)
    suite.configure("time", {"enabled": True, "duration_seconds": 10})
    result = suite.observe("t1", {"price": 99, "timestamp_ms": 11000})
    assert result["close_intents"][0]["reason"] == "TIME_LIMIT"


def test_percentage_exit_uses_entry_to_target_distance():
    suite = IndependentExitSuite()
    position(suite)
    suite.configure("percentage", {"enabled": True, "target_progress_pct": 70})
    result = suite.observe("t1", {"price": 107, "timestamp_ms": 2000})
    assert result["close_intents"][0]["reason"] == "TARGET_PROGRESS"


def test_momentum_requires_survival_and_hazard_and_persistence():
    suite = IndependentExitSuite()
    position(suite)
    suite.configure("momentum", {"enabled": True, "min_survival_probability": .35,
                                "reversal_hazard_threshold": .65, "persistence_samples": 3})
    data = {"price": 103, "timestamp_ms": 2000, "ofi_aligned": .1,
            "queue_survival": .1, "markov_survival": .1,
            "reversal_hazard": .9, "hawkes_aligned_intensity": .1,
            "deterioration_persistence_count": 2}
    assert suite.observe("t1", data)["close_intents"] == []
    data["deterioration_persistence_count"] = 3
    assert suite.observe("t1", data)["close_intents"][0]["reason"] == "MOMENTUM_INVALIDATION"


def test_ledger_captures_ticks_only_during_explicit_run():
    suite = IndependentExitSuite()
    position(suite)
    suite.observe("t1", {"price": 101, "timestamp_ms": 2000})
    assert suite.ledger("t1")["ticks"] == []
    run = suite.start_ledger_run()
    position(suite, "t2")
    suite.observe("t2", {"price": 102, "timestamp_ms": 3000})
    assert suite.ledger("t2")["ticks"][0]["price"] == 102
    stopped = suite.stop_ledger_run()
    assert stopped["status"] == "FINALIZED"
    suite.observe("t2", {"price": 103, "timestamp_ms": 4000})
    assert len(suite.ledger("t2")["ticks"]) == 1
    assert suite.ledger_runs()["runs"][0]["run_id"] == run["run_id"]


def test_disabled_mechanisms_do_not_emit_intents():
    suite = IndependentExitSuite()
    position(suite)
    result = suite.observe("t1", {"price": 120, "timestamp_ms": 20000,
                                  "ofi_aligned": 0, "queue_survival": 0,
                                  "markov_survival": 0, "reversal_hazard": 1,
                                  "hawkes_aligned_intensity": 0,
                                  "deterioration_persistence_count": 99})
    assert result["close_intents"] == []
