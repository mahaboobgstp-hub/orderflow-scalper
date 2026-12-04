from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class Feeder:
    max_symbols = 20


def test_order_book_feed_selection_prioritizes_qualified_futures_candidates_over_watchlist():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.config = {"multi_symbol_feed_limit": 20}
    runtime.feeder = Feeder()
    runtime.watchlist = ["BTCUSDT", "ETHUSDT"]

    qualified = [
        {"symbol": f"COIN{i}USDT", "suitability_score": 90 - i}
        for i in range(25)
    ]
    selected = runtime._select_order_book_feed_symbols(qualified)

    assert selected == [f"COIN{i}USDT" for i in range(20)]
    assert "BTCUSDT" not in selected
    assert "ETHUSDT" not in selected


def test_order_book_feed_selection_deduplicates_and_ignores_invalid_symbols():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.config = {"multi_symbol_feed_limit": 5}
    runtime.feeder = Feeder()
    runtime.watchlist = []

    selected = runtime._select_order_book_feed_symbols([
        {"symbol": "btcusdt"},
        {"symbol": "BTCUSDT"},
        {"symbol": "BTC-USD"},
        {"symbol": "ethusdt"},
    ])

    assert selected == ["BTCUSDT", "ETHUSDT"]


def test_order_book_feed_selection_respects_configured_capacity_without_exceeding_feeder():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.config = {"multi_symbol_feed_limit": 3}
    runtime.feeder = Feeder()
    runtime.watchlist = []

    selected = runtime._select_order_book_feed_symbols([
        {"symbol": f"COIN{i}USDT"} for i in range(10)
    ])

    assert selected == ["COIN0USDT", "COIN1USDT", "COIN2USDT"]
