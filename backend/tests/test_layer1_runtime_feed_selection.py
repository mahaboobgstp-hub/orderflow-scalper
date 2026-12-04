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


def test_order_book_readiness_requires_fresh_synchronized_two_sided_book():
    runtime = object.__new__(AutonomousPaperRuntime)

    class MarketData:
        value = {
            "synchronized": True,
            "stale": False,
            "integrity_error": None,
            "age_seconds": 0.5,
            "bids": [[100, 2]],
            "asks": [[101, 3]],
        }

        def get_book(self, exchange, symbol):
            assert exchange == "binance"
            return self.value

    runtime.market_data = MarketData()
    assert runtime._order_book_ready("BTCUSDT") is True

    runtime.market_data.value["synchronized"] = False
    assert runtime._order_book_ready("BTCUSDT") is False

    runtime.market_data.value.update({
        "synchronized": True,
        "age_seconds": 3.1,
    })
    assert runtime._order_book_ready("BTCUSDT") is False

    runtime.market_data.value.update({
        "age_seconds": 0.2,
        "asks": [],
    })
    assert runtime._order_book_ready("BTCUSDT") is False


def test_wait_for_order_books_returns_ready_and_pending_symbols():
    import asyncio

    runtime = object.__new__(AutonomousPaperRuntime)
    ready = {"BTCUSDT"}

    class MarketData:
        def get_book(self, exchange, symbol):
            if symbol in ready:
                return {
                    "synchronized": True,
                    "stale": False,
                    "integrity_error": None,
                    "age_seconds": 0.2,
                    "bids": [[100, 1]],
                    "asks": [[101, 1]],
                }
            return None

    runtime.market_data = MarketData()
    got_ready, pending = asyncio.run(
        runtime._wait_for_order_books(["BTCUSDT", "ETHUSDT"], timeout_seconds=0.05, poll_seconds=0.01)
    )
    assert got_ready == ["BTCUSDT"]
    assert pending == ["ETHUSDT"]
