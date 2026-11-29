import unittest
from unittest.mock import patch

from scripts.stage3_live_certification import (
    REQUIRED,
    baseline_counters,
    validate_continuity,
    validate_ready,
    collect,
    STABILITY_FIELDS,
)


def make_sample():
    feed = {
        "active_symbols": list(REQUIRED),
        "symbol_status": {},
    }
    unified = {"books": {}}
    for i, symbol in enumerate(REQUIRED):
        feed["symbol_status"][symbol] = {
            "connected": True,
            "synchronized": True,
            "stale": False,
            "book_valid": True,
            "last_update_id": 1000 + i,
            "last_book_update_age_seconds": 0.25,
            "last_event_age_seconds": 0.2,
            "last_sync_age_seconds": 0.3,
            "messages_received": 50,
            "sequence_gaps": 0,
            "error": None,
            **{field: (None if field.endswith("_at") or field.endswith("_reason") or field == "synchronized_since" or field == "connected_at" else 1) for field in STABILITY_FIELDS},
        }
        unified["books"]["binance:" + symbol] = {
            "synchronized": True,
            "stale": False,
            "age_seconds": 0.3,
            "integrity_error": None,
            "best_bid": 100.0,
            "best_ask": 101.0,
            "sequence": 1000 + i,
        }
    return {"timestamp": "2026-11-29T00:00:00+00:00", "feed": feed, "unified": unified}


class Stage3LiveCertificationTests(unittest.TestCase):
    def test_ready_sample_accepts_three_fresh_non_crossed_books(self):
        sample = make_sample()
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertEqual(validate_ready(sample), [])

    @patch("scripts.stage3_live_certification.fetch_json")
    def test_collect_uses_consolidated_observability_endpoint(self, fetch):
        sample = make_sample()
        payload = {
            "timestamp": sample["timestamp"],
            "mode": "PUBLIC_MARKET_DATA_PAPER_ONLY",
            "live_execution_enabled": False,
            "primary_binance_demo_feeder": sample["feed"],
            "unified_market_data": sample["unified"],
        }
        fetch.return_value = payload
        collected = collect("https://example.invalid")
        self.assertEqual(collected["feed"], sample["feed"])
        self.assertEqual(collected["unified"], sample["unified"])
        self.assertEqual(fetch.call_args.args[0], "https://example.invalid/api/market-data/observability")

    def test_crossed_book_fails_readiness(self):
        sample = make_sample()
        sample["unified"]["books"]["binance:BTCUSDT"]["best_ask"] = 99.0
        errors = validate_ready(sample)
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("invalid or crossed" in error for error in errors))

    def test_stale_book_fails_readiness(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["ETHUSDT"]["last_book_update_age_seconds"] = 3.2
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("exceeds 3s" in error for error in validate_ready(sample)))

    def test_unified_sequence_behind_feeder_fails_readiness(self):
        sample = make_sample()
        sample["unified"]["books"]["binance:SOLUSDT"]["sequence"] = 1
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("sequence missing or behind" in error for error in validate_ready(sample)))

    def test_malformed_message_counter_is_rejected_without_crashing(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["BTCUSDT"]["messages_received"] = "bad"
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("invalid message counter" in error for error in validate_ready(sample)))

    def test_nan_age_is_rejected(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["SOLUSDT"]["last_book_update_age_seconds"] = float("nan")
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("exceeds 3s or unavailable" in error for error in validate_ready(sample)))

    def test_stale_websocket_event_age_fails_readiness(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["BTCUSDT"]["last_event_age_seconds"] = 3.1
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        self.assertTrue(any("WebSocket event age" in error for error in validate_ready(sample)))

    def test_continuity_rejects_nonadvancing_update_id(self):
        sample = make_sample()
        sample["observability"] = {"mode": "PUBLIC_MARKET_DATA_PAPER_ONLY", "live_execution_enabled": False}
        baseline = baseline_counters(sample)
        previous_ids = {symbol: sample["feed"]["symbol_status"][symbol]["last_update_id"] for symbol in REQUIRED}
        previous_messages = {symbol: 50 for symbol in REQUIRED}
        errors, _, _, _ = validate_continuity(sample, REQUIRED, baseline, previous_ids, previous_messages, 10.0, 11.0)
        self.assertTrue(any("update ID did not advance" in error for error in errors))

    def test_continuity_rejects_reconnect_and_snapshot_refresh(self):
        sample = make_sample()
        baseline = baseline_counters(sample)
        previous_ids = {symbol: sample["feed"]["symbol_status"][symbol]["last_update_id"] for symbol in REQUIRED}
        previous_messages = {symbol: 50 for symbol in REQUIRED}
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
        sample["feed"]["symbol_status"]["BTCUSDT"]["reconnect_count"] = 2
        sample["feed"]["symbol_status"]["ETHUSDT"]["snapshot_count"] = 2
        errors, _, _, _ = validate_continuity(sample, REQUIRED, baseline, previous_ids, previous_messages, 10.0, 11.0)
        self.assertTrue(any("reconnect_count changed" in error for error in errors))
        self.assertTrue(any("snapshot_count changed" in error for error in errors))

    def test_continuity_rejects_long_observation_gap(self):
        sample = make_sample()
        baseline = baseline_counters(sample)
        previous_ids = {symbol: sample["feed"]["symbol_status"][symbol]["last_update_id"] for symbol in REQUIRED}
        previous_messages = {symbol: 50 for symbol in REQUIRED}
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
            sample["unified"]["books"]["binance:" + symbol]["sequence"] += 1
        errors, _, _, gap = validate_continuity(sample, REQUIRED, baseline, previous_ids, previous_messages, 10.0, 15.5)
        self.assertEqual(gap, 5.5)
        self.assertTrue(any("sampling gap" in error for error in errors))


if __name__ == "__main__":
    unittest.main()
