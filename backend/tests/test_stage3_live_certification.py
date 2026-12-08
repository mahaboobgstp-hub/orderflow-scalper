import unittest
from unittest.mock import patch

from scripts.stage3_live_certification import (
    REQUIRED,
    STABILITY_FIELDS,
    baseline_counters,
    collect,
    validate_continuity,
    minimum_samples,
    validate_ready,
)


def make_sample():
    feed = {"active_symbols": list(REQUIRED), "symbol_status": {}}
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
            **{
                field: (
                    None
                    if field.endswith("_at")
                    or field.endswith("_reason")
                    or field in ("synchronized_since", "connected_at")
                    else 1
                )
                for field in STABILITY_FIELDS
            },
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
    return {
        "timestamp": "2026-11-29T00:00:00+00:00",
        "feed": feed,
        "unified": unified,
        "observability": {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "live_execution_enabled": False,
        },
    }


def continuity_args(sample, current_time):
    baseline = baseline_counters(sample)
    previous_ids = {s: sample["feed"]["symbol_status"][s]["last_update_id"] for s in REQUIRED}
    previous_messages = {s: sample["feed"]["symbol_status"][s]["messages_received"] for s in REQUIRED}
    previous_unified = {s: sample["unified"]["books"]["binance:" + s]["sequence"] for s in REQUIRED}
    progress = {s: 10.0 for s in REQUIRED}
    return (sample, REQUIRED, baseline, previous_ids, previous_messages, previous_unified, progress, 10.0, current_time)


class Stage3LiveCertificationTests(unittest.TestCase):
    def test_minimum_sample_count_is_derived_from_maximum_sample_gap(self):
        self.assertEqual(minimum_samples(600), 121)
        self.assertEqual(minimum_samples(30), 7)

    def test_minimum_sample_count_rejects_nonpositive_inputs(self):
        with self.assertRaises(ValueError):
            minimum_samples(0)
        with self.assertRaises(ValueError):
            minimum_samples(600, 0)

    def test_ready_sample_accepts_three_fresh_non_crossed_books(self):
        self.assertEqual(validate_ready(make_sample()), [])

    @patch("scripts.stage3_live_certification.fetch_json")
    def test_collect_uses_consolidated_observability_endpoint(self, fetch):
        sample = make_sample()
        fetch.return_value = {
            "timestamp": sample["timestamp"],
            **sample["observability"],
            "primary_binance_demo_feeder": sample["feed"],
            "unified_market_data": sample["unified"],
        }
        collected = collect("https://example.invalid")
        self.assertEqual(collected["feed"], sample["feed"])
        self.assertEqual(collected["unified"], sample["unified"])
        self.assertEqual(fetch.call_args.args[0], "https://example.invalid/api/market-data/observability?symbols=BTCUSDT,ETHUSDT,SOLUSDT&include_probe=false")

    def test_crossed_book_fails_readiness(self):
        sample = make_sample()
        sample["unified"]["books"]["binance:BTCUSDT"]["best_ask"] = 99.0
        self.assertTrue(any("invalid or crossed" in e for e in validate_ready(sample)))

    def test_stale_book_fails_readiness(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["ETHUSDT"]["last_book_update_age_seconds"] = 3.2
        self.assertTrue(any("exceeds 3s" in e for e in validate_ready(sample)))

    def test_unified_sequence_behind_feeder_fails_readiness(self):
        sample = make_sample()
        sample["unified"]["books"]["binance:SOLUSDT"]["sequence"] = 1
        self.assertTrue(any("sequence missing or behind" in e for e in validate_ready(sample)))

    def test_malformed_message_counter_is_rejected(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["BTCUSDT"]["messages_received"] = "bad"
        self.assertTrue(any("invalid message counter" in e for e in validate_ready(sample)))

    def test_nan_book_age_is_rejected(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["SOLUSDT"]["last_book_update_age_seconds"] = float("nan")
        self.assertTrue(any("exceeds 3s or unavailable" in e for e in validate_ready(sample)))

    def test_stale_websocket_event_age_fails_readiness(self):
        sample = make_sample()
        sample["feed"]["symbol_status"]["BTCUSDT"]["last_event_age_seconds"] = 3.1
        self.assertTrue(any("WebSocket event age" in e for e in validate_ready(sample)))

    def test_live_execution_enabled_fails_readiness(self):
        sample = make_sample()
        sample["observability"]["live_execution_enabled"] = True
        self.assertTrue(any("live execution is not explicitly disabled" in e for e in validate_ready(sample)))

    def test_continuity_allows_short_update_id_pause(self):
        sample = make_sample()
        errors, _, _, _, _, _ = validate_continuity(*continuity_args(sample, 11.0))
        self.assertEqual(errors, [])

    def test_continuity_allows_sample_gap_under_five_seconds(self):
        sample = make_sample()
        args = list(continuity_args(sample, 11.9))
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
            sample["unified"]["books"]["binance:" + symbol]["sequence"] += 1
        errors, _, _, _, _, gap = validate_continuity(*args)
        self.assertAlmostEqual(gap, 1.9)
        self.assertEqual(errors, [])

    def test_continuity_rejects_update_id_stall_over_three_seconds(self):
        sample = make_sample()
        errors, _, _, _, _, _ = validate_continuity(*continuity_args(sample, 13.1))
        self.assertTrue(any("update ID stalled" in e for e in errors))

    def test_continuity_rejects_reconnect_and_snapshot_refresh(self):
        sample = make_sample()
        args = list(continuity_args(sample, 11.0))
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
            sample["unified"]["books"]["binance:" + symbol]["sequence"] += 1
        sample["feed"]["symbol_status"]["BTCUSDT"]["reconnect_count"] = 2
        sample["feed"]["symbol_status"]["ETHUSDT"]["snapshot_count"] = 2
        errors, _, _, _, _, _ = validate_continuity(*args)
        self.assertTrue(any("reconnect_count changed" in e for e in errors))
        self.assertTrue(any("snapshot_count changed" in e for e in errors))

    def test_continuity_rejects_message_counter_regression(self):
        sample = make_sample()
        args = list(continuity_args(sample, 11.0))
        sample["feed"]["symbol_status"]["BTCUSDT"]["last_update_id"] += 1
        sample["feed"]["symbol_status"]["BTCUSDT"]["messages_received"] = 49
        sample["unified"]["books"]["binance:BTCUSDT"]["sequence"] += 1
        errors, _, _, _, _, _ = validate_continuity(*args)
        self.assertTrue(any("message counter invalid or regressed" in e for e in errors))

    def test_continuity_rejects_connected_timestamp_change_restart(self):
        sample = make_sample()
        args = list(continuity_args(sample, 11.0))
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
            sample["unified"]["books"]["binance:" + symbol]["sequence"] += 1
        sample["feed"]["symbol_status"]["SOLUSDT"]["connected_at"] = 999.0
        errors, _, _, _, _, _ = validate_continuity(*args)
        self.assertTrue(any("connected_at changed" in e for e in errors))

    def test_continuity_rejects_observation_gap_over_five_seconds(self):
        sample = make_sample()
        args = list(continuity_args(sample, 16.0))
        for symbol in REQUIRED:
            sample["feed"]["symbol_status"][symbol]["last_update_id"] += 1
            sample["feed"]["symbol_status"][symbol]["messages_received"] += 1
            sample["unified"]["books"]["binance:" + symbol]["sequence"] += 1
        errors, _, _, _, _, gap = validate_continuity(*args)
        self.assertEqual(gap, 6.0)
        self.assertTrue(any("sampling gap" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
