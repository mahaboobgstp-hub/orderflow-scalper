#!/usr/bin/env python3
"""Read-only, timestamped Stage 3 live synchronization certification."""
from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime, timezone
from urllib.request import urlopen

REQUIRED = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
STABILITY_SECONDS = 600
SAMPLE_INTERVAL_SECONDS = 0.5  # Faster polling provides margin against one slow observability request.
MAX_SAMPLE_GAP_SECONDS = 5.0
MAX_UPDATE_ID_STALL_SECONDS = 3.0
STABILITY_FIELDS = (
    "connection_attempt_count",
    "successful_connection_count",
    "reconnect_count",
    "recovery_count",
    "snapshot_count",
    "last_disconnect_at",
    "last_disconnect_reason",
    "last_reconnect_at",
    "last_recovery_at",
    "connected_at",
    "synchronized_since",
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def fetch_json(url: str, timeout: float = 15.0):
    with urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def collect(base_url: str):
    # One consolidated endpoint avoids cross-request sequence races and keeps
    # sampling close to one second.
    observability = fetch_json(base_url.rstrip("/") + "/api/market-data/observability?symbols=" + ",".join(REQUIRED) + "&include_probe=false")
    feed = observability.get("primary_binance_demo_feeder")
    unified = observability.get("unified_market_data")
    if not isinstance(feed, dict) or not isinstance(unified, dict):
        raise RuntimeError("Consolidated observability response is missing feeder or unified-book status.")
    observed = observability.get("timestamp")
    if isinstance(observed, (int, float)):
        observed = datetime.fromtimestamp(observed, timezone.utc).isoformat()
    return {
        "timestamp": observed or utc_now(),
        "feed": feed,
        "unified": unified,
        "observability": observability,
    }


def minimum_samples(duration, max_gap=MAX_SAMPLE_GAP_SECONDS):
    """Minimum samples needed to cover duration without exceeding max_gap between samples."""
    if duration <= 0 or max_gap <= 0:
        raise ValueError("duration and max_gap must be positive")
    return math.ceil(duration / max_gap) + 1



def _finite_number(value):
    try:
        number = float(value)
        return number if number == number and abs(number) != float("inf") else None
    except (TypeError, ValueError):
        return None


def validate_ready(sample, required=REQUIRED):
    errors = []
    feed = sample.get("feed", {})
    unified = sample.get("unified", {})
    observability = sample.get("observability", {})
    if observability.get("mode") != "BINANCE_FUTURES_DEMO_ONLY":
        errors.append("observability mode is not explicitly BINANCE_FUTURES_DEMO_ONLY")
    if observability.get("live_execution_enabled") is not False:
        errors.append("live execution is not explicitly disabled")
    active = set(feed.get("active_symbols", []))
    symbols = feed.get("symbol_status", {})
    books = unified.get("books", {})
    for symbol in required:
        if symbol not in active:
            errors.append(f"{symbol}: not in active_symbols")
        state = symbols.get(symbol, {})
        if state.get("connected") is not True:
            errors.append(f"{symbol}: connected is not true")
        if state.get("synchronized") is not True:
            errors.append(f"{symbol}: synchronized is not true")
        if state.get("stale") is not False:
            errors.append(f"{symbol}: stream stale flag is not false")
        if state.get("book_valid") is not True:
            errors.append(f"{symbol}: local book is invalid/crossed")
        update_id = state.get("last_update_id")
        if not isinstance(update_id, int) or isinstance(update_id, bool):
            errors.append(f"{symbol}: missing/invalid last_update_id")
        messages = state.get("messages_received")
        if not isinstance(messages, int) or isinstance(messages, bool) or messages <= 0:
            errors.append(f"{symbol}: no received messages or invalid message counter")
        gaps = state.get("sequence_gaps")
        if not isinstance(gaps, int) or isinstance(gaps, bool) or gaps != 0:
            errors.append(f"{symbol}: sequence_gaps is not a valid zero counter")
        age = _finite_number(state.get("last_book_update_age_seconds"))
        if age is None or age > 3.0:
            errors.append(f"{symbol}: stream book age {age!r} exceeds 3s or unavailable")
        event_age = _finite_number(state.get("last_event_age_seconds"))
        if event_age is None or event_age > 3.0:
            errors.append(f"{symbol}: WebSocket event age {event_age!r} exceeds 3s or unavailable")
        for counter in STABILITY_FIELDS:
            if counter not in state:
                errors.append(f"{symbol}: telemetry missing {counter}")
        if state.get("error") not in (None, ""):
            errors.append(f"{symbol}: stream error {state.get('error')}")
        book = books.get("binance:" + symbol, {})
        if book.get("synchronized") is not True:
            errors.append(f"{symbol}: unified book not synchronized")
        if book.get("stale") is not False:
            errors.append(f"{symbol}: unified book stale flag is not false")
        unified_age = _finite_number(book.get("age_seconds"))
        if unified_age is None or unified_age > 3.0:
            errors.append(f"{symbol}: unified book age {unified_age!r} exceeds 3s or unavailable")
        if book.get("integrity_error") not in (None, ""):
            errors.append(f"{symbol}: unified integrity error {book.get('integrity_error')}")
        bid = _finite_number(book.get("best_bid"))
        ask = _finite_number(book.get("best_ask"))
        if bid is None or ask is None or bid <= 0 or ask <= 0 or bid >= ask:
            errors.append(f"{symbol}: unified best bid/ask invalid or crossed ({bid!r}, {ask!r})")
        sequence = book.get("sequence")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or not isinstance(update_id, int) or isinstance(update_id, bool) or sequence < update_id:
            errors.append(f"{symbol}: unified sequence missing or behind feeder update ID")
    return errors


def baseline_counters(sample, required=REQUIRED):
    return {
        symbol: {field: sample["feed"]["symbol_status"][symbol].get(field) for field in STABILITY_FIELDS}
        for symbol in required
    }


def validate_continuity(
    sample, required, baseline, previous_ids, previous_messages,
    previous_unified_ids, last_progress_times,
    previous_sample_monotonic, current_sample_monotonic,
):
    errors = validate_ready(sample, required)
    gap = current_sample_monotonic - previous_sample_monotonic
    if gap > MAX_SAMPLE_GAP_SECONDS:
        errors.append(f"sampling gap {gap:.3f}s exceeds {MAX_SAMPLE_GAP_SECONDS:.1f}s")
    next_ids = {}
    next_messages = {}
    next_unified_ids = {}
    next_progress_times = dict(last_progress_times)
    for symbol in required:
        state = sample["feed"]["symbol_status"][symbol]
        book = sample["unified"]["books"]["binance:" + symbol]
        for field in STABILITY_FIELDS:
            if state.get(field) != baseline[symbol].get(field):
                errors.append(f"{symbol}: {field} changed during stability window")
        current_id = state.get("last_update_id")
        if not isinstance(current_id, int) or isinstance(current_id, bool):
            errors.append(f"{symbol}: update ID is invalid")
        elif current_id < previous_ids[symbol]:
            errors.append(f"{symbol}: update ID regressed ({previous_ids[symbol]} -> {current_id})")
        elif current_id > previous_ids[symbol]:
            next_progress_times[symbol] = current_sample_monotonic
        elif current_sample_monotonic - next_progress_times[symbol] > MAX_UPDATE_ID_STALL_SECONDS:
            errors.append(f"{symbol}: update ID stalled for more than {MAX_UPDATE_ID_STALL_SECONDS:.1f}s")
        messages = state.get("messages_received")
        if not isinstance(messages, int) or isinstance(messages, bool) or messages < previous_messages[symbol]:
            errors.append(f"{symbol}: message counter invalid or regressed")
        unified_id = book.get("sequence")
        if not isinstance(unified_id, int) or isinstance(unified_id, bool) or unified_id < previous_unified_ids[symbol]:
            errors.append(f"{symbol}: unified sequence regressed")
        next_ids[symbol] = current_id if isinstance(current_id, int) and not isinstance(current_id, bool) else previous_ids[symbol]
        next_messages[symbol] = messages if isinstance(messages, int) and not isinstance(messages, bool) else previous_messages[symbol]
        next_unified_ids[symbol] = unified_id if isinstance(unified_id, int) and not isinstance(unified_id, bool) else previous_unified_ids[symbol]
    return errors, next_ids, next_messages, next_unified_ids, next_progress_times, gap


def compact_sample(sample, elapsed, ids, gap):
    feed = sample["feed"]["symbol_status"]
    books = sample["unified"]["books"]
    detail = {}
    for symbol in REQUIRED:
        state = feed[symbol]
        book = books["binance:" + symbol]
        detail[symbol] = {
            "u": ids[symbol],
            "age": state.get("last_book_update_age_seconds"),
            "event_age": state.get("last_event_age_seconds"),
            "unified_age": book.get("age_seconds"),
            "bid": book.get("best_bid"),
            "ask": book.get("best_ask"),
            "msg": state.get("messages_received"),
            "gaps": state.get("sequence_gaps"),
            "reconnects": state.get("reconnect_count"),
            "recoveries": state.get("recovery_count"),
            "snapshots": state.get("snapshot_count"),
        }
    print("CERT_SAMPLE " + json.dumps({"ts": sample["timestamp"], "elapsed_s": round(elapsed, 2), "gap_s": round(gap, 2), "books": detail}, separators=(",", ":"), sort_keys=True), flush=True)


def _start_window_state(sample, now):
    baseline = baseline_counters(sample)
    previous_ids = {symbol: sample["feed"]["symbol_status"][symbol]["last_update_id"] for symbol in REQUIRED}
    previous_messages = {symbol: sample["feed"]["symbol_status"][symbol]["messages_received"] for symbol in REQUIRED}
    previous_unified_ids = {symbol: sample["unified"]["books"]["binance:" + symbol]["sequence"] for symbol in REQUIRED}
    progress = {symbol: now for symbol in REQUIRED}
    return baseline, previous_ids, previous_messages, previous_unified_ids, progress


def wait_for_warmup(base_url, warmup_seconds=30, startup_timeout=240):
    """Require a stable pre-certification warmup so deployment restarts don't enter the 10m window."""
    deadline = time.monotonic() + startup_timeout
    warmup_start = None
    last_sample = None
    baseline = previous_ids = previous_messages = previous_unified_ids = progress = None
    samples = 0
    while time.monotonic() < deadline:
        try:
            sample = collect(base_url)
            errors = validate_ready(sample)
            current = time.monotonic()
            if errors:
                if warmup_start is not None:
                    print("WARMUP_RESET " + json.dumps({"ts": sample["timestamp"], "reason": errors[:8]}, separators=(",", ":")), flush=True)
                warmup_start = None
                last_sample = None
                samples = 0
                print("WAIT " + json.dumps({"ts": sample["timestamp"], "errors": errors[:8]}, separators=(",", ":")), flush=True)
            elif warmup_start is None:
                warmup_start = current
                baseline, previous_ids, previous_messages, previous_unified_ids, progress = _start_window_state(sample, current)
                last_sample = current
                samples = 1
                print("WARMUP_START " + json.dumps({"ts": sample["timestamp"], "seconds_required": warmup_seconds, "baseline": baseline}, separators=(",", ":"), sort_keys=True), flush=True)
                compact_sample(sample, 0.0, previous_ids, 0.0)
            else:
                elapsed = current - warmup_start
                continuity_errors, next_ids, next_messages, next_unified_ids, next_progress, gap = validate_continuity(
                    sample, REQUIRED, baseline, previous_ids, previous_messages, previous_unified_ids, progress, last_sample, current
                )
                if continuity_errors:
                    print("WARMUP_RESET " + json.dumps({"ts": sample["timestamp"], "elapsed_s": round(elapsed, 2), "reason": continuity_errors[:8]}, separators=(",", ":")), flush=True)
                    warmup_start = current
                    baseline, previous_ids, previous_messages, previous_unified_ids, progress = _start_window_state(sample, current)
                    last_sample = current
                    samples = 1
                    compact_sample(sample, 0.0, previous_ids, 0.0)
                else:
                    samples += 1
                    compact_sample(sample, elapsed, next_ids, gap)
                    previous_ids, previous_messages, previous_unified_ids, progress, last_sample = next_ids, next_messages, next_unified_ids, next_progress, current
                    if elapsed >= warmup_seconds:
                        print("WARMUP_PASS " + json.dumps({"ts": sample["timestamp"], "seconds": round(elapsed, 3), "samples": samples}, separators=(",", ":")), flush=True)
                        return sample
        except Exception as exc:
            if warmup_start is not None:
                print("WARMUP_RESET " + json.dumps({"ts": utc_now(), "reason": repr(exc)}, separators=(",", ":")), flush=True)
            warmup_start = None
            last_sample = None
            samples = 0
            print("WAIT_REQUEST_ERROR " + json.dumps({"ts": utc_now(), "error": repr(exc)}, separators=(",", ":")), flush=True)
        time.sleep(SAMPLE_INTERVAL_SECONDS)
    raise SystemExit("Stage 3 readiness/warmup failed: simultaneous healthy books could not remain stable for the required warmup window within timeout.")


def run_certification(base_url, duration=STABILITY_SECONDS, startup_timeout=240):
    print(f"Stage 3: waiting up to {startup_timeout}s for readiness plus {30}s stable warmup.", flush=True)
    ready_sample = wait_for_warmup(base_url, warmup_seconds=30, startup_timeout=startup_timeout)

    baseline, previous_ids, previous_messages, previous_unified_ids, last_progress_times = _start_window_state(
        ready_sample, time.monotonic()
    )
    start = time.monotonic()
    last_sample = start
    samples = 1
    max_gap = 0.0
    max_age = {symbol: 0.0 for symbol in REQUIRED}
    max_unified_age = {symbol: 0.0 for symbol in REQUIRED}
    initial_ids = previous_ids.copy()
    print("CERT_WINDOW_START " + json.dumps({"ts": ready_sample["timestamp"], "duration_seconds": duration, "baseline": baseline, "initial_update_ids": previous_ids}, separators=(",", ":"), sort_keys=True), flush=True)
    compact_sample(ready_sample, 0.0, previous_ids, 0.0)

    while True:
        now = time.monotonic()
        wait = SAMPLE_INTERVAL_SECONDS - (now - last_sample)
        if wait > 0:
            time.sleep(wait)
        sample = collect(base_url)
        current = time.monotonic()
        elapsed = current - start
        errors, next_ids, next_messages, next_unified_ids, next_progress_times, gap = validate_continuity(
            sample, REQUIRED, baseline, previous_ids, previous_messages, previous_unified_ids, last_progress_times, last_sample, current
        )
        if errors:
            print("CERT_FAIL " + json.dumps({"ts": sample["timestamp"], "elapsed_s": round(elapsed, 3), "errors": errors}, separators=(",", ":"), sort_keys=True), flush=True)
            raise SystemExit("Stage 3 stability window failed; certification is not granted.")
        samples += 1
        max_gap = max(max_gap, gap)
        for symbol in REQUIRED:
            state = sample["feed"]["symbol_status"][symbol]
            book = sample["unified"]["books"]["binance:" + symbol]
            max_age[symbol] = max(max_age[symbol], state["last_book_update_age_seconds"])
            max_unified_age[symbol] = max(max_unified_age[symbol], book["age_seconds"])

        compact_sample(sample, elapsed, next_ids, gap)
        previous_ids, previous_messages, previous_unified_ids, last_progress_times, last_sample = next_ids, next_messages, next_unified_ids, next_progress_times, current
        if elapsed >= duration:
            break

    coverage = time.monotonic() - start
    required_samples = minimum_samples(duration)
    if coverage < duration or samples < required_samples:
        raise SystemExit(f"Stage 3 certification failed: coverage={coverage:.2f}s, samples={samples}, required={duration}s and >={required_samples} samples (max {MAX_SAMPLE_GAP_SECONDS:.1f}s sample gap).")
    print("STAGE3_CERTIFIED " + json.dumps({
        "start_utc": ready_sample["timestamp"],
        "end_utc": sample["timestamp"],
        "coverage_seconds": round(coverage, 3),
        "samples": samples,
        "max_sample_gap_seconds": round(max_gap, 3),
        "max_stream_book_age_seconds": max_age,
        "max_unified_book_age_seconds": max_unified_age,
        "final_update_ids": previous_ids,
        "initial_update_ids": initial_ids,
        "baseline_counters": baseline,
        "criteria": "BTCUSDT, ETHUSDT, SOLUSDT simultaneous; synchronized; fresh <=3s; update IDs and messages monotonic; zero sequence gaps; valid non-crossed books; no reconnect, recovery, snapshot refresh, disconnect or restart during 10-minute window.",
        "execution": "PAPER/DEMO ONLY; REAL ORDERS DISABLED",
    }, separators=(",", ":"), sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="https://orderflow-scalper.onrender.com")
    parser.add_argument("--duration-seconds", type=int, default=STABILITY_SECONDS)
    parser.add_argument("--startup-timeout", type=int, default=240)
    args = parser.parse_args()
    run_certification(args.base_url, args.duration_seconds, args.startup_timeout)
