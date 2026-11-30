# Phase 5.6 — Reliability, Transitions & Exchange Coverage Validation

**Date:** 2026-11-30
**Repository:** mahaboobgstp-hub/orderflow-scalper
**Branch:** stage5-6-reliability-validation
**Status:** VALIDATION PASS; LIVE MULTI-EXCHANGE COVERAGE BLOCKER

## Scope
Validate detector state transitions, persistence expiry, invalid-data isolation, per-exchange/symbol history isolation, and live endpoint behavior.

## Test evidence

| Gate | Result |
|---|---|
| BUY → NEUTRAL → SELL classification transition | PASS |
| Persistence window expiry | PASS |
| Stale/unsynchronized/over-age input rejected | PASS |
| Rejected data does not poison persistence history | PASS |
| Exchange + symbol history isolation | PASS |
| Existing detector suite | PASS |
| Full backend regression on this branch | **520 passed, 15 subtests passed** |

Added focused reliability tests in `backend/tests/test_phase5_6_reliability.py`: 4/4 passed.

## Live API spot-check

| Endpoint | Result |
|---|---|
| `/health` | HTTP 200, valid JSON |
| `/api/exchanges/status` | HTTP 200, valid JSON |
| `/api/market-data/status` | HTTP 200, valid JSON |
| `/api/market-data/observability` | HTTP 200, valid JSON |
| `/api/imbalance/status` | HTTP 200, valid JSON |
| Binance BTCUSDT imbalance, 10 levels | HTTP 200, valid JSON, BUY_PRESSURE, quality 100 |
| Bybit BTCUSDT imbalance | HTTP 404 |
| Delta BTCUSDT imbalance | HTTP 404 |
| Unknown exchange request | HTTP 400 (correctly rejected) |

Live unified feeder status at spot-check: BTCUSDT, ETHUSDT, SOLUSDT were healthy, synchronized, fresh, and reported zero sequence gaps. However, exchange adapters (Binance, Bybit, Delta) in the separate exchange-connectivity status returned disconnected.

## Finding / blocker

The detector itself is exchange-agnostic and accepts normalized synchronized books. Live market-data publication currently supports the Binance demo feeder symbols. The Bybit and Delta live detector requests return 404 because their books are not currently published into the unified market-data engine. The multi-exchange adapters are present but disconnected in the observed runtime status.

This is **not a detector calculation failure**; it is an upstream live-data coverage/integration limitation. If Stage 5.6 requires live Bybit and Delta coverage, that gate cannot be certified until the feed integration is implemented and validated.

## Decision

- Reliability and detector logic gates: PASS.
- Live Binance validation: PASS.
- Live Bybit/Delta coverage: BLOCKED.
- Phase 5.6 overall: **NOT CERTIFIED yet**, pending multi-exchange coverage decision/implementation.
- Phase 5.7 final audit/certification: **BLOCKED** until Phase 5.6 blocker is resolved.
