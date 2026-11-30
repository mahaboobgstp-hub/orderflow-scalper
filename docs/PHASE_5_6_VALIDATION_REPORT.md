# Phase 5.6 — Binance-Only Reliability Validation

**Date:** 2026-11-30
**Repository:** mahaboobgstp-hub/orderflow-scalper
**Branch:** stage5-6-reliability-validation
**Scope decision:** Binance only for current version. Bybit, Delta, and other venues are deferred to later releases and are not certification gates.

## Test evidence

| Gate | Result |
|---|---|
| BUY → NEUTRAL → SELL classification transition | PASS |
| Persistence window expiry | PASS |
| Stale/unsynchronized/over-age input rejected | PASS |
| Rejected data does not poison persistence history | PASS |
| Exchange/symbol history isolation test (logic-level) | PASS |
| Focused reliability tests | 4/4 passed (previously recorded run) |
| Full backend regression on validation branch | 520 passed, 15 subtests passed (previously recorded run) |

The reliability tests validate the detector logic, including isolation behavior. The history-isolation test includes other exchange keys only as a unit-level test of key separation; it does **not** add live Bybit/Delta feeds or change the product scope.

## Binance live API evidence

Previously recorded spot-checks:

| Endpoint | Result |
|---|---|
| `/health` | HTTP 200, valid JSON |
| `/api/exchanges/status` | HTTP 200, valid JSON |
| `/api/market-data/status` | HTTP 200, valid JSON |
| `/api/market-data/observability` | HTTP 200, valid JSON |
| `/api/imbalance/status` | HTTP 200, valid JSON |
| Binance BTCUSDT imbalance (10 levels) | HTTP 200, valid JSON, BUY_PRESSURE, quality 100 |

Previously recorded Binance feeder snapshot: BTCUSDT, ETHUSDT, and SOLUSDT healthy, synchronized, fresh, with zero sequence gaps.

## Out-of-scope exchanges

Bybit and Delta endpoint 404s are explicitly excluded from Stage 5 acceptance criteria under the revised Binance-only scope. They are not defects for this version. Multi-exchange implementation is deferred to a later release.

## Decision

- Reliability logic and targeted tests: **PASS** (based on recorded test evidence).
- Binance live API spot-check: **PASS** (based on recorded live evidence).
- Phase 5.6: **PASS for Binance-only scope**.
- Evidence limitation: latest independent repeat run attempted during current verification, but sandbox command-status/log retrieval was unreliable; no claim of a new repeat result is made here.
