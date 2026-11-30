# Phase 5.5 — Durability & Recovery Certification Report

**Date:** 2026-11-30  
**Repository:** `mahaboobgstp-hub/orderflow-scalper`  
**Tested revision:** `faf6bd9`  
**Certification result:** **PASS — Phase 5.5 certified**

## Certification gates

| Gate | Result | Evidence |
|---|---|---|
| Durability monitor repaired and syntax validated | PASS | Replaced defective shell monitor with Python monitor; compile and short trial passed |
| 15-minute uninterrupted API durability window | PASS | 900.00 seconds, 90 samples, ~10-second cadence |
| HTTP reliability | PASS | 90/90 HTTP 200 |
| JSON integrity | PASS | 90/90 valid JSON |
| Request errors | PASS | 0 |
| 10-level book completeness | PASS | 90/90 samples contained 10 bid and 10 ask levels |
| Detector metrics / quality payload | PASS | 90/90 present |
| Classification transitions | PASS | 32 transitions; all three classes observed |
| Feed synchronization / sequence bridge | PASS | Focused tests and full regression passed |
| Freeze / stale feed rejection / continuity | PASS | Controlled certification tests passed |
| Interruption / reconnect / snapshot recovery behavior | PASS | Controlled tests passed; live upstream outage was not forcibly induced |
| Persistence history behavior / isolation | PASS | Detector persistence tests and targeted BTC/ETH isolation check passed |
| Final live service health | PASS | Health, market-data status, imbalance status and live imbalance endpoints responded successfully |

## Live 15-minute durability results

- Start: `2026-11-30T10:01:59.626250Z`
- End: `2026-11-30T10:16:59.619814Z`
- Observed span: **899.99 seconds**
- Samples: **90**
- HTTP 200: **90/90**
- Valid JSON: **90/90**
- Errors: **0**
- 10 bid + 10 ask levels: **90/90**
- Classification transitions: **32**
- Maximum sample gap: **10.23 seconds**
- Minimum sample gap: **10.08 seconds**

### Latency

| Metric | Value |
|---|---:|
| Average | 111.70 ms |
| Minimum | 76.27 ms |
| Maximum | 232.15 ms |

### Classification distribution

| Classification | Samples |
|---|---:|
| BUY_PRESSURE | 20 |
| NEUTRAL | 15 |
| SELL_PRESSURE | 55 |

## Test evidence

| Test suite | Result |
|---|---|
| Full backend pytest regression | **516 passed, 15 subtests passed** |
| Imbalance detector tests | **16 passed, 5 subtests passed** |
| Persistence-focused detector test | **1 passed** |
| Order-book synchronization tests | **26 passed** |
| Stream synchronization publication tests | **7 passed** |
| Live continuity / freeze / recovery certification tests | **18 passed** |
| Combined synchronization, publication and continuity suites | **51 passed** |

Targeted checks also confirmed:
- An over-age/stale book is rejected.
- Rejected stale input does not corrupt persistence history.
- The next valid BTC sample advances persistence from 1 to 2.
- ETH history remains isolated (starts at sample 1).
- A controlled book change correctly produces SELL_PRESSURE.

## Final live market-data snapshot

Mode: `BINANCE_USDM_DEMO_PUBLIC_BOOKS`

| Symbol | Connected | Synchronized | Fresh | Healthy | Sequence gaps | Reconnects | Recovery count |
|---|---|---|---|---:|---:|---:|
| BTCUSDT | Yes | Yes | Yes | Yes | 0 | 0 | 0 |
| ETHUSDT | Yes | Yes | Yes | Yes | 0 | 0 | 0 |
| SOLUSDT | Yes | Yes | Yes | Yes | 0 | 0 | 0 |

The three unified book endpoints returned HTTP 200 and valid synchronized, non-stale books with 200 bid and 200 ask levels each during the spot-check.

## Notes and limitations

- Recovery and interruption behavior was exercised in controlled tests. **No live upstream outage was intentionally induced** during certification.
- Certification is for market-data durability, detector reliability, synchronization/recovery logic, and software test evidence. It does **not** certify profitability or enable live order execution.
- A non-blocking `pytest-asyncio` fixture-loop-scope deprecation warning appeared during tests.

## Decision

All Phase 5.5 required software and durability gates passed. **Phase 5.5 is certified PASS.** Stage 5.6 / 5.7 gates remain separate and must not be inferred as passed by this report.
