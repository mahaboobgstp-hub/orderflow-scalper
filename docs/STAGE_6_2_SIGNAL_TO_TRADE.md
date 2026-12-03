# Stage 6.2 — Signal-to-Trade Qualification

**Status:** CERTIFIED — 2026-12-03.  
**Mode:** PAPER_ONLY. Candidate qualification only; no paper order or exchange order is submitted.

## Purpose

Convert a valid nine-layer BUY/SELL decision into a short-lived, auditable Demo candidate for the subsequent entry-simulation stage. A candidate is not an order instruction and cannot authorize execution.

## Implementation

- SignalToTradeEngine validates symbol syntax and BUY/SELL side consistency.
- Requires nine-layer entry_eligible=true and a directional BUY/SELL decision.
- Requires positive finite reference price.
- Requires a synchronized, fresh, integrity-valid order book.
- Enforces minimum absolute signal score and directional consensus thresholds.
- Requires the critical directional layer list to be present and empty.
- Requires the Layer 9 risk gate to explicitly allow the candidate.
- Requires Layer 6 spread/liquidity quality gate to explicitly pass.
- Creates a deterministic SHA-256 candidate ID from signal and market-event evidence.
- Adds bounded candidate expiry (default 5 seconds, clamped to 250–30000 ms).
- Returns explicit blockers when qualification fails; blocked evaluations never contain a candidate.
- Candidate evidence retains the complete nine-layer map and risk/liquidity evidence.

## Execution isolation

The service has no Binance client dependency and no paper-trading dependency. It cannot call any order endpoint. Candidate records carry:
- mode=PAPER_ONLY
- execution_authorized=false
- order_placement_attempted=false
- live_execution_enabled=false

The autonomous runtime attaches candidate qualification to each decision trace before the existing independent paper-session gate. A candidate alone does not open a paper position.

## API

- GET /api/signal-to-trade/status — thresholds, execution boundary and recent candidate evaluations.
- GET /api/decision-engine/status — runtime trace including signal_to_trade result.

## Tests

- BUY and SELL candidate qualification.
- HOLD/REJECT, side mismatch, weak score, weak consensus, invalid price, stale/unsynchronized book, risk denial, liquidity denial and missing critical layer rejection.
- Deterministic candidate identity and event-sensitive identity.
- Rejects boolean reference prices and score/side direction mismatches.
- Runtime configuration changes are propagated to candidate qualification thresholds.
- Candidate TTL bounds and execution isolation.
- Runtime integration proving candidate creation does not create a paper order or exchange order.

## Acceptance gate

Stage 6.2 passes only after focused tests, the full backend regression suite, CI and deployed read-only runtime verification all pass. No exchange order placement is part of this stage.


## Final verification record — 2026-12-03

| Gate | Evidence | Result |
|---|---|---|
| Focused Stage 6.2 tests | 23 passed | PASS |
| Full backend regression | 644 passed, 1 non-failing deprecation warning, 15 subtests passed | PASS |
| Backend compile | Phase 6.2 CI workflow | PASS |
| Backend infrastructure / contract checks | CI workflow | PASS |
| Docker build | CI workflow | PASS |
| Bandit static scan | No issues identified | PASS |
| Dependency audit | No known vulnerabilities found | PASS |
| Vercel checks | Both project checks passed on the Stage 6.2 checkpoint | PASS |
| Render deployment | Main branch deployment live with candidate service | PASS |
| Runtime candidate endpoint | /api/signal-to-trade/status reports Stage 6.2, PAPER_ONLY and read-only flags | PASS |
| Demo runtime diagnostics | Public REST and authenticated account read connected; no order placement | PASS |

The deployed runtime check confirmed:
- Candidate qualification endpoint active.
- Exchange order submission false.
- Paper order submission false.
- Live execution disabled.
- PostgreSQL risk storage active.
- Persistent kill switch active.
- Binance Futures Demo authenticated account read connected.
- No order placement attempted.

**Final decision: STAGE 6.2 CERTIFIED — READ-ONLY DEMO CANDIDATE QUALIFICATION.**
