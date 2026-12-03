# Phase 6 — Controlled Binance Futures Demo Certification Plan

**Scope:** Binance Futures Demo only. No live credentials, live endpoints, real-money orders, or automatic live transition. The existing nine-layer decision engine remains the signal source. Stage 6.1 must pass before later stages; it is certified on 2026-12-03.

## Stage sequence and acceptance gates

| Stage | Scope | Acceptance gate | Status |
|---|---|---|---|
| 6.1 | Demo safety architecture, operator authentication, durable risk ledger, atomic exposure reservation, kill switch, protective-order state, reconciliation and restart recovery | CI, database security, transactional lifecycle tests, deployed PostgreSQL readiness and read-only Demo connectivity | CERTIFIED |
| 6.2 | Signal-to-trade qualification: turn valid nine-layer BUY/SELL decisions into short-lived, explainable Demo candidates | Only valid directional signals with fresh synchronized books, critical layers, liquidity and risk gates can create candidates; deterministic identity; no order submission | CERTIFIED |
| 6.3 | Entry simulation: reference price, bid/ask spread, slippage, fees, quantity precision and simulated fill outcomes | Deterministic long/short fills, adverse slippage, fee accounting, invalid/stale quote rejection and reproducible tests | NOT STARTED |
| 6.4 | Protective exit engine: initial stop-loss / take-profit levels, trigger rules and exit-price simulation | Directional correctness, gap/slippage handling, both-side coverage and no naked simulated positions | NOT STARTED |
| 6.5 | Position management: open position lifecycle, partial exits, trailing stops, retracement and break-even behavior | Deterministic position state transitions, no quantity over-close, monotonic protective levels and restart-safe state | NOT STARTED |
| 6.6 | Risk management: risk-based sizing, notional/exposure caps, daily loss, trade count, leverage, drawdown and kill switch | Pre-entry and post-fill risk gates, atomic reservations, realized/unrealized accounting and fail-closed limits | NOT STARTED |
| 6.7 | Binance Futures Demo integration | Strict Demo host and credentials, authenticated account/position/order reconciliation, exchange filters, idempotent entry, confirmed SL/TP, cancel/close handling; no live endpoint path | INTEGRATION IMPLEMENTED — CERTIFICATION PENDING |
| 6.8 | Failure and recovery | Disconnects, timeouts, unknown outcomes, duplicate signals, partial fills, rejected/canceled orders, process restarts and database/API outages | NOT STARTED |
| 6.9 | Continuous controlled Demo run | Sustained read-only feed + controlled Demo execution validation, monitoring, complete audit trail, bounded limits, no unresolved reconciliation gaps | NOT STARTED |
| 6.10 | Final Phase 6 certification | All preceding gates pass, evidence bundle and independent safety audit; explicit Demo-only boundary remains enforced | NOT STARTED |

## Stage 6.2 implementation boundary

The signal-to-trade qualification service is a read-only adapter between the nine-layer decision output and later entry simulation. It does not call the Binance client, paper-order endpoint, or Demo order endpoint. Candidate creation requires:

- A BUY or SELL decision with entry_eligible=true and side consistency.
- A valid symbol and positive finite reference price.
- A synchronized, fresh, integrity-valid order book.
- Score and directional consensus above configured thresholds.
- Available critical directional evidence.
- A passing risk-execution layer and spread/liquidity gate.
- A deterministic candidate ID and bounded expiry time.

The candidate payload is marked PAPER_ONLY, execution_authorized=false, order_placement_attempted=false, and live_execution_enabled=false. A candidate is not an order instruction.

## Global safety invariants

1. Binance Futures Demo is the only exchange execution target.
2. Live credentials and live authenticated endpoints are excluded from runtime execution and diagnostics.
3. Demo execution remains disabled by default and is never auto-enabled by deployment.
4. Persistent kill switch and PostgreSQL risk storage are mandatory for any later Demo execution gate.
5. No entry may be accepted without a valid risk reservation and confirmed protective-order lifecycle.
6. Unknown exchange outcomes retain exposure reservations and halt new entries until reconciliation.
7. No stage may silently bypass the preceding stage's acceptance gate.
8. Every stage must have unit, integration, failure-injection and CI evidence appropriate to its scope.
9. Continuous-run results must be reported honestly; a short connectivity probe is not sustained-run certification.
10. Phase 6 certification does not authorize live-money trading.

## Progress record

### 2026-12-03 — Stage 6.1
Certified Demo-only safety architecture. See STAGE_6_1_ARCHITECTURE_SAFETY_AUDIT.md.

### 2026-12-03 — Stage 6.2
Implemented SignalToTradeEngine, integrated candidate qualification into autonomous runtime decision traces, added read-only status endpoint /api/signal-to-trade/status, and added unit/runtime tests plus a dedicated CI workflow. Candidate generation is intentionally separate from paper or exchange order execution. Focused tests: 23 passed; full backend suite: 644 passed, 15 subtests passed; compile, infrastructure, Docker, Bandit and dependency audits passed. Render deployed runtime verified candidate endpoint in PAPER_ONLY/read-only mode, PostgreSQL active, kill switch active, Binance Demo read-only account connected, and no order placement. Stage 6.2 certified.


### 2026-12-04 — Operator Controls and autonomous Demo wiring

Implemented on `integration/control-demo-autonomous`: Supabase versioned Controls persistence and startup restore; server-side application of direction, strategy, liquidity, volume, scanner, cooldown and Phase 6.6 risk settings; Binance Demo-only scanner routing; protected autonomous candidate callback; authenticated Demo positions and closed-trade visibility in the app. The operator and server Demo switches remain independent, the persistent kill switch remains active, and no order was submitted. Full CI and deployed read-only preflight are required before Demo order validation.
