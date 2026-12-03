# Stage 6.7 — Binance Futures Demo Integration

**Status:** Guarded Demo coordinator implemented; CI and deployed read-only preflight verification pending. Actual order submission remains disabled by the default feature flag and persistent kill switch.

## Purpose

Connect the certified Stage 6.2 candidate, Stage 6.6 risk sizing and Stage 6.1 durable reservation to the existing protected Binance Futures Demo order coordinator. The coordinator must reject all non-Demo execution paths and require confirmed protective coverage before returning success.

## Implementation

- Adds strict Demo book-ticker read and leverage-setting client methods.
- Adds validated exchange market-filter extraction for quantity step, minimum/maximum quantity, minimum notional and price tick.
- Requires a fresh eligible Stage 6.2 Binance candidate and authenticated Demo account equity.
- Recalculates a bounded quantity using Stage 6.6 risk policy and exchange filters.
- Computes stop-loss/take-profit protection using Stage 6.4 protective levels.
- Creates an idempotent persistent Stage 6.1 risk reservation before order submission.
- Uses the existing execute_protected_demo_order coordinator, which now requires:
  - One-way position mode.
  - A verified flat position for the symbol.
  - No unresolved open orders for the symbol.
  - Confirmed integer leverage before entry.
  - A durable risk reservation.
  - Authoritative entry fill reconciliation.
  - Both stop-loss and take-profit exchange acknowledgements.
- Any ambiguous entry outcome or protection failure remains reserved and halts further entries.
- Adds authenticated POST /api/phase6-demo/execute-candidate.
- Execution is additionally guarded by DEMO_EXECUTION_ENABLED, verified PostgreSQL storage and an inactive persistent kill switch.

## Tests

- Demo host/book-ticker and leverage endpoint contract.
- Invalid leverage and mismatched leverage acknowledgement.
- Exchange precision extraction.
- Flat one-way preflight and open-order rejection.
- Leverage set before entry submission.
- Existing protected-entry, partial-fill, timeout and protective-order confirmation regression tests.

## Safety boundary

No live Binance endpoint is accepted by BinanceDemoClient. The execution route is disabled unless the server-side Demo feature flag is explicitly enabled and the durable kill switch is clear. No live credentials or live order endpoint is used. A successful API result requires both protective orders confirmed.

## Acceptance gate

Stage 6.7 passes only after CI, deployed Demo read-only account/book-ticker checks, feature-flag/kill-switch lock checks and mocked end-to-end coordinator tests pass. Actual Demo order submission is a separately controlled runtime operation; this stage never enables it automatically.


## Autonomous Controls and Runtime Integration — 2026-12-04

- Operator Controls are stored as versioned records in Supabase `strategy_config`; the newest active version is restored before runtime construction.
- The backend validates risk/strategy controls and applies them to the nine-layer decision engine and scanner: direction, strategy switches, market-regime filter, minimum 24-hour volume, minimum order-book depth, opportunity score, scan interval, symbol limit, leverage, exposure, stop risk, daily loss, trade count, open-position count, and per-symbol cooldown.
- The autonomous scanner uses the Binance Futures Demo REST host. The live Binance public adapter is disabled to prevent live order-book data from contaminating the Demo signal stream.
- In `AUTONOMOUS_DEMO` mode, eligible Stage 6.2 candidates are routed through the Phase 6.6 risk sizing, Stage 6.1 durable reservation, and protected Stage 6.7 order coordinator. The runtime does not use the paper simulator for entries in this mode.
- Automatic entry requires both the saved operator switch and `DEMO_EXECUTION_ENABLED`, verified Supabase PostgreSQL risk storage, a cleared persistent kill switch, fresh Demo quotes, exchange filters, one-way flat-position preflight, idempotent reservation, and confirmed stop-loss/take-profit acknowledgements.
- The app can read authenticated Demo account balances, open exchange positions, and durable closed-trade net P&L.
- Trailing stop and trailing take-profit switches remain paper-simulator controls. Demo entries currently use a fixed initial stop and take-profit derived from the minimum risk/reward setting; break-even management is not active on Demo exchange positions.

### Current safety state

- `DEMO_EXECUTION_ENABLED`: remains disabled until CI and deployed Demo read-only preflight pass.
- Persistent risk kill switch: remains active.
- Operator Demo auto-execution switch: defaults to false.
- No live Binance API host or live order endpoint is enabled.
- No exchange order has been submitted as part of this integration work.

### Verification

- Backend full regression suite and frontend build: passed on integration branch commit `87fc75fa`.
- Infrastructure contract checks: passed on the same commit.
- Stage 6.1, Phase 6.7 and remaining dependent certification workflows: pending completion at the time of this update.
- Deployment and authenticated Demo read-only preflight remain pending.
