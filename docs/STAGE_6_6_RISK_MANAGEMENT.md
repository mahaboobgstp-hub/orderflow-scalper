# Stage 6.6 — Risk Sizing and Persistent Reservation Gate

**Status:** Implemented; focused CI, full regression and deployed runtime verification pending.  
**Mode:** PAPER_ONLY. Risk sizing and reservations do not submit orders.

## Purpose

Apply account-equity-based risk sizing, stop-distance risk, position-notional caps, leverage limits and exchange quantity filters before a candidate can advance to later Demo execution stages. Persisted reservations remain authoritative and atomic.

## Implementation

- Accepts only eligible, unexpired Binance Futures Demo candidates in PAPER_ONLY mode.
- Calculates a stop from entry price and configured stop distance.
- Computes fee-aware cash risk per unit and per-trade risk budget.
- Sizes quantity as the minimum of risk-budget quantity, position-notional cap and optional requested quantity.
- Floors quantity to exchange step size and checks minimum quantity/notional.
- Enforces max leverage, max risk per trade and max position notional.
- Uses the Stage 6.1 PostgresRiskLedger for idempotent atomic reservation through the existing transaction/RPC boundary.
- Checks the persistent kill switch before attempting reservation; active or unavailable ledger blocks.
- Leaves aggregate exposure, open risk, daily-loss, daily trade-count, position-count and consecutive-loss enforcement to the authoritative atomic Postgres reservation RPC.
- Reservation does not submit an exchange order or create a paper position.

## API

- GET /api/phase6-risk/status
- POST /api/phase6-risk/calculate
- POST /api/phase6-risk/reserve

All Phase 6 risk endpoints require the existing X-Control-Token operator authentication. Reservation is fail-closed and requires the persistent kill switch to be clear; the production kill switch remains active during certification.

## Safety boundary

The risk engine has no order-submission call. All responses remain PAPER_ONLY with exchange_order_submission=false, paper_order_submission=false and live_execution_enabled=false. No kill-switch reset is performed by this stage.

## Tests

- Risk-budget and notional-cap sizing.
- Stop-side, leverage, equity, quantity-step and minimum-notional validation.
- Binance-only and candidate expiry enforcement.
- Deterministic idempotency keys.
- Atomic reservation wrapper with a fake server ledger.
- Persistent kill switch, missing ledger and database error fail-closed behavior.

## Acceptance gate

Stage 6.6 passes only after focused tests, full backend regression, CI, database RPC evidence and deployed authenticated runtime verification all pass.
