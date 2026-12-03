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
