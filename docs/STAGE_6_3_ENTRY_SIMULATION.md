# Stage 6.3 — Deterministic Entry Simulation

**Status:** Implemented; focused CI, full regression and deployed runtime verification pending.  
**Mode:** PAPER_ONLY. A simulated fill is a calculation record only; it does not create a paper position or submit an exchange order.

## Purpose

Convert a valid, unexpired Stage 6.2 candidate into a deterministic simulated market-entry fill using a fresh Binance market quote, adverse spread/slippage treatment, fee accounting and exchange quantity/price increments.

## Implementation

- Requires an eligible Stage 6.2 candidate with execution_authorized=false and PAPER_ONLY mode.
- Rejects expired candidates, invalid side, missing candidate ID and any candidate that crosses the execution boundary.
- Requires synchronized, fresh, integrity-valid bid/ask quote and a bounded quote age.
- Rejects crossed/invalid markets and spreads above configured maximum.
- Applies adverse execution at ask for BUY and bid for SELL, then adds configured adverse slippage.
- Rounds BUY prices upward and SELL prices downward to the exchange price tick.
- Floors quantity to the exchange quantity step and checks minimum quantity and notional.
- Calculates spread cost, slippage cost, taker fee and total entry cost.
- Creates a deterministic simulation ID from candidate, quote event, side, rounded quantity, fill price and fee rate.
- Returns a simulated fill record only; no order, position or exchange state is mutated.

## API

- GET /api/entry-simulation/status
- POST /api/entry-simulation/evaluate

The API accepts a Stage 6.2 candidate, a normalized quote, quantity, exchange filters and an optional deterministic clock value. The simulator has no Binance client dependency and no paper engine dependency.

## Safety boundary

Every result remains PAPER_ONLY with exchange_order_submission=false, paper_order_submission=false and live_execution_enabled=false. Stage 6.3 does not open positions or place orders.

## Tests

- BUY/SELL adverse fill direction.
- Spread, slippage and taker-fee accounting.
- Quantity-step flooring and price-tick adverse rounding.
- Candidate expiry and invalid execution authorization.
- Stale, future-dated, unsynchronized, crossed and excessively wide quotes.
- Invalid quantity, below-minimum quantity and below-minimum notional.
- Deterministic simulation IDs and read-only status contract.

## Acceptance gate

Stage 6.3 passes only after focused tests, the complete backend suite, CI and deployed runtime simulation smoke all pass.
