# Stage 6.4 — Protective Exit Planning and Simulation

**Status:** Implemented; focused CI, full regression and deployed runtime verification pending.  
**Mode:** PAPER_ONLY. Protective exits are calculated and evaluated against quotes; no order is placed, modified or canceled.

## Purpose

Require both an initial stop-loss and take-profit for every simulated entry, then evaluate fresh market quotes to determine whether a protective exit would trigger. Exit pricing includes adverse slippage and fee-aware realized P&L.

## Implementation

- Accepts only a valid Stage 6.3 simulated fill that remains PAPER_ONLY and has not crossed an execution boundary.
- Creates directional LONG/SHORT stop-loss and take-profit levels around the simulated entry fill.
- Rounds protective prices conservatively to the supplied exchange tick.
- Requires synchronized, fresh, integrity-valid bid/ask quotes with bounded age.
- Uses bid to evaluate long exits and ask to evaluate short exits.
- Simulates STOP_LOSS and TAKE_PROFIT triggers using current executable touch price, so gaps are not filled optimistically at the trigger.
- Applies adverse exit slippage and taker fee, then reports gross and net P&L including entry fee.
- Returns WATCHING when neither protective level is hit and REJECTED for invalid/stale/ambiguous inputs.
- No position, order or exchange state is mutated.

## API

- GET /api/protective-exit/status
- POST /api/protective-exit/plan
- POST /api/protective-exit/evaluate

## Safety boundary

All results are PAPER_ONLY with exchange_order_submission=false, paper_order_submission=false and live_execution_enabled=false. The service has no exchange client or paper engine dependency.

## Tests

- Long and short SL/TP directional placement and tick rounding.
- Invalid entry simulation and invalid protection boundaries.
- Long/short stop and take-profit triggers.
- Gap-aware touch-price exit and adverse slippage.
- Entry/exit fees and net P&L.
- Freshness, synchronization, crossed quote and invalid plan rejection.
- No-trigger protected-watching state.

## Acceptance gate

Stage 6.4 passes only after focused tests, complete backend regression, CI and deployed runtime smoke verification all pass.
