# Stage 6.8 — Failure Handling and Restart Recovery

**Status:** Implemented; focused CI, full regression and deployed recovery verification pending.  
**Mode:** BINANCE_FUTURES_DEMO_ONLY. Recovery may read exchange state and cancel unresolved entry orders; it never opens a new position and never clears the persistent kill switch.

## Purpose

Make process restart, database loss/mismatch, network uncertainty, partial fills, orphan exchange positions and orphan open orders fail closed. Durable ledger state and Binance Demo state must reconcile before any new entry can proceed.

## Implementation

- Extends startup reconciliation to require authenticated Demo credentials and account-wide position/open-order snapshots.
- Detects non-zero exchange positions when no durable reservation exists.
- Detects open exchange orders when no durable reservation/protective-order record exists.
- Reconciles active entry reservations against authoritative exchange order state.
- Confirms cumulative fills and rejects regressions or missing fill notional.
- Verifies position side and quantity against durable OPEN reservations.
- Reconciles both stop-loss and take-profit orders and requires both to remain exchange-confirmed.
- Compares account-wide open orders against the expected durable protective-order IDs.
- Reasserts the persistent kill switch on missing credentials, API failure, orphan state, incomplete protection or any mismatch.
- Never auto-releases uncertain reservations and never auto-clears the kill switch.
- Adds a guarded reduce-only Demo close path with exchange-confirmed protection cancellation, flat-position verification and realized P&L from authenticated user-trade history.

## API

- GET /api/demo/risk-ledger/recovery — authenticated recovery state.
- POST /api/phase6-demo/close-position — authenticated risk-reducing close of a durable OPEN protected position.
- Startup reconciliation runs before the application exposes runtime services.

## Tests

- Unknown submission and partial fill handling.
- Restart reconciliation with terminal zero-fill order.
- Missing credentials.
- Orphan position without durable reservation.
- Orphan open order without durable reservation.
- Protected close, protective cancellation and net realized P&L.
- Close quantity/side mismatch leaves reservation open and activates kill switch.

## Safety boundary

Recovery never submits a new entry. The close endpoint only reduces a verified durable OPEN position with confirmed protection, uses exact exchange position quantity and reduceOnly, and records closure only after exchange reports a flat position and trade history is available. Any ambiguity activates the persistent kill switch.
