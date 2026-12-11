# Stage 6.8 — Reservation-Scoped Recovery and Restart Safety

**Status:** Global Binance Demo startup reconciliation retired. Reservation-scoped lifecycle processing remains active.  
**Mode:** BINANCE_FUTURES_DEMO_ONLY.

## Purpose

Keep each submitted order, fill, open position and protective order synchronized with Binance Demo without running an account-wide reconciliation job at startup or on every private-stream event.

## Active design

- Durable PostgreSQL risk-ledger recovery remains local and runs at startup. It restores persisted reservations and preserves existing safety latches; it does not perform account-wide Binance REST reconciliation.
- The Binance private user stream connects without a REST reconciliation preflight.
- ORDER_TRADE_UPDATE events are dispatched to DemoOrderService for authoritative order/trade lookup and reservation-scoped state transitions.
- Per-order idempotency, duplicate-entry checks, symbol-scoped position verification, fill accounting and mandatory SL/TP confirmation remain enforced by the order lifecycle.
- Private-stream disconnection is handled independently as a connectivity safety condition; it does not invoke global reconciliation.
- Scanner/runtime restoration no longer depends on a global reconciliation-complete flag.
- Historical-breach resolution remains an explicit authenticated operator action, not a startup side effect.

## Retired design

The following account-wide operation is no longer invoked:

- Startup-wide exchange positions/open-orders/history audit.
- Reconciliation on private-stream connect.
- Reconciliation on every ACCOUNT_UPDATE, ALGO_UPDATE or order event.
- Manual Control-tab trigger for the retired global audit.
- Global reconciliation-complete gates on runtime restoration and automatic-execution readiness.

The legacy REST reconciliation implementation is retained temporarily for rollback and historical test references, but its automatic triggers and public execution routes are disabled. The old POST endpoints return HTTP 410.

## API

- GET /api/demo/risk-ledger/recovery — authenticated local durable-ledger recovery state.
- GET /api/phase6-recovery/status — reports the global reconciliation subsystem as RETIRED and exposes reservation/kill-switch state.
- POST /api/phase6-demo/close-position — authenticated risk-reducing close of a durable OPEN protected position.
- POST /api/phase6-recovery/reconcile and POST /api/demo/risk-ledger/reconcile — retired; return HTTP 410.

## Safety boundaries

- An unresolved order remains isolated to its idempotency key and symbol; it must not be silently retried.
- Unverified symbol position, ambiguous submission outcome, missing fills or missing SL/TP confirmation still block the affected execution path.
- Persistent risk kill switches, account risk limits and the verified PostgreSQL ledger remain mandatory.
- A private-stream disconnect blocks automatic entries until the independent connectivity/risk state is safe again.
- No new entry is submitted by recovery code. Existing exchange-side protective orders remain responsible for closing their positions.
