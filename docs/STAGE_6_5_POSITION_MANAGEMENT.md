# Stage 6.5 — Simulated Position Management

**Status:** Implemented; focused CI, full regression and deployed runtime verification pending.  
**Mode:** PAPER_ONLY. Position state is simulated and does not submit, modify or close exchange orders.

## Purpose

Manage simulated open positions from Stage 6.3 fills and Stage 6.4 protection plans, including favorable-extreme tracking, break-even protection, trailing stops, retracement alerts and partial exits.

## Implementation

- Opens a simulated position only from a valid Stage 6.3 fill and matching Stage 6.4 stop/TP plan.
- Tracks original, remaining and closed quantity, entry fee, realized net P&L, best/worst prices and lifecycle status.
- Long/short favorable-extreme tracking is directionally correct.
- Break-even activation tightens the protective stop with a configurable offset.
- Trailing stop activates after a favorable move and only tightens; it never loosens existing protection.
- Retracement from the best favorable extreme is measured and emits an alert when threshold is crossed.
- Partial exits allocate entry fees proportionally and account for exit fees and realized P&L.
- Duplicate exit IDs are idempotent; conflicting ID reuse and over-closing are rejected.
- PostgreSQL-backed snapshots persist every open, mark, trailing-stop and partial/full-exit mutation.
- Startup reloads the latest position per symbol from the service-role-only Supabase table.
- Failed durable writes roll back the in-memory mutation and reject the update.
- Snapshot/restore validates PAPER_ONLY state and preserves open/closed position state.

## API

- GET /api/position-management/status (includes durable-storage readiness)
- POST /api/position-management/open
- POST /api/position-management/mark
- POST /api/position-management/partial-exit

## Safety boundary

The manager has no exchange client or order-service dependency. Every operation remains PAPER_ONLY with exchange_order_submission=false, paper_order_submission=false and live_execution_enabled=false. It does not autonomously execute protective exits; Stage 6.4 evaluates exit triggers.

## Tests

- Entry/protection matching and invalid entry rejection.
- Long/short break-even and trailing-stop monotonicity.
- Retracement alerts.
- Fresh synchronized quote requirement.
- Partial-exit fee allocation, idempotency and over-close rejection.
- Full position closure and snapshot/restore.

## Acceptance gate

Stage 6.5 passes only after focused tests, full backend regression, CI and deployed runtime state-transition smoke all pass.
