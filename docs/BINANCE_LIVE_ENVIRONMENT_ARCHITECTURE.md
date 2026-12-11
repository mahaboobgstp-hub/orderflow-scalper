# Binance Futures Demo / Live Environment Architecture

## Decision

OrderFlow Scalper will use one shared strategy and trading application with two
explicitly isolated Binance USDⓈ-M Futures execution environments:

- `BINANCE_FUTURES_DEMO`
- `BINANCE_FUTURES_LIVE`

The nine-layer decision engine, scanner, filters, sizing logic, risk rules,
order lifecycle coordinator, reservation/reconciliation algorithms and UI
remain shared. Only the exchange adapter, credentials, account snapshots,
private user stream, execution gates and durable execution records are
environment-specific.

## Render constraint

Do not create a third Render service/environment and do not delete or repurpose
`orderflow-scalper-stage2-test`. Keep the existing production service and Stage
2 service. Both Demo and Live configurations will be hosted by the existing
production backend service, selected by a persisted operator preference and
validated by a backend-owned environment router.

Stage 2 remains the isolated regression environment. It must not be used as a
Live trading environment.

## Mandatory isolation boundaries

1. Live and Demo credentials are separate; no fallback from one to the other.
2. API endpoints are fixed to the official Demo and Live USDⓈ-M Futures hosts.
3. Each environment has its own private user-data stream and client instance.
4. Every order, fill, position, protection, reservation and audit record is
   tagged with its execution environment.
5. Live risk state and reservations must be isolated from Demo risk state.
   The Live ledger must not read, mutate, reconcile or clear Demo reservations,
   kill switches, cooldowns or historical incidents.
6. Changing the selected environment is rejected while the currently selected
   environment has unresolved reservations, open positions, or active orders.
7. The backend is authoritative. A frontend dropdown cannot select an
   execution destination by itself.
8. Live order execution remains disabled unless a separate server-side
   `BINANCE_LIVE_EXECUTION_ENABLED=true` flag, valid Live credentials,
   successful read-only account/position/order preflight, and an explicit
   operator Live arming action are all present.
9. Missing credentials, connectivity, account permissions, database state,
   reconciliation or protective-order verification fail closed. Never silently
   fall back to Demo, Paper or Live.
10. Existing Demo routes, defaults, behavior and credentials remain unchanged
    throughout the rollout.

## Render configuration

The existing production Render service will eventually hold both sets of
secrets as separate environment variables:

- Demo: `BINANCE_DEMO_API_KEY`, `BINANCE_DEMO_API_SECRET`,
  `BINANCE_DEMO_BASE_URL`, `DEMO_EXECUTION_ENABLED`
- Live: `BINANCE_LIVE_API_KEY`, `BINANCE_LIVE_API_SECRET`,
  `BINANCE_LIVE_BASE_URL`, `BINANCE_LIVE_EXECUTION_ENABLED`

The Live execution flag must remain false until all code, tests, account
eligibility, connectivity and operational safeguards are certified. Never put
credentials in source control, frontend bundles, database operator config,
logs, or API responses.

## Durable data

Do not reuse the Demo singleton kill switch or Demo reservation namespace for
Live. Before enabling Live, add an environment-aware risk ledger with separate
risk-control state, reservations, protective-order records, breach history,
cooldowns and reconciliation state. Prefer a dedicated schema or a proven
environment-keyed RPC/table design with database constraints preventing
cross-environment allocation. Migration and rollback must preserve all existing
Demo rows and grants.

## Delivery sequence

1. Environment config and strict endpoint/credential isolation.
2. Shared client abstraction with a backward-compatible Demo adapter and a
   separately instantiated Live adapter.
3. Separate environment-scoped durable risk ledgers and migrations.
4. Backend environment router for manual and autonomous execution.
5. Independent private streams, startup recovery and reconciliation.
6. Control-panel selector, readiness status and explicit Live arming.
7. Unit, integration, migration, isolation, failure-recovery and Stage 2 tests.
8. Read-only Live connectivity and account eligibility checks.
9. Controlled operational certification. No production deployment or real
   order submission before all gates pass.

## Current implementation checkpoint

The first implementation slices add `binance_environment.py` for strict
configuration resolution and `binance_live_client.py` as a Live adapter that
reuses the existing shared REST implementation while injecting only the
validated Live endpoint and Live credentials. Unit tests cover endpoint and
credential isolation. Neither component is wired into order placement yet.
Live order routing remains unavailable until the durable ledger, backend
routing, private stream, control panel and certification stages are complete.
