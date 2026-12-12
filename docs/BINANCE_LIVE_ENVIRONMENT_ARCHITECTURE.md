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

Implemented in the feature branch:

- `binance_environment.py`: strict official endpoint validation, separate
  credentials and disabled-by-default execution flags.
- `binance_live_client.py`: a Live adapter reusing the shared REST/signing
  implementation, preserving the shared order-service exception contracts.
- `binance_user_data_monitor.py`: environment-specific private stream hosts;
  Demo defaults are preserved and Live uses its own listen-key stream.
- `PostgresRiskLedger`: explicit schema and safe object-prefix routing. Demo
  paths remain unprefixed; Live uses `live_`-prefixed tables and RPCs.
- Live database migrations create ten isolated Live risk tables and eleven
  Live functions, with their own foreign keys, triggers, kill switch, and
  cooldown state. No Demo reservation data is copied.
- The Live ledger starts halted with `LIVE_NOT_ARMED`. Live tables have RLS
  enabled and are accessible only to `service_role`; Live RPCs are similarly
  restricted.
- Backend startup initializes the Live ledger and, only when separate Live
  credentials are present, the Live order-service coordinator and private
  stream. A read-only environment readiness endpoint reports status without
  returning credentials.
- The shared market scanner and order-book feeder now accept only the exact
  Demo or Live public Futures endpoints. The feeder can restart the same
  subscriptions on an environment switch; it does not duplicate the scanner
  or decision engine.
- The autonomous runtime has environment-specific account snapshot providers,
  callbacks, risk-ledger readiness and independent Live readiness blockers.
  Its shared callback selects the Live or Demo service, risk engine, audit
  writer and execution-mode label from the selected environment.
- A shared manual execution coordinator is available at
  `POST /api/execution/manual`; the legacy
  `POST /api/demo/manual-execution` remains Demo-only. Live requests require
  explicit Live confirmation, the Live server flag, a connected Live private
  stream, completed reconciliation, a cleared Live kill switch and the
  certified router gate.
- Operator configuration now carries an explicit environment field and
  defaults/migrates to Demo. Attempts to select Live are rejected until the
  runtime reports the complete Live execution router certified.

Database verification confirmed all Live foreign keys point only to Live
tables, all Live functions reference only Live-prefixed risk objects, and Demo
reservation count remained unchanged. Transactional tests verified the Live
reservation/fill lifecycle without leaving test rows behind.

**Live order routing is not yet enabled.** The remaining work is the safe environment-switch preflight
(flat positions, no active orders or reservations in either environment),
full operator-config persistence/restart tests, Control Panel dropdown and
readiness display, explicit Live arming, account/permission preflight, and
end-to-end certification. Although the generic backend manual and autonomous
coordinators are now prepared, the router readiness flag deliberately remains
false until those final gates pass. Until then, Live orders are blocked and
Demo remains the only operational order route.
