# Binance USDⓈ-M Futures Live Environment

**Status:** Development branch only. Live execution is not certified, not armed, and not deployed.

## 1. Required operating model

- Keep one shared scanner, nine-layer decision engine, strategy configuration and risk policy.
- Select the Binance Futures environment only through backend operator configuration.
- Keep Demo and Live REST endpoints, public market-data feeds, private user streams, credentials, risk ledgers, audit trails and persistent kill switches isolated.
- Never send Live credentials to the frontend or commit them to GitHub.
- Do not enable withdrawals on the Live API key.
- Do not place a Live order until the router is certified, the read-only account preflight passes, private-stream reconciliation is complete, and the operator explicitly arms Live.
- Automatic execution defaults to enforcing both the single-position notional cap and total account-exposure cap. The two operator checkboxes persist explicit changes for autonomous execution; manual entries use separate per-order checkboxes and do not inherit those automatic settings.
- Initial Live manual-test defaults are 5 USDT margin and 1x leverage; the server-side Live leverage ceiling remains 5x.

## 2. Official endpoint pairs

| Environment | REST | Public WebSocket |
|---|---|---|
| Demo | `https://demo-fapi.binance.com` | `wss://demo-fstream.binance.com` |
| Live | `https://fapi.binance.com` | `wss://fstream.binance.com` |

The Live private user stream is restricted to `wss://fstream.binance.com/ws/{listenKey}`. Endpoint validation rejects mismatched Demo/Live pairs and unexpected hosts.

## 3. Server-side configuration

Configure secrets only in Render environment variables.

| Variable | Default | Purpose |
|---|---|---|
| `BINANCE_LIVE_API_KEY` | empty | Dedicated Live USDⓈ-M Futures key |
| `BINANCE_LIVE_API_SECRET` | empty | Live API secret |
| `BINANCE_LIVE_BASE_URL` | `https://fapi.binance.com` | Strictly validated Live REST host |
| `BINANCE_LIVE_EXECUTION_ENABLED` | `false` | Server-side request to permit new Live entries |
| `BINANCE_LIVE_ROUTER_CERTIFIED` | `false` | Independent code-certification gate |
| `BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED` | `false` | Explicit database trigger/function isolation certification after corrective migration and independent audit |

The Live client permits new market entries and leverage changes only when all three server flags are true. The schema-isolation flag must remain false until the corrective migration has been applied and the actual database has been independently re-audited. Live reconciliation, private-stream connection, app-managed close and other Live ledger writes are also blocked until that flag is true. After schema isolation is certified, protective-order placement, verified cancellation and reduce-only closes remain available as safety actions even when new entries are disarmed. A persistent Live kill switch and an explicit arm action are additional independent gates.

## 4. Database isolation verified read-only

The existing Supabase project already contains the Live isolation schema. No new migration was applied during this work.

| Actual database check | Observed |
|---|---:|
| Live risk-ledger tables | 10 |
| Live trade-audit table | 1 |
| Live risk functions | 11 |
| Live risk-table RLS | Enabled on all 10 |
| Live trade-audit RLS | Enabled |
| Anonymous/authenticated table access | No grants observed on checked Live tables |
| Service-role access | Present for required Live tables/functions |
| Live risk-ledger foreign keys | 8, all target Live-prefixed objects |
| Live reservations at inspection | 0 |
| Demo reservations at inspection | 75 |
| Live control-state row | 1, persistent halt active |

The Live control-state reason observed during inspection was `LIVE_NOT_ARMED`. If Live had previously been explicitly armed, startup performs a read-only account check, durable-ledger reconciliation and private-stream recovery. It preserves the prior armed state only if every recovery check succeeds; any uncertainty persists a Live-only halt. If Live was disarmed, startup does not auto-arm it. The `live_trade_audit.idempotency_key` has a unique constraint. Runtime access uses `PostgresRiskLedger(schema="public", object_prefix="live_")`, which prefixes both table and RPC paths.\n\n**Isolation audit correction:** the current database has three Live-table triggers still calling Demo trigger functions, and one Live function body contains an actual unqualified Demo table reference in its protective-order conflict target; a second function matched the text audit because a comment mentions the unqualified lifecycle function name. Therefore, despite the isolated tables, RLS and foreign keys, Live function/trigger isolation is **not certified**. The Live reservation table also retained the cloned `AUTONOMOUS_DEMO` column default despite its Live-only mode constraint. A corrective migration (`20261212070000_repair_live_risk_function_and_trigger_isolation.sql`) schema-qualifies unqualified function references for the empty function search path, recreates the three triggers against Live functions, sets the reservation default to `AUTONOMOUS_LIVE`, and raises exceptions if any isolation check fails. It has been added to the mainline integration branch but has **not** been applied to Supabase. The new `BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED` flag defaults false and independently blocks Live reconciliation, private-stream connection, ledger-mutating routes and all new order execution until the migration and read-only audit pass.

## 5. Backend integration

The current mainline integration branch contains:

- Separate Live environment configuration and a Live REST adapter.
- A private wrapper around the shared Binance client; API key/secret values are redacted from adapter attribute access.
- A Live-prefixed Postgres risk ledger and Live trade-audit writer.
- Separate Live risk engine and order-service instance.
- Environment-aware manual and autonomous execution coordinators.
- Live-specific runtime readiness blockers.
- Dynamic feeder/scanner switching between Demo and Live.
- A market-data cache reset before environment changes, preventing Demo order books/trades from contaminating Live decisions.
- An environment-switch guard requiring both accounts to have no open positions, no standard/Algo open orders and no active reservations. Persisted Live market-data selection is restored after restart only when the router is certified; the Live kill switch remains active until private-stream reconciliation and explicit arming.
- A read-only Live account preflight endpoint.
- An explicit Live reconcile/connect workflow. It reconciles first, then starts the private stream; it does not submit orders.
- Private order/account/Algo/account-configuration events trigger Live reservation reconciliation. The monitor reconciles on connect/reconnect and after relevant private events. Every Live entry rechecks one-way position mode; one-way mode is also required before private-stream reconciliation, arming and app-managed close. An account-mode change or stream disconnect persists a Live-only halt.
- Explicit Live arm/disarm endpoints. Arming requires the selected Live environment, all three server flags, certified router, successful read-only preflight, connected private stream, completed reconciliation, one-way mode, flat positions, no open orders and terminal reservations.
- A shared manual route and autonomous callback, both blocked until all Live gates pass. The frontend Control and Test Center use the selected environment, expose read-only preflight and gated connect/arm/disarm controls, and keep manual Live entries explicitly confirmed and capped at 5x. The approved Live/Positions layout from PR #171 is preserved; selected-environment positions and history are displayed, with app-managed protected-lot close actions enabled only after schema, preflight, stream and reconciliation gates pass.

## 6. Current safety state

| Gate | Current state |
|---|---|
| Live router certification | **Not certified** — runtime flag remains false |
| Server new-entry flag | Defaults false |
| Router certification environment flag | Defaults false |
| Live persistent kill switch | Active; `LIVE_NOT_ARMED` |
| Live credentials | Must be verified in Render; never enter them in chat |
| Read-only account preflight | Pending actual Live credentials |
| Private stream | Created only after explicit connect and successful reconciliation |
| Live account reconciliation | Pending actual account verification |
| Live manual/autonomous entry | Blocked |
| Live deployment | Not performed |
| Live order submission | None performed by this development |

The read-only preflight cannot verify API-key withdrawal permission. Confirm in Binance API-key settings that withdrawals are disabled.

## 7. Remaining certification gates

1. Run current-head backend compile/tests and frontend build; resolve every failure.
2. Verify the Live REST client against Binance Live using read-only account, position-mode, positions, standard open-orders and Algo open-orders calls.
3. Verify private listen-key creation, keepalive, reconnect, expiration and event dispatch.
4. Test restart recovery with active, partially filled, closed, cancelled and expired reservations.
5. Test duplicate, delayed and out-of-order order/fill events; ensure idempotent exit allocation and risk rebasing.
6. Verify actual Live protective SL/TP orders on Binance after a controlled, separately authorized test fill.
7. Verify emergency reduce-only close, protective-order failure handling, persistent halt behavior and recovery.
8. Complete independent Live/Demo ledger, credentials, market-data and kill-switch isolation tests.
9. Review certification evidence before changing the router certification flag or enabling Live deployment.

**No Live deployment, Live order, kill-switch reset, migration or credential change is authorized by this document.**
