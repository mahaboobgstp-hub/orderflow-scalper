# Binance Futures Live go-live checklist

This checklist is the release gate for the Binance Futures Live integration. Demo remains the reference environment and must continue to work independently.

## Current safety state

- Live execution is disabled by default.
- The Live persistent kill switch is active with reason `LIVE_NOT_ARMED`.
- The connected Supabase project has 10 Live risk-ledger tables and one Live audit table; all 11 have RLS enabled.
- At the latest read-only audit, Live reservations and Live trade-audit rows were both zero; Demo reservations were 75.
- Three Live-table triggers still target Demo trigger functions, the Live reservation execution-mode default is `AUTONOMOUS_DEMO`, and the corrective migration has not been applied.
- Live API key and secret variable names are present in Render. Their values are never logged or displayed.
- The current Render service is on the Free plan. Its observed 24-hour peak was approximately 495 MiB of a 512 MiB memory limit and CPU reached the reported 0.15 limit. It is not suitable for continuous production Live trading.

## Three independent server-side gates

All three must be true before Live order entry can be enabled:

1. `BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED` — set true only after the corrective migration is applied and the actual production database passes the independent post-migration audit.
2. `BINANCE_LIVE_ROUTER_CERTIFIED` — set true only after code, CI and runtime router certification pass.
3. `BINANCE_LIVE_EXECUTION_ENABLED` — keep false until the user explicitly authorizes real-money execution.

All default to false. Do not use the flags as substitutes for the evidence described below.

## Release sequence

### Gate 1 — Code and CI

- [ ] PR #172 is reviewed against current `main`.
- [ ] All current-head GitHub Actions workflows pass.
- [ ] Backend tests, infrastructure checks and frontend build pass.
- [ ] Demo isolation and Stage 2 / Stage 6.1 regression workflows pass.
- [ ] No new changes regress the approved Live/Positions layout from PR #171.

### Gate 2 — Isolated database migration rehearsal

- [ ] Create a temporary isolated Supabase branch after explicit cost approval.
- [ ] Apply `20261212070000_repair_live_risk_function_and_trigger_isolation.sql` to that branch.
- [ ] Confirm all three Live triggers call Live functions.
- [ ] Confirm Live function bodies contain no unqualified Demo table references.
- [ ] Confirm `live_execution_risk_reservations.execution_mode` defaults to `AUTONOMOUS_LIVE`.
- [ ] Confirm all Live tables retain RLS and service-role-only grants.
- [ ] Confirm Live foreign keys target Live tables.
- [ ] Confirm Demo ledger rows and functions remain unchanged.
- [ ] Delete the temporary branch after validation.

### Gate 3 — Production database repair

- [ ] Obtain explicit user approval before applying the corrective migration to production Supabase.
- [ ] Apply the migration once.
- [ ] Repeat the full read-only trigger, function, default, RLS, grants and foreign-key audit.
- [ ] Confirm Demo reservation count and Demo ledger state are unchanged.
- [ ] Only after the post-migration audit passes, set `BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED=true`.

### Gate 4 — Runtime readiness without order entry

- [ ] Deploy the reviewed code while `BINANCE_LIVE_EXECUTION_ENABLED=false`.
- [ ] Run the read-only Live account preflight.
- [ ] Confirm account can trade, wallet balance is valid and position mode is ONE_WAY.
- [ ] Confirm no unexpected open positions, standard orders, Algo orders or active reservations.
- [ ] Select Live only after schema isolation is certified.
- [ ] Connect the private user stream and complete authoritative reconciliation.
- [ ] Test stream disconnect/reconnect and backend restart recovery. Private-stream and ledger recovery may run with the Live entry flag disabled or the persistent kill switch active so existing positions remain observable and reconcilable; recovery must preserve the existing halt state and never authorize new entries.
- [ ] Verify an unexpired Live autonomous session resumes only when its saved mode is Live, autonomous execution remains enabled, the Live kill switch was previously clear, and account preflight, private stream, ledger reconciliation, schema certification, router certification and the Live entry flag all pass.
- [ ] Verify an expired, disarmed, mismatched-environment or incompletely recovered Live session stays stopped and cannot submit entries.
- [ ] Confirm no order is submitted during read-only readiness and recovery checks.
- [ ] Set `BINANCE_LIVE_ROUTER_CERTIFIED=true` only after code and runtime evidence pass.

### Gate 5 — Real-money execution authorization

- [ ] Obtain separate explicit user authorization to enable real-money Live orders.
- [ ] Confirm the Render service is on an always-on paid plan with sufficient CPU and RAM. Based on current metrics, 1 CPU / 2 GB RAM is the recommended starting tier; do not use the 512 MiB tier.
- [ ] Set `BINANCE_LIVE_EXECUTION_ENABLED=true` only after all previous gates pass.
- [ ] Confirm the Live persistent kill switch is active before operator arming.
- [ ] Arm Live only when the account is flat, has no open standard/Algo orders, has no active reservations, and preflight/reconciliation are complete.

### Gate 6 — Controlled manual Live test

- [ ] Use the conservative UI default of 5 USDT margin and 1x leverage.
- [ ] Confirm the order is explicitly marked as a real-money Live action.
- [ ] Verify actual Binance fill, position quantity, entry price and leverage.
- [ ] Verify both Stop Loss and Take Profit Algo orders exist at Binance and match the fill-derived trigger prices and quantities.
- [ ] Verify the app's Live reservation and audit rows.
- [ ] Close using the verified reduce-only path.
- [ ] Confirm Binance is flat, sibling protections are terminal, reservation is CLOSED and risk is rebased.
- [ ] Repeat duplicate, delayed, partial and reordered event checks where safe.
- [ ] Confirm no Demo ledger rows or state changed.

### Gate 7 — Autonomous Live test

- [ ] Keep the single-position notional and total-exposure limits enabled; they default to true.
- [ ] Confirm Live leverage is capped at 5x regardless of the shared Demo configuration.
- [ ] Start with a separately authorized small controlled session.
- [ ] Verify scanner-to-signal-to-risk-to-order routing uses the shared strategy engine and isolated Live risk engine.
- [ ] Verify every fill receives independently verified SL/TP protection.
- [ ] Verify disconnects, incomplete reconciliation, exposure breaches and restart uncertainty persist a Live-only halt.
- [ ] Verify at least 10 consecutive full-universe scan cycles have stable duration, no progressive slowdown or growing queue backlog, and complete within the configured scan interval or an explicitly approved target.
- [ ] Confirm the always-on Render instance has sustained CPU and memory headroom under the full 526+ symbol workload; do not certify Live on the current 512 MiB Free instance.
- [ ] Review the first session's ledger, exchange orders, fills, realized/unrealized P&L and reconciliation evidence before increasing exposure.

## Non-negotiable boundaries

- Never enable Live because a UI selector or status card says Live is available.
- Never set the schema certification flag before the production migration and post-migration audit pass.
- Never bypass Binance geographic, account or API restrictions.
- Never weaken Demo protections to make Live work.
- Never treat historical Algo-order records as proof that active protection exists.
- Never enable withdrawals on the trading API key.
- Never run real-money order tests without explicit authorization.
