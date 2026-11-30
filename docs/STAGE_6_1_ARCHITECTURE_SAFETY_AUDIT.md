# Stage 6.1 — Demo Trading Architecture & Safety Audit

**Scope:** Binance Futures Demo only. No live-money execution. Stage 6.2 must not begin until this gate is explicitly passed.

## Architecture reviewed
- Existing market-data pipeline and nine-layer decision engine remain upstream signal providers.
- Existing paper-trading engine is a separate simulator; /api/paper/* routes remain paper-only.
- Exchange demo execution is implemented separately in app/execution/binance_demo_client.py and app/execution/order_service.py.
- Demo execution is opt-in via DEMO_EXECUTION_ENABLED; configuration default is false.
- Demo credentials use BINANCE_DEMO_API_KEY and BINANCE_DEMO_API_SECRET.
- Demo default base URL is https://demo-fapi.binance.com.
- /api/demo/orders routes to DemoOrderService, not the paper engine.

## Findings

| ID | Finding | Risk | Required gate |
|---|---|---|---|
| S6.1-01 | Demo base URL is environment-overridable and not host-allowlisted in the client | Credentials/orders could be directed to an unintended host if misconfigured | Enforce HTTPS + strict Binance demo hostname allowlist; reject all other hosts |
| S6.1-02 | /api/demo/account and /api/demo/orders have no route-level control-token authentication in the reviewed route definitions | Unauthenticated account access or order attempts if execution is enabled | Require configured control token on all demo account/order endpoints |
| S6.1-03 | Demo service limits quantity, but no explicit notional/exposure/daily-loss/trade-count policy is enforced at this service boundary | Demo orders could exceed intended project risk budget | Implement server-side demo risk limits and fail-closed validation before order submission |
| S6.1-04 | Demo order entry currently has no protective stop/TP requirement at the execution boundary | Naked demo exposure | Require protective plan or explicitly tracked risk policy before Stage 6.7 integration |
| S6.1-05 | Duplicate/idempotency and restart reconciliation are not demonstrated for demo execution | Duplicate orders or inaccurate local state after timeouts/restarts | Idempotency and reconciliation/failure tests in later execution phases |

## Safety invariants for Stage 6
1. Binance only; Futures Demo only.
2. No live trading endpoints or live credentials.
3. Execution remains disabled by default and is not auto-enabled on deployment.
4. Server-side kill switch and hard limits must block every demo submission.
5. Authenticated operator-only access to account and order routes.
6. Validate symbol, side, quantity, exchange filters, notional, and risk before sending.
7. Fail closed on missing credentials, unexpected URL, stale/unavailable validation data, API errors, and persistence/reconciliation uncertainty.
8. Log each accepted/rejected attempt with correlation/idempotency ID without logging secrets.
9. Stage 6.2 signal-to-trade development must not call the exchange order API; integration stays isolated until its dedicated gate.
10. No progression to live execution is implied by Stage 6 certification.

## Verification performed
- Inspected execution client, order service, configuration, API route definitions, paper engine initialization and safety gates.
- Focused paper/risk/persistence/trade-management regression: **59 passed**.

## Decision
**NOT CERTIFIED — safety blockers remain.** Architecture separation is sufficient to continue hardening, but Stage 6.1 cannot pass until S6.1-01 through S6.1-04 are remediated and tested. S6.1-05 is tracked as an integration-phase gate for Stage 6.7/6.8.

## Next actions
- Add fail-closed demo-host validation.
- Add token protection to demo account and order routes.
- Add demo execution risk limits (notional, daily loss, order frequency, kill switch).
- Ensure demo order entry requires a protective plan.
- Add unit/API tests proving guardrails block unsafe requests and allow safe test cases.
