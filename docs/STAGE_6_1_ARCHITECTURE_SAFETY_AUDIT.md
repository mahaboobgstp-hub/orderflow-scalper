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


## Remediation update (2026-11-30)

### Implemented safety changes
- Demo API base URL now accepts only HTTPS `demo-fapi.binance.com`, rejecting HTTP, other hosts, suffix spoofing, credentials, custom ports, paths, query strings, and fragments.
- `/api/demo/account` and `/api/demo/orders` now require the existing control-token authentication helper.
- Demo order route checks the risk-engine emergency kill switch and returns 423 when active.
- Demo order service now fail-closes with an explicit safety lock. No demo order can be sent until risk limits, protective-order placement, and reconciliation are implemented and verified.
- Added `backend/tests/test_stage6_1_safety.py` covering unsafe URL rejection, exact-host acceptance, execution lock, and unauthenticated route rejection.

### Current gate decision
The security hardening code is committed to `stage6-1-safety-audit`. The demo order path is deliberately non-executable, which prevents exposure while remaining safety work is incomplete. However, the Stage 6.1 test suite **has not been executed**: the Vercel sandbox became unavailable/forbidden during the test rerun. Therefore certification is **PENDING VERIFICATION**, not passed. Next step is to run the new tests and focused regressions in an available CI runner; then inspect failures and remediate before final gate.

### Commits
- Host allowlist: `9051c2cc0260fb85a6b87ee0ed78e2b83e1609b4`
- Fail-closed order service: `b4348dc03f2a2b05b14d041bdc6499de51f449ae`
- API auth and kill switch: `4bc1396ac80c887167ec23de79419f62a5c862e6`
- Guardrail tests: `78477b7533bfddf8b37c2e48bb810faf64d03a51`


## Development continuation — durable risk ledger and execution lock

### Implemented on the Stage 6.1 branch
- Added `backend/app/execution/risk_ledger.py` — SQLite ledger using `BEGIN IMMEDIATE` for serialized reservation decisions.
- Persisted kill-switch state; ledger initializes in the halted state.
- Atomic reservations for notional and stop-risk budgets, daily trade-count, daily realized-loss, max positions, leverage and per-trade risk checks.
- Idempotent reservation keys; payload mismatches are rejected.
- Reservation lifecycle: RESERVED → SUBMITTED → UNKNOWN / PARTIAL / OPEN → RELEASED / CLOSED.
- Unknown order outcomes retain reserved capacity; no timeout-based release.
- Partial-fill event IDs are idempotent; cumulative fills cannot exceed reserved quantity.
- Confirmed cancellation of partially filled orders converts the filled quantity to an open position and releases only the unfilled remainder.
- Durable demo ledger status, authenticated emergency activation, and guarded reset endpoints added to the API.
- Demo order route checks the persistent ledger kill switch. Demo order service remains hard-locked and cannot submit orders.

### CI evidence
- At checkpoint `2d332559`: Backend suite **556 passed / 15 subtests passed**; focused Layer 1 **16 passed / 5 subtests**.
- Infrastructure/contracts suite **556 passed / 15 subtests passed**.
- Docker image build **passed**.
- CI initially caught SQLite schema/connection defects and a stale test assertion; fixes were committed and the follow-up CI on the corrected checkpoint passed.

### Remaining Stage 6.1 blockers
1. Exact latest-head CI after the partial-fill additions and API integration must remain green.
2. Durable host-volume persistence for `ORDERFLOW_RISK_DB` is not verified; default local/container path is not proof of survival after instance replacement.
3. Ledger policy is not yet wired into a demo order submission path. Execution remains intentionally locked.
4. No authoritative exchange account-equity/position reconciliation is integrated into reservation policy.
5. Protective stop / take-profit placement, confirmation, replacement, and failure handling are not implemented in the demo execution client.
6. Full exchange order-state reconciliation after timeouts/restarts and terminal cancellation/rejection remains unimplemented.
7. No sustained demo-runtime operational evidence is available; deployment/runtime inspection is still a separate gate.

**Decision remains NOT CERTIFIED.** No Stage 6.2 progression, deployment, or order execution is authorized by this work.


### Follow-up — unknown-order reconciliation ledger
- Added `resolve_unknown` for an UNKNOWN reservation, requiring an exchange terminal state (`CANCELED`, `REJECTED`, `EXPIRED`, or `FILLED`) and matching order ID.
- Reconciliation is idempotent by reconciliation ID and rejects conflicting reuse.
- Reconciled zero-fill terminal orders release reservation capacity.
- Reconciled partial fills convert to OPEN positions and retain only filled notional/risk.
- Reconciliation rejects quantity over reserved size or attempts to discard locally known fills.
- Tests cover zero-fill cancellation, partial-fill cancellation, duplicate reconciliation, conflicting IDs/statuses, and nonterminal rejection.

### Latest completed CI checkpoint — `ccdf8b43`
- Backend Compile & Test: **559 passed / 15 subtests passed**.
- Infrastructure contract suite: **563 passed / 15 subtests passed**.
- Docker build completed successfully.
- CI results are for the branch's latest reconciliation implementation, not deployment/runtime certification.


### Risk accounting hardening — checkpoint `19b3cd5d`
- Reservations now derive notional from `quantity × entry price` and stop risk from entry/stop distance plus fee estimate; callers cannot submit their own notional/risk values to the reservation method.
- Persist each reservation's account-equity basis and risk-limit cash thresholds.
- Actual fill risk is recomputed from fill notional/quantity, protective stop, and stored fee rate.
- Partial fills preserve the unfilled remainder as reserved exposure; summary totals use filled amount plus the remaining reservation.
- Overfills and fills crossing the protective stop are recorded as actual exposure instead of discarded, and trigger the persistent kill switch.
- Exchange reconciliation can likewise record overfills and risk breaches rather than undercount exposure.
- Daily realized-loss and daily-loss-plus-open-risk limits trigger a persistent halt after trade close; consecutive-loss limit also activates the halt.
- Unknown exchange order outcomes immediately activate the global kill switch and retain reservations until terminal reconciliation.
- Operator status reports active risk-breach details.

### Latest validation checkpoint
- Backend tests: **574 passed / 15 subtests passed**.
- Infrastructure contract suite: **574 passed / 15 subtests passed**.
- Docker image build: **passed**.


### Demo execution client safety primitives
- Added order lookup by exchange ID or client ID.
- Added open-orders and position-risk queries.
- Added cancellation by exchange ID or client ID, with exact-one-reference validation.
- Added client-order-ID validation and optional idempotency ID for market entry requests.
- Added stop-market and take-profit-market close-position order primitives with mark-price triggers.
- Protective orders validate entry/trigger direction, position side, opposite closing side, and require one-way mode; hedge mode is rejected.
- Added close-position market order primitive for emergency flattening in one-way mode.
- Signed/public HTTP timeout and network errors are wrapped; signed request timeout is explicitly classified as an unknown exchange order outcome requiring reconciliation.

### Latest client-primitive CI checkpoint
- Backend tests: **582 passed / 15 subtests passed**.
- Infrastructure/contract suite: **582 passed / 15 subtests passed**.
- Docker image build: **passed**.
- Client primitives are unit-tested with mocked exchange responses only; no real Binance Demo order has been placed.


### Service-boundary risk lifecycle integration — checkpoint `aea10acd`
- `DemoOrderService` now receives the same persistent risk ledger instance used by the API.
- Added service-level atomic risk reservation and lifecycle wrappers for submit acknowledgement, unknown outcome, fills, confirmed release, terminal reconciliation, and confirmed close/P&L.
- Storage failures at the service risk boundary are translated to fail-closed order rejection.
- The order-submission method was simplified to a hard lock; unreachable order-submission code was removed so configuration cannot bypass the lock.
- Tests prove service-level reservation, kill-switch rejection, lifecycle transitions, unknown-outcome reconciliation, shared-ledger wiring, storage failure handling, and unconditional execution lock.

### Client order-id persistence
- Risk reservations now persist the exchange client-order ID as a unique, validated identifier.
- Unknown orders can be reconciled by the known client ID even when the exchange order ID was never returned.
- If an exchange order ID was already known, client-ID reconciliation preserves it rather than erasing it.

### CI checkpoint `aea10acd`
- Backend compile/tests: **593 passed / 15 subtests passed**.
- Infrastructure/contracts: **593 passed / 15 subtests passed**.
- Docker image build: **passed**.


### Protective-order ledger and schema guard — checkpoint `d1c708ee`
- Added durable per-position protective-order records for STOP_LOSS and TAKE_PROFIT with unique client IDs and exchange IDs.
- Protection states: PLANNED, SUBMITTED, CONFIRMED, UNKNOWN, CANCELED, FAILED, TRIGGERED.
- Stop-loss must match the risk reservation stop; TP must be on the favorable side; protection side must close the position.
- Both stop and TP must be exchange-confirmed before status marks a position fully protected.
- Invalid protection plans, duplicate client IDs, unknown protective orders, failed protective orders, cancellation while a position is open, and triggered protective orders activate the persistent kill switch.
- Protective orders can be reconciled by client ID when exchange order ID is unavailable.
- Ledger status exposes protected/unprotected position coverage.
- Position close accounting is blocked while resting/unknown protective orders remain active, preventing orphan close orders.
- Schema version 3 is recorded. Existing incompatible risk-ledger schemas fail closed, activate a migration-required halt, and preserve existing records rather than silently using incompatible columns.
- Render persistent-disk path is documented in `backend/.env.example` as `/var/data/orderflow-risk.sqlite3`; actual disk configuration is still unverified.

### Latest full CI checkpoint — `d1c708ee`
- Backend: **606 passed / 15 subtests passed**.
- Infrastructure/contracts: **606 passed / 15 subtests passed**.
- Docker image build: **passed**.
- One Starlette/httpx deprecation warning remains; it is non-failing and not suppressed.
