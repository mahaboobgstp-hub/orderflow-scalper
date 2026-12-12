# Stage 4 — Execution and Order Lifecycle

## Objective

Reduce avoidable latency in the existing Binance Futures Demo execution coordinator without changing its order semantics, risk limits, reservation lifecycle, reconciliation guarantees, or protective-order requirements.

## Baseline audit findings

- Signed Binance REST requests created a new `httpx.AsyncClient` for every request.
- Public REST requests also created a new client for every request.
- Server-time synchronization and listen-key maintenance used additional short-lived clients.
- This prevented connection reuse across the sequential steps in one protected order lifecycle.
- Exchange metadata already has a 60-second cache; preserve it and avoid introducing a second source of stale exchange rules.
- Independent preflight reads already execute concurrently. Preserve that concurrency.
- PostgreSQL risk-ledger calls and post-fill verification must remain durable and authoritative.

## Implemented narrow optimisation

1. Reuse one lazily-created `httpx.AsyncClient` per Binance Demo client instance.
2. Enable bounded keep-alive pooling: 24 maximum connections, 12 keep-alive connections, 30-second keep-alive expiry.
3. Reuse the pool for signed requests, public requests, server-time synchronization, and user-data listen-key create/keepalive calls.
4. Retain the five-minute server-time offset cache and safe GET retry behaviour. Never retry POST/DELETE after ambiguous transport outcomes.
5. Close the pooled transport during FastAPI lifespan shutdown.
6. Add regression coverage proving signed and public calls reuse one transport and that shutdown closes it.

## Invariants — must not change

- Binance Futures Demo host allowlist only; live trading remains disabled.
- No retries of ambiguous order mutations.
- Durable idempotent reservation before the exchange submission boundary.
- Persist submission-started state before sending the entry request.
- Authoritative exchange order and fill verification.
- Atomic fill allocation and risk rebasing.
- Verify exchange position quantity before attaching protection.
- Both stop-loss and take-profit must be independently verified before reporting PROTECTED.
- Fail-closed handling for unknown order outcomes, risk-ledger failures, missing protection, and position mismatches.
- No database schema migration or risk-limit relaxation in this latency pass.

## Stage 4 development plan and gates

### S4-A — Transport reuse (implemented; CI pending)
- Shared asynchronous HTTP connection pool.
- Explicit application shutdown.
- Regression test for pool reuse and close.

### S4-B — Execution timing instrumentation (next)
Capture monotonic elapsed milliseconds for each execution boundary: preflight, reservation, leverage acknowledgement, entry submission, authoritative fill lookup, fill persistence/risk rebase, position verification, stop placement, take-profit placement, and final verification. Emit structured logs with symbol, mode, outcome, and request correlation ID. Do not log credentials or signed URLs.

### S4-C — Safe algorithmic reductions (after timing evidence)
- Reuse already-fetched validated exchange metadata and symbol filters.
- Remove duplicate local symbol/filter traversal where correctness can be preserved.
- Keep independent read-only calls concurrent.
- Move only proven blocking synchronous ledger calls off the event loop; preserve transaction ordering and failure semantics.
- Do not parallelise dependent state transitions or protective-order confirmation.

### S4-D — Regression and certification
- Full backend CI and all existing Phase 6.2–6.8 safety workflows pass.
- Dedicated Stage 4 latency regression workflow passes.
- Duplicate, reordered, timeout, ambiguous-submit, restart-recovery, partial-fill, exit-allocation, risk-rebase, and SL/TP verification tests pass.
- Compare before/after p50 and p95 timings from equivalent Demo test runs. No percentage improvement is claimed without measured evidence.

### S4-E — Controlled Demo runtime qualification
- Deploy only to an isolated Binance Demo service with automatic execution disabled for transport and timing validation.
- Capture stage-level timings under a small symbol set, then a controlled concurrency ramp.
- Only after read-only and failure-path gates pass, perform explicitly enabled Demo order lifecycle tests.
- No production deployment, live credentials, live orders, or database migration is authorised by this plan.
