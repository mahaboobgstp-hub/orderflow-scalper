# Stage 4 — Execution Latency Only

## Objective

Reduce avoidable latency in the existing Binance Futures Demo execution path only. This stage does not redesign order lifecycle, risk, reservation, reconciliation, or protective-order behaviour.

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

## Stage 4 latency development and certification gates

### S4-A — Transport reuse (implemented; regression PASS)
- Shared asynchronous HTTP connection pool.
- Explicit application shutdown.
- Regression test for pool reuse and close.

### S4-B — Execution timing instrumentation (implemented; regression PASS)
- Structured monotonic timing logs for total order lifecycle, preflight stages, individual Binance REST calls, and synchronous risk-ledger operations.
- Request logs include HTTP method, endpoint path, status, and duration only; signed URLs, credentials, query parameters and order payloads are not logged.
- The logs will expose which network or ledger operation dominates p50/p95 latency during the Demo measurement run.

### S4-C — Safe lookup reduction (implemented; regression PASS)
- Build a symbol-to-exchangeInfo index once per 60-second metadata refresh, replacing repeated linear symbol scans with constant-time lookups.
- Reuse the same indexed metadata snapshot for quantity validation and protective-price tick lookup.
- Further changes will be selected only after timing evidence.
- Keep independent read-only calls concurrent.
- Move only proven blocking synchronous ledger calls off the event loop; preserve transaction ordering and failure semantics.
- Do not parallelise dependent state transitions or protective-order confirmation.

### S4-D — Regression evidence (PASS)
- Dedicated Stage 4 workflow: Python compile passed.
- HTTP transport reuse and server-time regression: 6 tests passed.
- Stage 6.1 execution safety regression: 51 tests passed.
- The workflow's first run completed successfully before the read-only benchmark was added.
- The latest benchmark attempt reached Binance Demo but received HTTP 451 from the GitHub-hosted runner. The benchmark now reports this as a regional restriction instead of disguising it as a latency result.

### S4-E — Runtime latency qualification (PENDING)
- Run the read-only p50/p95 comparison from an approved Singapore execution environment. The GitHub-hosted runner is region-restricted by Binance Demo.
- The temporary Singapore cron-runner attempt was rejected because Render does not offer the free plan for cron jobs; no paid service was created.
- Capture stage-level timings from the existing lifecycle instrumentation during an isolated Demo runtime.
- Compare equivalent before/after runs; no percentage improvement is claimed until real measurements exist.
- Keep automatic order execution disabled during transport qualification. Do not bypass the existing execution lock or weaken risk/protection checks.
- No production deployment, live credentials, live orders, or database migration is authorised by this latency stage.

## Certification status

**Implementation and regression: PASS. Overall Stage 4 latency certification: PENDING.** The remaining gate is an approved-region Demo p50/p95 measurement. The order lifecycle and its safety controls remain unchanged.
