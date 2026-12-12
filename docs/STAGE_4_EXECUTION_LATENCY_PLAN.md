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

### S4-E — Approved-region transport latency qualification (PASS)

The benchmark was run three independent times from an isolated Singapore Render free-tier service against Binance Futures Demo's public `/fapi/v1/time` endpoint. Each run used 12 fresh-client requests and 12 pooled-client requests; pooled measurements excluded one warm-up request.

| Run | Fresh client p50 | Fresh client p95* | Reused pool p50 | Reused pool p95* | Median change |
|---|---:|---:|---:|---:|---:|
| 1 | 221.62 ms | 416.33 ms | 71.00 ms | 73.16 ms | -67.96% |
| 2 | 219.56 ms | 521.62 ms | 72.99 ms | 74.22 ms | -66.76% |
| 3 | 217.14 ms | 415.33 ms | 72.16 ms | 72.95 ms | -66.77% |
| Median of runs | 219.56 ms | 416.33 ms | 72.16 ms | 73.16 ms | -67.13% |

*Each p95 is nearest-rank over 12 samples and therefore equals the slowest observation in that run. These are transport-only timings, not complete order-lifecycle timings.

- The pooled path reduced median public REST request latency by 67.13% versus a fresh HTTP client per request across the three runs.
- All requests were public and read-only. No API credentials, account endpoints, order endpoints, or order mutations were used; zero orders were submitted.
- The GitHub-hosted runner returned HTTP 451 due to region restrictions. The same benchmark was successfully run from Singapore; the CI workflow records the GitHub-hosted limitation as a skip, not a pass measurement.
- The temporary Singapore benchmark service was suspended immediately after collecting the three runs.
- Automatic execution remained disabled. No order lifecycle, reservation, risk, reconciliation, or protective-order behaviour was changed.

## Certification status

**Stage 4 latency-only certification: PASS — transport reuse and symbol-index regression.** Evidence consists of successful compilation, 6 HTTP pool/time-sync tests, 51 Stage 6.1 safety tests, and three independent approved-region Demo REST comparisons.

**Scope limitation:** this certifies the latency optimisation path, not end-to-end order placement or full order-lifecycle latency. No Demo orders were submitted; the existing execution safety lock and all risk/protection gates remain intact. Any later end-to-end order-lifecycle qualification is a separate stage and must not weaken those controls.
