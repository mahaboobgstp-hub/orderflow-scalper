# Standalone Momentum Survival Engine

## Ownership and deployment boundary

Momentum Survival is a standalone research subsystem. It is not a Stage 2, Stage 3, or Stage 4 component and does not alter their schedules, candidate eligibility, risk sizing, order submission, or protective-order lifecycle.

The research worker has its own FastAPI entrypoint at `app.momentum_survival_worker:app`. Run exactly one worker instance: startup marks any previously PENDING origins INCOMPLETE_GAP because their in-memory forward paths cannot survive a process restart; multiple concurrent worker replicas would invalidate each other's pending samples. It owns a separate Binance USD-M Futures Demo public market-data feeder, its own bounded research worker, estimator, and persistence queue. Deploy it as a separate Render private service with its own CPU and memory allocation. Do not run its sampling loop inside the latency-sensitive trading API process.

The intended isolated deployment has the trading API expose authenticated read-only assessment routes and proxy them to a private worker. A separately provisioned private worker is not available under the current no-additional-cost constraint. The interim free-service implementation therefore retains a small inline shadow worker in the trading API process. Its queue is hard-capped at 256 events; high-frequency observe/predict events are shed once the queue reaches 75% occupancy, reserving the remaining capacity for candidate and Stage 4 outcome audit events. Research dispatch yields after each item and inference is routed through a dedicated single-thread executor rather than the shared default executor. This bounds research thread fan-out but does not provide CPU/RAM isolation and is NOT production resource certification. Trading execution must never wait for or depend on research work.

## Independent market universe

At worker startup, Binance exchange metadata is used to discover all currently trading USDT-quoted perpetual contracts. The worker subscribes independently, up to its explicit 800-symbol research cap. This cap applies only to the research worker; it does not reduce or modify the trading API's feeder, scanner, or execution universe.

## Load and failure containment

- Market callbacks perform only validation, bounded book coalescing, and one-second trade aggregation. They never await model inference or database operations.
- At most one pending book snapshot and one queue token are retained per symbol. New snapshots replace older pending snapshots.
- Research sampling is no faster than once per symbol every two seconds by default.
- One research worker and a one-permit compute semaphore prevent parallel inference fan-out.
- Pending forward paths are capped at 40 per symbol; completed in-memory samples are capped at 50 per symbol. Price history and trade history use fixed-size rings (80 prices and 10 one-second aggregate-trade buckets per symbol by default).
- Database persistence uses a separate single worker and a bounded queue (256 records by default). A slow database can cause research records to be counted as dropped; it cannot backpressure market callbacks or order execution.
- Historical sample hydration runs asynchronously after worker startup and shares the bounded compute permit.
- On restart, previously pending origins are marked INCOMPLETE_GAP before completed history is loaded; they are never falsely completed from missing in-memory paths.
- Stale or delayed observations are discarded. A research worker exception is recorded and cannot activate a trading kill switch.
- In the separately provisioned architecture, the trading API has no local research worker and its proxy has a short timeout. In the no-additional-cost interim mode, the inline shadow worker uses a bounded queue and drops research events under pressure; this mode still shares process CPU/RAM and requires production soak evidence before certification.
- The research worker has no authority to submit, cancel, or modify orders. It is permanently SHADOW_ONLY in this build; execution_authorized is always false.

These controls bound research-owned queues and histories. Separate Render instances provide the critical CPU/RAM isolation boundary. Production worker sizing and soak tests are still required; no absolute CPU or RSS guarantee is claimed from unit tests alone.

## Observation and labels

For each admitted synchronized book sample, the service derives mid-price, spread percentage, top-20-level notional bid/ask imbalance, short-window price movement and path efficiency, and signed public-trade delta ratio over the recent five-second window.

Directional research origins require price movement, book imbalance, and trade delta agreement, are capped at one per symbol every 30 seconds, and are globally capped at one origin every five seconds (at most 17,280 origins/day). Forward paths are labelled at 5, 10, 15, 20, 30, and 60 seconds. Completed samples retain a compact sampled mid-price path so the estimator can calculate caller-specified TP-before-SL, stop, and expiry outcomes at each horizon. Feed gaps are excluded from complete labels. Unlabelled in-memory paths are lost on worker restart; durable raw-tick archiving remains future work.

## Shared manual and automatic assessment contract

Both manual and automatic clients use the same authenticated trading-API routes:

- GET /api/momentum-survival/status
- POST /api/momentum-survival/assess with JSON body containing symbol=BTCUSDT and side=BUY.

The trading API authenticates the operator with its existing control token, then proxies to the private worker using a separate worker token. The assessment returns the same prediction and freshness diagnostics regardless of caller. It never places an order and never returns execution authorization. Missing or stale data fails closed. WARMING_UP and RESEARCH_READY are research statuses, not trading permission.

The manual Test tab can request an assessment using its configured TP and SL percentages. The same API accepts TP/SL and optional round-trip fee, slippage, and funding-cost inputs for an automatic consumer. It reports TP-before-SL probability, stop probability, expiry probability, expected gross price return, and expected net price return only when all cost inputs are supplied. No manual or automatic order is blocked or authorized by this build. The API is an advisory research interface until promotion gates pass.

## Deployment configuration

The private worker needs the existing backend database environment configuration plus a `MOMENTUM_SURVIVAL_WORKER_TOKEN` of at least 32 characters. The trading API needs the private worker's internal URL as `MOMENTUM_SURVIVAL_WORKER_URL` and the same token as `MOMENTUM_SURVIVAL_WORKER_TOKEN`. Do not expose the worker publicly. The worker service must be provisioned separately; do not colocate it with the order-routing API. Use the existing Dockerfile with the private service's Docker command set to `uvicorn app.momentum_survival_worker:app --host 0.0.0.0 --port ${PORT} --proxy-headers`; its `/health` route is compatible with the image health check.

## Certification gates

- For the no-additional-cost interim mode, pass sustained resource/latency soak tests on the actual free Render instance without delaying Stage 3/4. A separately provisioned worker remains the stronger isolation architecture but is not assumed or required for this interim path.
- Durable replayable raw market-microstructure history.
- Validate TP-before-SL barrier outcomes against exchange-tick replay; current labels use sampled mid-price points and may miss intrainterval touches.
- Supply verified exchange fee, slippage, and funding inputs for transaction-cost-adjusted expected value.
- Fee, spread, slippage, funding and execution-latency-adjusted expected value.
- Leakage-safe chronological walk-forward evaluation and probability calibration.
- Resource soak tests at the intended research symbol count on the actual worker instance, including CPU, RSS, queue depth, dropped research events, database latency, and trading API latency impact.
- Regression tests proving research shutdown, queue saturation, persistence outage, worker restart, and estimator failure do not halt manual or automatic execution.
- Explicit manual and automatic consumer presentation/integration before any forecast can influence execution.

RESEARCH_READY means only that a sample threshold is met. It is not proof of calibration, profitability, or execution fitness.
