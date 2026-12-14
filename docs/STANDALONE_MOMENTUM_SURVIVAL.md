# Standalone Momentum Survival Engine

## Ownership and isolation

Momentum Survival is a standalone, read-only research subsystem. It is started and stopped by the FastAPI application lifecycle. It is not a Stage 2, Stage 3, or Stage 4 component and does not alter their schedules, candidate eligibility, risk sizing, order submission, or protective-order lifecycle.

The service receives synchronized Binance USD-M Futures Demo books and public aggregate trades through callbacks from the existing market-data feeder. The feeder transport and its symbol subscription universe are shared; the research worker, bounded buffers, feature history, estimator, persistence worker, and assessment API are separate. A future independent research subscription policy must not reduce the trading scanner's universe.

## Load and failure containment

- Book callbacks perform only validation and bounded in-memory coalescing. They never await research, model inference, or database operations.
- At most one pending book snapshot and one queue token are retained per symbol. New snapshots replace older pending snapshots.
- The admitted research universe is capped at 800 symbols; excess symbols are counted and skipped only by research. The trading feeder and scanner are not capped by this research setting.
- The research worker samples each symbol no faster than once every two seconds by default. This is a research sampling cadence, not a trading scan cadence.
- One research worker and a one-permit compute semaphore prevent parallel inference fan-out.
- Pending forward paths are capped at 40 per symbol; completed in-memory samples are capped at 50 per symbol. Price history and trade history use fixed-size rings (80 prices and 300 trades per symbol by default).
- Database persistence uses a separate single worker and a bounded queue (256 records by default). A slow database can cause research records to be counted as dropped; it cannot backpressure market callbacks or order execution.
- Historical sample hydration runs asynchronously after application startup and shares the bounded compute permit. It cannot hold up service startup.
- Stale or delayed observations are discarded. A research worker exception is recorded and cannot activate a trading kill switch.
- The service has no authority to submit, cancel, or modify orders. It is permanently SHADOW_ONLY in this build; execution_authorized is always false.

These controls bound research-owned queues and in-memory histories. They do not claim an absolute CPU or RSS guarantee for the entire Render process; production resource telemetry and soak tests are required before promotion.

## Observation and labels

For each admitted synchronized book sample, the service derives mid-price, spread percentage, top-20-level notional bid/ask imbalance, short-window price movement and path efficiency, and signed public-trade delta ratio over the recent five-second window.

Directional research origins are sampled no more than once per symbol every five seconds when price movement, book imbalance, and trade delta agree. Forward paths are labelled at 5, 10, 15, 20, 30, and 60 seconds. Feed gaps are excluded from complete labels. Unlabelled in-memory paths are lost on process restart; durable raw-tick archiving remains future work.

## Shared manual and automatic assessment contract

Both manual and automatic clients use the same authenticated read-only API:

- GET /api/momentum-survival/status
- POST /api/momentum-survival/assess with JSON body containing symbol=BTCUSDT and side=BUY.

Both require the existing X-Control-Token authentication header. The assessment returns the same prediction and freshness diagnostics regardless of caller. It never places an order and never returns execution authorization. Missing or stale data fails closed. WARMING_UP and RESEARCH_READY are research statuses, not trading permission.

No manual or automatic order is blocked or authorized by this build. The API is an advisory research interface until promotion gates pass.

## Certification gates

- Independent symbol-universe scheduling and subscription isolation, without reducing the trading universe.
- Durable raw-tick or equivalent replayable market-microstructure archive.
- TP-before-SL barrier labels and horizon-specific path outcomes.
- Fee, spread, slippage, funding and execution-latency-adjusted expected value.
- Leakage-safe chronological walk-forward evaluation and probability calibration.
- Resource soak tests at the intended research symbol count on the actual Render instance, including CPU, RSS, queue depth, dropped research events, database latency, and trading/execution latency impact.
- Regression tests proving research shutdown, queue saturation, persistence outage, and estimator failure do not halt manual or automatic execution.
- Separate approval before any forecast can influence order entry or exit decisions.

RESEARCH_READY means only that a sample threshold is met. It is not proof of calibration, profitability, or execution fitness.
