# Standalone Momentum Survival Engine

## Ownership and lifecycle

The Momentum Survival Engine is an independent read-only research service. It is started and stopped by the FastAPI application lifecycle, not by the autonomous Stage 2/3/4 runtime. It does not add a stage, change a stage schedule, qualify a candidate, size an order, submit an order, or manage protective orders.

The service receives synchronized Binance USD-M Futures Demo market-book and public aggregate-trade callbacks through a narrow feed adapter. The existing market-data feeder remains the transport; its symbol subscription policy is currently shared with the application market-data runtime. The research worker, feature history, labelling, estimator, and assessment API are independent of the stage decision/execution workers.

## Independent observations

For each synchronized book update the service derives mid-price and spread percentage, top-20-level notional bid/ask imbalance, short-window price movement and path efficiency, and signed public-trade delta ratio over the recent five-second window.

It rejects invalid, non-monotonic, incomplete, or stale observations. It queues work non-blockingly in a bounded queue. Queue overflow is counted and drops research work; it cannot delay exchange execution. Directional research origins are sampled at most once per symbol every five seconds when price movement, book imbalance, and trade delta agree. Forward paths are labelled at 5, 10, 15, 20, 30, and 60 seconds. Feed gaps are excluded from training.

The service reuses the existing nearest-neighbour survival estimator and durable public.momentum_survival_samples store. It loads recent completed pooled history on startup. Only complete, labelled samples enter the estimator.

## Shared manual and automatic assessment contract

Both manual and automatic execution clients use the same read-only API:

- GET /api/momentum-survival/status
- POST /api/momentum-survival/assess with symbol=BTCUSDT and side=BUY in the JSON body.

Both require the existing X-Control-Token authentication header. The assessment returns the same engine version, status, horizon predictions, sample counts, sample scope, data age, and diagnostics regardless of caller. It never places an order and never returns execution authorization. Missing or stale market data fails closed. WARMING_UP and RESEARCH_READY are research statuses, not trading permission.

Manual and automatic clients may display and record this assessment independently. No automatic or manual order is blocked or authorized by this first integration; the result is advisory until the model passes the promotion gates below.

## Current limitations and promotion gates

- The market-data transport is shared with the app's Binance Demo feeder. The service lifecycle and research processing are independent, but its subscribed symbol set is not yet independently scheduled from the feeder's symbol policy.
- Observations are based on synchronized book callbacks and aggregate trades, not a durable raw-tick archive. Process restarts lose unlabelled in-memory paths.
- Historical candles cannot reconstruct historical order-book imbalance and are not backfilled as if they were live microstructure.
- Cross-symbol estimates remain research-only and require separate calibration.
- RESEARCH_READY means only that the sample-count threshold is met; it is not proof of calibration, profitability, or execution fitness.
- TP-before-SL probability, barrier-based outcomes, net expected value after fees/spread/slippage, leakage-safe walk-forward evaluation, and formal calibration certification remain required before either execution mode may treat a forecast as an entry/exit decision.

The service stays SHADOW_ONLY; execution_authorized is always false.
