# Parallel Momentum Survival Engine

## Integration mode

The engine is integrated beside Stage 3 in **SHADOW_ONLY** mode. It does not modify
nine-layer scores, BUY/SELL direction, candidate qualification, Stage 4 sizing,
stop-loss, take-profit, order submission, protective orders, or risk controls.

Stage 3 places immutable per-symbol observations and signal-side inference requests
onto a bounded in-memory queue. A dedicated asynchronous worker labels outcomes
and computes forecasts outside the Stage 3/Stage 4 critical path. Stage 3 only reads
a cached forecast; stale or missing cache entries are explicitly reported. The
forecast is attached to the decision and candidate as audit metadata. Stage 4
currently ignores it.

## Inputs

- Mid-price derived from the synchronized best bid/ask.
- Layer 4 trade delta ratio.
- Layer 5 short-window price movement and path efficiency.
- Layer 1 weighted order-book imbalance.
- Current spread percentage.
- Received timestamp from the synchronized book.

## Learning method

The first implementation uses online forward-labelled observations and a
same-symbol nearest-neighbour estimator. It records price-path outcomes at
5, 10, 15, 20, 30 and 60 seconds. For each horizon it calculates directional
continuation at the horizon and favourable/adverse excursion distributions.

A forecast remains WARMING_UP until the minimum number of labelled same-symbol
examples exists for every horizon. Once populated, the status is RESEARCH_READY;
this does not mean the model is calibrated or approved for execution.

## Important limitations

- The worker queue, samples and prediction cache are currently in process memory and reset on service restart.
- Observations are made on Stage 3 evaluation snapshots, not every exchange tick.
- The queue is bounded; overflow is counted and the shadow observation is dropped rather than delaying Stage 3 or Stage 4.
- MFE/MAE therefore reflect sampled price paths and may miss intrainterval extremes.
- Continuation currently means the endpoint price is in the predicted direction;
  it is not a guarantee that no adverse excursion or reversal occurred earlier.
- Same-symbol samples overlap in time and are not independent observations.
- There is no historical Binance backfill, durable training store, calibration,
  walk-forward certification, transaction-cost model, or probability-of-TP-before-SL
  calculation in this first shadow implementation.

## Promotion gates

Do not let Stage 4 consume these forecasts until all of the following are completed:

1. Persist raw timestamped market observations and forward labels durably.
2. Add historical data ingestion with realistic timestamp and market-regime controls.
3. Improve path labels using trade-level highs/lows and define invalidation barriers.
4. Prevent leakage and overlapping-sample bias in training/validation splits.
5. Add probability calibration and walk-forward/out-of-sample evaluation.
6. Estimate TP-before-SL/expiry outcomes and expected net P&L after fees, spread,
   slippage and latency.
7. Benchmark inference and end-to-end Stage 4 latency.
8. Certify fail-closed behaviour for stale, missing, or uncalibrated predictions.

The engine is research telemetry only until those gates pass.
