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

The estimator now learns only from actual directional Stage 3 BUY/SELL opportunity
origins, including signals that never become executable candidates. It prefers
same-symbol neighbours when that symbol has enough examples; otherwise it falls
back to nearest neighbours from a pooled cross-symbol cohort using normalized,
dimensionless microstructure features. The fallback is explicitly identified in
each forecast and is not approved for execution without separate calibration. A bounded
five-second observation path supplies forward labels at 5, 10, 15, 20, 30 and
60 seconds. For each horizon it calculates directional continuation and
favourable/adverse excursion distributions. Completed samples are stored in
`public.momentum_survival_samples` and loaded per symbol when that symbol next
produces a directional opportunity.

A forecast remains WARMING_UP until the minimum number of labelled same-symbol
examples exists for every horizon. Once populated, the status is RESEARCH_READY;
this does not mean the model is calibrated or approved for execution.

## Durable research storage

The proposed Supabase migration creates a backend-only, RLS-enabled sample table.
Each directional opportunity writes one compact origin record; it does not persist
every book tick or every Stage 3 HOLD. The record captures the nine-layer decision,
feature vector, common-batch market provenance and eventual Stage 4 disposition
(qualified, rejected, expired, executed, or another reported status). A completed
sample is updated once after the 60-second observation window. Feed gaps are
explicitly stored as incomplete and are never admitted to model training. The repository loads up to 500 recent completed examples across symbols and up
to 500 same-symbol examples to warm the estimator after a restart. Duplicate
sample IDs are ignored when both loads overlap.

## Important limitations

- The worker queue, pending paths and prediction cache are in process memory and reset on service restart; completed labels and origins are durable once the migration is deployed.
- Forward paths are currently sampled from Stage 3 evaluation snapshots, not every exchange tick; this can miss intra-window MFE/MAE extremes.
- Binance REST historical klines cannot reconstruct historical order-book imbalance or the exact five live microstructure features. Historical candles must not be mixed into this supervised feature corpus as if they contained those missing inputs.
- The database migration is committed to this PR but has not been applied to the connected production database. Until the migration is deployed, persistence attempts will fail safely and be visible in runtime telemetry.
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
