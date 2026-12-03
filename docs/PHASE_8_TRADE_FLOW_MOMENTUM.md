# Phase 8 — Aggressive Trade Flow & Momentum Engine

**Status:** CERTIFIED — 2026-12-03 (focused tests, full backend regression, and deployed read-only runtime verification passed).  
**Mode:** Read-only market research.

## Metrics
- Aggressive buy/sell quantity, trade count, total volume, net delta, delta ratio and flow strength score (-100 to +100).
- Buy/sell VWAP, price progress versus trade-side VWAP, captured price movement over the lookback.
- Time-bucket trade volume and delta, last active bucket vs first active bucket activity change.
- Momentum activity classification: ACCELERATING, DECELERATING, STEADY, or INSUFFICIENT_BUCKETS.
- Flow classification: BUY_DOMINANT, SELL_DOMINANT, BALANCED, INSUFFICIENT_DATA.
- Divergence labels: BUY_FLOW_WITHOUT_UPWARD_PROGRESS or SELL_FLOW_WITHOUT_DOWNWARD_PROGRESS.

## API
- `GET /api/trade-flow/status`
- `GET /api/trade-flow/{exchange}/{symbol}?lookback_seconds=15&limit=500`

## Interpretive caution
- Buckets are derived from received timestamps and sparse trades may make acceleration comparisons unreliable.
- Flow-strength score represents net aggressive flow ratio, not a signal strength or win probability.
- Divergence may indicate absorption or opposing liquidity, but can also occur in noisy/lagging data.
- Trade-side correctness depends on adapter parsing.
- Requires synchronized, fresh, non-crossed order books. No trade signal or order execution.

## Tests
`backend/tests/test_phase8_trade_flow_momentum.py` includes dominant buy/sell, balanced flow, insufficient data, price-flow divergence and invalid-book rejection. Not executed in full backend runtime.


## Certification evidence — 2026-12-03

- Dedicated Phase 8 GitHub Actions workflow: run 47149607229, completed SUCCESS.
- Detector, API, nine-layer integration and Layer 5 momentum integration: 58 passed.
- Full backend regression suite: 727 passed, 15 subtests passed; one non-blocking deprecation warning.
- Python compilation of the Phase 8 implementation and test modules passed.
- Deployed runtime status returned phase 8, engine `aggressive_trade_flow_momentum`, mode `read_only_research`.
- Live read-only Binance BTCUSDT endpoint returned valid Phase 8 metrics and classification schema. The sample contained 3 trades and correctly classified as `INSUFFICIENT_DATA` because the configured minimum is 8.
- No signal generation or order execution was enabled by this certification.

**Certification boundary:** This certifies the trade-flow/momentum detector, its API, and nine-layer evidence integration as a read-only research capability. It does not certify profitability, predictive accuracy, exchange aggressor-side correctness beyond adapter evidence, or any execution capability.
