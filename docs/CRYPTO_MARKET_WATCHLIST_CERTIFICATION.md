# Crypto Market Watchlist — Software Certification

## Certification result

**Software regression: PASSED**

- Repository: `mahaboobgstp-hub/orderflow-scalper`
- Branch: `stage6-1-safety-audit`
- Tested code commit: `4ccf5405e90e16df5c8575d201223c8b2e18ab97`
- GitHub Actions run: `47393604785`
- Result: **633 passed, 15 subtests passed, 1 non-blocking deprecation warning**

This certifies the tested software behavior. It does not certify live-feed stress capacity, trading performance, predictive accuracy, or profitability.

## Requirement A — Order-book imbalance

Implemented and covered by regression tests:

- Corrected the runtime invocation so Layer 1 actually receives the detector output; the prior argument mismatch caused the detector result to be discarded.
- Preserved raw, top-of-book, and rank-weighted bid/ask imbalance.
- Added absolute price-bucket aggregation for all supported increments:
  `0.00001`, `0.001`, `0.01`, `0.1`, `10`, `50`, `100`, `1000`, `10000`, and `100000`.
- Each grouping reports bid/ask bucket counts, quantities, normalized imbalance, and nearest price buckets.
- The API returns all groupings by default or one selected grouping when `price_grouping_increment` is supplied.
- Expanded analysis depth to the normalized engine's 200-level maximum.
- Binance is enabled by default as the Demo market-data source for Layer 1.
- Stale, unsynchronized, crossed, empty, and integrity-failed books remain rejected.

## Requirement B — Remove the 20-symbol ceiling

Implemented across the scanner pipeline:

- Scanner returns every candidate by default; a limit applies only when a caller explicitly supplies one.
- Every candidate receives 5-minute activity enrichment by default. Enrichment uses a bounded concurrency of 10 requests; this is a request-concurrency safeguard, not a candidate-count cap.
- Runtime calls the scanner without a result limit.
- The `min_opportunity_score` control remains the qualifying threshold.
- Every qualifying market is selected for book subscription and decision evaluation; the previous 20-symbol feed and decision slices are removed.
- The feeder defaults to no application-level symbol cap; the main application initializes it with `max_symbols=None`.
- Dashboard scanner API calls no longer request 15- or 12-symbol result limits. Its compact top-results display is presentation-only and does not restrict runtime processing.

## Regression evidence

The passing suite includes tests proving:

- 125 scanner candidates are returned.
- All 125 candidates receive 5-minute activity enrichment.
- Kline request concurrency remains at or below 10.
- The feeder accepts 75 symbols without its former 20/50-symbol cap.
- Runtime candidate selection includes 60 qualifying symbols.
- All ten price-grouping increments are returned.
- Layer 1 imbalance data reaches the nine-layer decision engine.

## Deployment and live-validation boundary

The Render service `orderflow-scalper` is configured to deploy the repository's `main` branch. The tested changes are on `stage6-1-safety-audit`; this work did **not** deploy the branch or change the live service.

The feeder currently maintains a Binance WebSocket stream per symbol. There is no fixed application-level 20/50-symbol cap, but practical simultaneous capacity is still constrained by Binance connection/rate limits and Render CPU/memory. The opt-in GitHub Actions smoke job was executed, but the runner's request to Binance Demo `/fapi/v1/exchangeInfo` returned HTTP 451 (regional restriction) before any WebSocket test could begin. This is an environment restriction, not a passing live smoke test. Independently, Render application logs from the Singapore-hosted `main` deployment show Binance Demo REST 200 responses and snapshot-bridge synchronization for 32 distinct symbols during a 10-minute interval. That log sample proves Demo connectivity and synchronization on the existing deployment, but does not prove 32 simultaneous active books or validate the new branch.

No live orders are placed by these changes.
