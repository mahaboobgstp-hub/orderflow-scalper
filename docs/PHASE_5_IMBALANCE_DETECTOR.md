# Phase 5 — Order Book Imbalance Detector

**Status:** Software regression certified. GitHub Actions run `47393604785` passed all 633 tests (15 subtests) on code commit `4ccf5405e90e16df5c8575d201223c8b2e18ab97`. This does not certify live Binance Demo stress behavior, prediction quality, or profitability.  
**Scope:** Read-only detector. No trading or order placement.

## Features

- Raw bid/ask quantities and normalized imbalance ratio.
- Top-of-book imbalance.
- Rank-distance weighted multi-level imbalance (near levels receive greater weight).
- Configurable depth request from 1–200 levels (default 20), bounded by the normalized engine's 200-level book.
- Signed pressure score from -100 to +100.
- BUY_PRESSURE / SELL_PRESSURE / NEUTRAL classification (default absolute threshold 0.18).
- Per-side total quantity, largest level, and largest-level concentration (wall proxy).
- Absolute price-bucket aggregation at all supported increments: `0.00001`, `0.001`, `0.01`, `0.1`, `10`, `50`, `100`, `1000`, `10000`, and `100000`. Each grouping reports bid/ask bucket counts, quantities, normalized imbalance, and the nearest price buckets. The API can return all groupings or one selected increment.
- Rolling persistence samples, pressure change, change-per-second and acceleration-per-second².
- Data-quality score (depth coverage, persistence, and raw/weighted directional agreement). It is explicitly not a probability of a profitable trade.
- Strict refusal for unsynchronized, stale, over-age, integrity-error, empty, or crossed/locked books.

## API

- `GET /api/imbalance/status`
- `GET /api/imbalance/{exchange}/{symbol}?levels=20`
- Optional `price_grouping_increment` query parameter selects one supported increment; omit it to receive all ten groupings.

Supported exchange path values: `binance`, `bybit`, `delta`. A requested analysis returns HTTP 404 if no book is available, or HTTP 422 when the available book fails detector validation.

## Method

The raw imbalance is:

`(bid quantity - ask quantity) / (bid quantity + ask quantity)`

The weighted imbalance applies rank decay (`quantity / level rank`) to each side before calculating the same normalized ratio. Price-bucket metrics are additional descriptive views and do not replace the raw or weighted imbalance used by Layer 1. The pressure threshold is configurable in the detector constructor. The persistence window defaults to 15 seconds and stores up to 20 samples per exchange/symbol in process memory.

## Safety/limitations

- Binance Demo books are accepted only after the per-symbol REST snapshot/depth sequence bridge reports synchronized, fresh, valid state. The detector refuses books that fail these checks.
- Persistence and acceleration samples are created when this analysis endpoint is called; they are request-sampling metrics, not a dedicated high-frequency sampling loop.
- Large displayed orders may be canceled or spoofed. Wall concentration is a descriptive statistic, not proof of support/resistance.
- The quality score is not a win probability or predictive confidence.
- No entry, exit, leverage, or position decision is produced.

## Tests added

`backend/tests/test_phase5_imbalance_detector.py` covers BUY/SELL/NEUTRAL classifications, raw/weighted pressure, persistence metrics, expanded depth clamping, and rejection of unsynchronized, stale, old, and crossed books. `backend/tests/test_unbounded_market_pipeline.py` adds regressions for more than 50 feeder symbols, more than 100 scanner candidates, all supported price groupings, and Layer 1 runtime input wiring. The complete backend suite is enforced by `.github/workflows/stage6-1-certification.yml`.
