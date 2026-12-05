# Nine-Layer Decision Engine — Development Record

**Status:** Integrated into the Binance Futures Demo decision runtime. The engine produces analysis and eligibility decisions; deployment and strategy profitability are separate verification questions.
**Execution safety:** This decision engine does not itself submit exchange orders. Runtime execution remains subject to the independent Demo execution and risk controls.

## Layers and evidence mapping

| Layer | Input source | Treatment |
|---|---|---|
| 1. Order-book imbalance | Weighted, synchronized bid/ask depth imbalance | Directional evidence; confidence reflects valid depth, freshness and corroboration |
| 2. Absorption | Buy/sell absorption hypotheses and current trade-tape progress reference | Contrarian caution/evidence; unavailable when evidence is insufficient |
| 3. Liquidity breakout | Trade-derived zones, measured extension beyond breakout buffer, repeat touches, relative cluster volume and 5-minute volume acceleration | Directional breakout-strength score; no arbitrary score when measurable buffer evidence is missing |
| 4. Aggressive order flow | Aggressor-side trade delta ratio | Directional evidence |
| 5. Momentum | Short-window price progress, adjusted by price-path efficiency | Direction comes from price progress, not L4 trade delta |
| 6. Spread & liquidity | Spread, 24-hour quote volume and optional depth liquidity | Independent PASS/BLOCK execution-quality gate; zero directional contribution |
| 7. Volatility regime | Closed Binance Futures Demo 1-minute OHLCV candles; recent realized volatility and candle range compared with a preceding non-overlapping baseline | LOW/NORMAL/HIGH volatility classification; no directional score |
| 8. Broader market context | BTC 24-hour direction, positive-market breadth and average market return across the eligible scanner universe | Composite directional context; unavailable unless all three components are present |
| 9. Risk & execution | Explicit risk permission and blockers | Independent PASS/BLOCK gate; zero directional contribution |

## Directional weights

| Layer | Weight |
|---|---:|
| L1 — Order Book Imbalance | 20 |
| L2 — Absorption | 16 |
| L3 — Liquidity Breakout | 14 |
| L4 — Aggressive Order Flow | 20 |
| L5 — Momentum | 14 |
| L8 — Broader Market Context | 16 |
| **Total directional weight** | **100** |

L6, L7 and L9 have zero directional weight. L6 and L9 are independent entry gates. L7 is a volatility-regime assessment, not a BUY/SELL vote. Legacy persisted layer-weight overrides are ignored so they cannot silently change the agreed model.

## Confidence semantics

Layer confidence is a bounded 0–100 evidence-reliability score, not a probability of profit. The shared evidence-confidence framework considers usable sample quantity, data freshness, corroboration and a layer-specific evidence base. L3 and L5 use the same framework rather than unrelated confidence scales. Missing or invalid evidence is represented as unavailable; confidence must not turn missing evidence into a neutral directional vote.

## Aggregate decision policy

- Directional scores are bounded to -100 through +100.
- The aggregate directional score is a weight-normalized average of available directional layers only.
- Directional consensus, minimum available directional-layer count and score threshold must all pass.
- L6 and L9 independently block entry when their gates fail.
- Missing critical L1 or L4 evidence fails closed.
- Decisions are BUY, SELL, HOLD or REJECT.
- Confidence is not a calibrated win probability and does not imply profitability.

## Runtime data requirements

- L7 requires at least 40 valid closed 1-minute candles. The latest 12 returns/ranges are compared with the preceding, non-overlapping baseline window.
- L8 requires BTC change, market breadth and average market return with positive scanner coverage. A legacy BTC-only ticker score is not accepted as a substitute.
- Candle and market-context evidence is sourced from Binance Futures Demo public market data.

## Verification boundaries

Passing unit/integration tests verifies deterministic code behavior, not sustained exchange-feed quality, profitable performance, production deployment, or successful Demo order execution. Those require separate runtime validation.
