# Nine-Layer Transparency Contract

This document describes the backend decision record and the Web Live Activity trace. The same field contract is intended to be usable by the Android remote shell.

## Decision record

Each runtime decision includes its symbol, exchange, decision, side, weighted score, consensus ratio, directional-layer count, minimum-layer requirement, entry eligibility, layer map and execution details.

## Layer record contract

Each layer record contains:

| Field | Meaning |
|---|---|
| layer | Exact key identifying the layer |
| score | Bounded directional score, -100 to +100; null when evidence is unavailable |
| direction | BUY, SELL, NEUTRAL or BLOCK |
| confidence | Evidence-reliability scale, 0–100; not a probability of profit |
| available | Whether usable evidence was produced |
| reasons | Human-readable explanation supplied by the engine |
| data | Raw/derived evidence; may be an object or list |

## Layer interpretation

| Layer | Current implementation |
|---|---|
| 1. Order Book Imbalance | Weighted bid/ask depth imbalance; confidence uses depth sample quantity and freshness |
| 2. Absorption | Difference between sell- and buy-absorption hypotheses; unavailable when required tape/progress evidence is insufficient |
| 3. Liquidity Breakout | Breakout buffer extension, repeat interactions, relative cluster volume and 5-minute activity acceleration; no arbitrary high score when buffer evidence is missing |
| 4. Aggressive Order Flow | Aggressor-side trade delta ratio |
| 5. Momentum | Normalized short-window price progress adjusted by price-path efficiency; direction independent of L4 |
| 6. Spread & Liquidity | Independent hard quality gate; zero directional score and fail-closed on missing/invalid required inputs |
| 7. Volatility Regime | Closed Binance Futures Demo 1-minute candles; realized return volatility and candle range compared against a preceding non-overlapping baseline; LOW/NORMAL/HIGH; zero directional score |
| 8. Broader Market Context | Composite of BTC direction (45%), market breadth (35%) and average market return (20%); unavailable if any component is missing |
| 9. Risk & Execution Gate | Independent hard permission gate; PASS/BLOCK, zero directional score |

## Directional weights

L1 20, L2 16, L3 14, L4 20, L5 14 and L8 16 (total 100). L6, L7 and L9 contribute zero to directional scoring.

## Confidence and aggregate decision

Confidence measures evidence reliability using sample quantity, freshness and corroboration; it is not a statistically calibrated probability of profit. The aggregate score is a weighted average of available directional layers only. Directional consensus and minimum-layer requirements are evaluated separately. L6 and L9 remain independent PASS/BLOCK gates and cannot alter directional scoring.

## Transparency and safety

- All nine layer cards must be shown; missing keys are distinct from present-but-unavailable layers.
- Raw evidence is expandable and is not fabricated.
- A BUY/SELL decision is not, by itself, proof that an execution session or exchange order is permitted.
- Persistence status is reported separately from the decision itself.
- No confidence value is a performance guarantee. Unit tests do not establish profitability or sustained live-feed quality.
