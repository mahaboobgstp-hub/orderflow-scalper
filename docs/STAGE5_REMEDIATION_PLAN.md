# Stage 5 Nine-Layer Decision Engine Remediation

Status: REMEDIATION IN PROGRESS — NOT CERTIFIED

This work is isolated on branch `stage5-nine-layer-remediation`. Stage 6 remains gated until the code changes, tests, and integrated validation below are complete.

## Required remediation

1. **Layer 7 — Candle-based volatility regime**
   - Replace ticker-only 24-hour range/change proxy with real OHLCV candle evidence.
   - Calculate trend and volatility state independently from candle returns/ranges.
   - Reject insufficient, malformed, stale, or unavailable candles.
   - Dummy OHLCV is permitted in unit tests only; never label it live.

2. **Directional consensus**
   - Require all eight directional layers (1–8) to be available and directionally valid.
   - Layer 9 remains a separate mandatory risk/execution gate.
   - No configurable fallback that reduces the required directional layer count.
   - Missing/neutral/conflicting evidence must not produce BUY/SELL eligibility.

3. **Layer 3 breakout quality**
   - Replace fixed ±70 state mapping with validated evidence-based scoring.
   - Confirm breakout distance, persistence/close confirmation, retest/failure/rejection states.
   - Unconfirmed breakout states must not become directional trade evidence.
   - Validate false-break, wick-only, reversal, stale-zone, and insufficient-history cases.

4. **Layer 5 multi-timeframe momentum**
   - Use independent real 5-minute and 15-minute candle series.
   - Calculate each timeframe's momentum from its own candle history.
   - Require both timeframe directions to agree and be available/fresh.
   - Missing, stale, neutral, or conflicting timeframe evidence blocks eligibility.

5. **Layer 9 safety integration**
   - Preserve explicit permission, synchronized/fresh book, position/risk limits, duplicate-entry checks, loss gates, and sizing gates.
   - Add regression tests showing the stricter Layers 1–8 policy cannot bypass Layer 9.
   - Confirm only paper simulator execution is reachable from this runtime.

## Validation acceptance checklist

- [ ] Candle provider adapter supplies validated live OHLCV (with provider, interval, timestamps, and freshness metadata).
- [ ] Layer 7 rejects dummy/stale/insufficient candle inputs in runtime mode.
- [ ] Layer 7 regime classifications respond to trending, ranging, expansion, compression, and spike fixtures.
- [ ] All 8 directional layers are required; 7/8 or 4/8 available must never produce BUY/SELL.
- [ ] Neutral or unavailable layer among 1–8 blocks directional entry.
- [ ] Conflicting directions block directional entry.
- [ ] Layer 3 tests confirmed breakout, wick-only false breakout, failed breakout, retest, and rejection.
- [ ] Layer 5 independently validates 5m and 15m momentum; disagreement/missing candles blocks.
- [ ] Layer 9 permission and safety blockers regression tests pass.
- [ ] Combined engine integration suite passes.
- [ ] Paper-only boundary test confirms no live exchange execution path.
- [ ] CI passes on this remediation branch.
- [ ] Code review and runtime readiness report completed.

**No Stage 6 approval is implied by this document or by branch creation.**
