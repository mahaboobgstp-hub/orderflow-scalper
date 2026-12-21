# Five-Equation Engine (Demo research)

## Scope and safety boundary

This change adds an isolated, decision-only strategy module. It does not modify
the existing Independent Flow execution loop, Binance client, order service,
risk ledger, protective-order lifecycle, or PR #251. It does not submit orders.

The engine returns a standardized `StrategyDecision`. Execution integration is
intentionally gated until a shared strategy-to-order adapter can pass the same
risk, sizing, exchange-filter, protection, verification, recovery, and
reconciliation path used by the current Demo engine. A strategy selector is
included as a small policy object; it must not be treated as a live execution
switch until that adapter is connected.

## Five models

1. **OFI price impact:** estimates `beta` by rolling least-squares regression of
   price changes on OFI changes. Expected movement is `abs(beta * OFI)`.
2. **Queue depletion:** estimates `T = Q / (mu - lambda)` only when the
   measured consumption rate exceeds replenishment.
3. **Markov directional survival:** uses observed same-direction and flip
   transitions with a weak symmetric prior.
4. **Reversal hazard:** estimates an exponential event hazard from completed
   directional episodes and observed exposure. The output is a probability over
   a configured forecast horizon, not a guaranteed reversal timestamp.
5. **Hawkes event intensity:** computes exponentially decaying BUY/SELL event
   intensity from timestamped aggressor-side trades.

The feature builder consumes the existing OrderFlowMonitor snapshot contract: depth.10 bid_quantity/ask_quantity, trade_flow_15s aggressive_buy_qty/aggressive_sell_qty, recent_trades (including quantity/aggressor/timestamp_ms), mid_price and captured_at_ms. The 15-second aggregate is used for OFI context only; queue consumption is calculated from newly observed tape trades between adjacent snapshots so overlapping rolling windows are not repeatedly counted. BUY queue depletion is measured against ask depth; SELL queue depletion against bid depth. Out-of-order snapshots are rejected before rolling state is mutated.

The upstream Independent Flow signal engine remains the sole BUY/SELL direction authority. FiveEquationEngine.evaluate requires proposed_side (or snapshot.proposed_side), validates only that direction, and returns WAIT when model evidence conflicts. It never originates or flips direction.

## Missing data and conservative behaviour

- Stale snapshots, missing reference prices, zero queue consumption, insufficient
  Markov history, and insufficient reversal observations do not become positive
  confirmations.
- Entry is emitted only when all five model checks agree and the estimated
  price movement and confidence exceed configured thresholds.
- TP distance includes the configured round-trip fee estimate, two-sided
  slippage reserve, and a buffer. SL distance remains a fixed research default
  in this isolated module and is not yet a calibrated adverse-excursion estimate.
  Therefore this engine is not certified for automatic execution integration.
- Coefficients, priors, thresholds and forecast horizons are initial research
  defaults. They must be calibrated from timestamped Demo data and validated
  out-of-sample; they are not mathematical proof of profitability.

## Volatile store

`InMemoryStrategyStore` implements the Independent Flow strategy persistence
surface for temporary use while Supabase is unavailable. It is process-local,
volatile, and not a substitute for the SQLite/Postgres risk ledger. A process
restart loses its configuration and history. Binance Demo remains authoritative
for actual open positions and exchange-side protective orders; restart recovery
must reconcile exchange state before new entries are enabled.

## Validation before execution integration

- Unit-test each equation independently, including missing/stale inputs.
- Run the existing backend regression suite unchanged.
- Collect timestamped Demo samples and compare predicted duration/reversal
  distributions with realized outcomes.
- Evaluate fee-adjusted net P&L, stop-loss frequency, adverse excursion,
  missed opportunities, and protection verification.
- Keep Demo-only until the shared execution adapter and restart reconciliation
  are certified.
