# Five-Equation pre-entry quality gates

These checks run only after the existing Five-Equation decision returns ENTER
and before the shared Binance Demo entry-order lifecycle is called. The original
five equations, direction source, sizing, TP/SL calculation, protective-order
submission, and Momentum Survival exit engine are unchanged.

## Gates

1. Two-second Markov adverse-state forecast: estimates the probability of
   entering the adverse state within the next 2 seconds using a three-state
   continuous-time Markov model over fresh WebSocket observations. Default
   maximum adverse probability: 30%. Requires at least 8 observations.
2. Two consecutive directional observations: requires two consecutive
   fresh, side-aligned market observations. The observer targets 100ms sampling;
   it uses actual book update IDs / aggregate-trade IDs to avoid counting the
   same unchanged WebSocket state twice.
3. Hazardous-entry veto: reuses the established hazardous-market detector
   and its shock / opposing-burst / liquidity-collapse checks. It fails closed
   while the required 5-second market baseline is warming or unavailable.
4. Initial directional follow-through: a causal, pre-entry estimate using
   the last 3 seconds of already received mid-price and order-flow observations.
   It extrapolates the aligned price trend for 1/2/3 seconds; it does not wait
   for those future seconds. This is currently a transparent deterministic
   heuristic, not a trained PyTorch model or calibrated probability.

## Operation and rollback

- Applies only when selected_strategy_id == FIVE_EQUATION.
- The independent market observer runs separately from the normal per-symbol
  execution scan, sampling synchronized Binance Demo WebSocket state at a
  100ms target cadence. Actual cadence is exposed in engine status.
- Rejections are recorded in FIVE_EQUATION_DECISION telemetry with each gate's
  readiness, result, observation count, and evaluation latency.
- Feature flag: FIVE_EQUATION_ENTRY_GATES_ENABLED=true (default).
- Immediate rollback to the previous Five-Equation entry behavior:
  set FIVE_EQUATION_ENTRY_GATES_ENABLED=false and restart the backend.
- Git history isolates this feature in one PR/merge, so it can be reverted
  without reverting the existing Momentum Survival exit changes.

## Calibration caution

The 30% Markov cutoff and heuristic follow-through score are initial engineering
thresholds, not proof of positive expectancy. Run Binance Demo shadow/controlled
comparisons and review rejection rates, false rejections, initial 1-3 second
follow-through, stop-loss frequency, and net P&L after fees before treating the
gates as calibrated.
