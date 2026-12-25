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
   adjacent mid-price changes on adjacent OFI changes. It records observation
   count, R-squared and the beta t-statistic. A directional result is accepted
   only with at least 20 observations, R-squared >= 0.10, and absolute beta
   t-statistic >= 2.0. Direction comes from the signed impact `beta * current
   OFI`; the absolute expected move is used only for sizing the magnitude after
   the sign has selected BUY or SELL. Insufficient or contradictory evidence
   returns WAIT.
2. **Queue depletion:** estimates `T = Q / (mu - lambda)` only when the
   measured net queue-depletion rate is positive. Queue direction is selected
   from Equation 1's signed price impact (`beta × current OFI`), not raw OFI
   sign. BUY measures opposing ASK liquidity; SELL measures opposing BID
   liquidity. The decision engine rejects queue evidence whose declared side
   does not match the Equation 1 candidate. During Equation 1 warm-up, raw OFI
   may select a diagnostic queue side, but the feature is not eligible to
   authorize an entry until Equation 1 supplies a signed candidate.
3. **Markov directional survival:** estimates the adverse transition rate from valid, timestamped directional observations and projects `P(survive 5s) = exp(-flip_rate × 5)`. Its state direction is the same signed candidate produced by Equation 1 (`sign(beta × current OFI)`), not raw OFI sign. Neutral/OFI-warm-up observations are excluded from the transition count and do not reset the last valid state; the next valid observation accounts for elapsed time since that state. BUY-to-SELL and SELL-to-BUY transitions are counted as adverse flips, while same-direction observations are stays. A weak prior prevents zero observed flips from being treated as certainty. The candidate direction must meet the configured minimum survival probability across the full five-second forward horizon.
4. **Reversal hazard:** estimates a constant exponential event hazard as completed directional reversals divided by total observed directional exposure. The current episode is right-censored: its observed age adds to exposure but not to the event count. Ongoing age is included only while the last valid directional observation is within a two-second continuity window; stale gaps are not treated as continuous directional exposure. Without at least one completed reversal and positive completed exposure, the hazard is unavailable and cannot confirm an entry; no arbitrary 50% probability is substituted. The forecast is P(reversal within t) = 1 - exp(-h*t). Under this constant-hazard model, expected residual waiting time is 1/h (memoryless), so current age is not subtracted from ETA. This is a model estimate, not a guaranteed reversal timestamp.
5. **Hawkes event intensity:** computes exponentially decaying BUY/SELL event
   intensity from timestamped aggressor-side trades. The feature builder retains
   a 30-second timestamp-bounded event window without an arbitrary event-count
   cap. It prefers exchange trade IDs for event identity and otherwise uses
   aggressor, timestamp, price and quantity, so separate prints sharing a
   millisecond are not collapsed solely by side/time. Invalid, future-dated and
   out-of-window events are excluded. The calculation reports accepted/rejected
   event counts and the applied window in model evidence. Alpha and beta remain
   research defaults; this integrity correction does not establish predictive
   value or calibrate intensity to a probability.

The feature builder consumes the OrderFlowMonitor snapshot contract, including depth.10 for OFI context, best_bid/best_ask and their displayed quantities for queue-ahead, recent_trades (price, quantity, aggressor, timestamp_ms), mid_price and captured_at_ms. Queue-ahead is measured across the top ten opposing price levels: BUY measures asks; SELL measures bids. Each level retains its price identity across adjacent synchronized snapshots, and aggressive executions are matched to the exact price level. A best-price change does not invalidate an interval when at least three shared levels (or all levels when fewer than three exist) remain and at least half of the smaller band overlaps. Direction changes, insufficient overlap, missing tape, or snapshot gaps above two seconds are classified as insufficient data and never fabricated into depletion. Trade input is now a dynamically sized, timestamp-bounded rolling window (15 seconds exposed to the feature builder; 30 seconds retained internally), with no fixed trade-count cap. The builder filters executions to the exact interval between adjacent snapshots, so a busy symbol producing more than 40 or 1,000 trades does not invalidate the interval. Queue-size change plus matched executions provides a net replenishment/cancellation residual; snapshots cannot independently identify gross adds versus cancels, so the output explicitly labels replenishment as a net estimate. The 15-second aggregate remains OFI context only. Out-of-order snapshots are rejected before rolling state is mutated.

When FIVE_EQUATION is selected, the OFI price-impact equation originates the
BUY/SELL direction from the sign of `beta * current OFI`. The other four
equations confirm or reject that candidate direction. A weak regression,
insufficient observations, or missing signed impact returns WAIT. The upstream
Independent Flow hint is not allowed to override this model direction. The Flow API exposes an authenticated strategy selector; switching affects new entries only. Existing positions retain their exchange-side protection and lifecycle. The selector defaults to INDEPENDENT_FLOW for backward compatibility.

## Missing data and conservative behaviour

- Stale snapshots, missing reference prices, zero queue consumption, insufficient Markov history, and insufficient reversal observations do not become positive confirmations. Equation 4 reports INSUFFICIENT_HISTORY and an unavailable probability until completed reversal history and positive exposure exist.
- Entry is emitted only when all five model checks agree and the estimated
  price movement and confidence exceed configured thresholds.
- The Five-Equation projected TP is rounded to the symbol tick and cannot be
  closer than the existing account-specific cost-aware momentum bracket. The
  exchange-side SL continues to use the existing adaptive, bounded Flow bracket;
  it is not replaced by a raw reversal-time guess. The shared paired-order path
  still performs preflight, submission, verification and reconciliation.
- Pre-entry model evidence and final TP/SL levels are persisted with confirmed
  Demo fills so realized outcomes can be compared with the forecast. These
  adaptive levels are not statistically calibrated to an out-of-sample trade
  dataset yet. The current feature history estimates OFI impact and
  directional survival from live snapshots, but it does not contain enough
  completed trade outcomes to claim calibrated TP/SL probabilities. Keep the
  strategy in Binance Demo and record forecast-versus-realized outcomes before
  considering live execution.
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


## Flow integration

The strategy selector is exposed at `GET/POST /api/independent-flow/strategy`
and in the Flow Trading Workspace. `INDEPENDENT_FLOW` remains the default.
When `FIVE_EQUATION` is selected, the existing Flow signal first proposes BUY
or SELL. The five-equation model can accept or reject that exact direction;
it cannot reverse it. Accepted decisions pass through the existing paired
entry lifecycle. The projected TP may replace the baseline target only when
it is on the correct side of entry and is rounded to Binance tick size. The
existing cost-aware adaptive SL is retained. Strategy changes apply to new
entries; open positions are not reconfigured.
