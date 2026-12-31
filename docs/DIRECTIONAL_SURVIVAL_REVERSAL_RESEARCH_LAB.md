# Directional Survival & Liquidity Reversal Research Lab

## Scope and isolation

This is a separate research build. It must not import, call, modify, or gate the Flow execution engine, the nine-layer decision engine, the Pressure tab, order submission, position management, protective orders, or risk controls. Research outputs are observations only.

The lab is intended to become a reusable, read-only quantitative service that can later be consumed by Flow, Pressure, or the nine-layer engine through a versioned API after independent validation and explicit integration work.

## Research objective

For each symbol and direction (BUY/SELL), estimate conditional distributions for:

1. Directional survival: time until a precisely defined directional-validity failure.
2. Opposing-liquidity depletion: time until a defined opposing queue/liquidity threshold is reached.
3. Adverse price reversal: time until price crosses a direction-adjusted adverse barrier.
4. Favourable price excursion and adverse excursion before each event.
5. Probability of achieving a specified favourable price barrier before adverse failure, expiry, and transaction costs.

Do not treat queue depletion, directional failure, and price reversal as interchangeable labels.

## Existing implementation audit

The repository already has a standalone Momentum Survival worker and a momentum_survival_samples table. The existing service is useful as a reference, but it is not adequate as the complete research foundation:

- It coalesces book updates and processes at a capped cadence around two seconds.
- It keeps up to 20 levels in the current path.
- Its current forward horizons are 5, 10, 15, 20, 30 and 60 seconds.
- It stores compact opportunity-origin samples and forward labels, not a complete event-by-event L2 history.
- The connected database currently contains only 10 rows in momentum_survival_samples.
- Existing independent_flow_events contains operational events, not raw synchronized depth/trade event history.

Consequently, the current stored corpus cannot establish sub-second survival or reversal accuracy. Do not backfill missing L2 data from candles or infer cancellations from snapshots.

## Architecture

Create a separately deployable research service/package with:

- Independent market-data ingestion and sequence validation.
- Bounded in-memory event buffers and explicit loss/gap telemetry.
- Research-only persistence, isolated from operational execution tables.
- Versioned feature snapshots and immutable prediction records.
- Independent model implementations and model registry.
- Offline replay/backtesting and walk-forward evaluation.
- Read-only status and prediction endpoints.
- No order-capable credentials or execution client.

Use a dedicated research schema or clearly namespaced research tables. Do not reuse or mutate execution ledger tables. Raw event storage should be partitioned/retained with explicit quotas because full-depth high-frequency data can grow quickly. Preserve event time, receive time, sequence IDs, update ranges, snapshot provenance, and feed-gap markers.

## Candidate model families

### Baselines
- Empirical conditional survival curves / Kaplan-Meier with censoring.
- Order-flow imbalance and depth-normalized price impact.

### Queue and event-time models
- Continuous-time Markov birth-death / queue-reactive models.
- First-passage-time distributions for queue depletion.
- Multivariate marked Hawkes processes for market trades, limit additions, cancellations and replenishment.

### Directional time-to-event models
- Cox proportional hazards with time-varying covariates.
- Aalen additive hazards.
- Parametric survival alternatives (Weibull/log-normal) and flexible discrete-time hazards.
- Competing-risk models for directional failure, queue depletion and adverse price reversal.

### State and nonlinear alternatives
- Markov/regime-switching models.
- Random survival forests / gradient-boosted survival models as nonlinear benchmarks.

Do not assume every model is suitable. Implement and compare only after defining equivalent labels and data requirements.

## Event definitions

All labels must be side-adjusted and parameterized in basis points/ticks and time:

- Directional failure: a documented rule for when the initial directional advantage is no longer valid. Preserve separate candidate definitions for feature sign reversal, sustained adverse OFI, and adverse price barrier.
- Queue depletion: opposing displayed liquidity falls below a threshold or is consumed at a specified price band. Distinguish executed volume from cancellations whenever event data supports it.
- Adverse reversal: mid/trade/mark price crosses a fixed adverse barrier from the origin, with the price reference explicitly recorded.
- Favourable barrier: price reaches a specified favourable barrier before adverse failure/expiry.
- Censoring: observation ends or a feed gap occurs before an event; feed gaps are incomplete, not ordinary right-censoring unless the missingness assumptions are justified.

Use multiple barrier sizes and horizons. Do not hardcode a single expected holding time.

## Common validation protocol

- Split by time, not random rows; prevent overlapping-origin leakage.
- Use walk-forward training/validation/test periods.
- Keep a final untouched test period.
- Report sample counts, coverage, feed gaps, and symbol/regime distribution.
- Evaluate survival calibration, Brier score, integrated Brier score, log loss, concordance/discrimination, time-to-event error where observable, and competing-risk calibration.
- Compare each model with simple historical/base-rate and OFI baselines.
- Evaluate BUY and SELL separately and report per-symbol plus pooled results.
- Stress-test sudden unanticipated aggressive order bursts and measure forecast degradation/recovery after they become observable.
- Include fees, spread, slippage, latency and funding in any net-trading utility evaluation.
- Bootstrap confidence intervals by time blocks/sessions, not individual overlapping samples.

## Model combination

Do not combine forecasts by subtracting mean survival and reversal times. Estimate joint/competing event probabilities or a calibrated meta-model from out-of-fold predictions. The target decision statistic is the probability of reaching a net-profitable favourable barrier before adverse failure, reversal, or expiry, conditional on current observable state.

## Promotion gates

No connection to any execution engine until:
1. Data completeness and event-time integrity are certified.
2. Labels are frozen and reproducible.
3. Candidate models pass walk-forward and untouched-test evaluation.
4. Probabilities are calibrated across symbols and regimes.
5. Sudden-shock robustness is reported.
6. Net-of-cost outcome utility improves over baselines with uncertainty bounds.
7. Inference latency and stale-data behaviour are certified.
8. The research service is independently deployed and observed in shadow mode.
9. A separate integration proposal is reviewed and approved.

## First test milestone

The user should not run the Flow trading engine to test this research build. The first equation/model test becomes appropriate only after the isolated lab can ingest synchronized depth and trades, persist sufficient event history, replay deterministic fixtures, and produce model forecasts with reproducible labels. Live shadow validation follows historical replay; demo execution is a later gate, not part of this initial build.
