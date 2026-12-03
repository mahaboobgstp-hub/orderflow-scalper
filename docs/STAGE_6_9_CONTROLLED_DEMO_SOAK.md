# Stage 6.9 — Continuous Controlled Demo Readiness Soak

**Status:** Re-run queued after closing the prior runtime-smoke test position and adding durable cross-instance state refresh, compare-and-swap updates and full-close assertions.  
**Mode:** Binance Futures Demo read-only + PAPER_ONLY simulation. No exchange or paper orders are submitted.

## Purpose

Validate that the deployed Demo account/feed, persistent safety state, candidate qualification, entry simulation, protective exits, position management and risk readiness remain stable over a sustained run.

## Soak protocol

- 30 consecutive samples at 60-second intervals (30-minute measured window).
- Waits for the latest Render deployment and Stage 6.7/6.8 endpoints before starting the measured window.
- Every sample checks application health/readiness and the live-execution-off invariant.
- Reads the official Binance Futures Demo book ticker, authenticated account equity and exchange filters.
- Confirms Stage 6.7 execution feature flag remains false and the route remains locked.
- Confirms Stage 6.8 account-wide reconciliation is complete, active reservations are zero and persistent kill switch remains active.
- Runs a synthetic Stage 6.3 entry fill.
- Plans and triggers a Stage 6.4 simulated stop-loss exit.
- Opens, marks, trails and fully closes a Stage 6.5 simulated position.
- Confirms Stage 6.6 risk readiness and persistent kill-switch state.
- Asserts no exchange order, paper order or live execution flag is enabled at any sample.

## Workflow

- .github/workflows/phase6-9-controlled-demo-soak.yml
- 30 samples; 60 seconds between samples; 30-minute measured duration.
- Any failed health, Demo read, recovery, simulation, position or safety assertion fails the soak.

## Scope limitation

This is a sustained Demo read-only and simulated-lifecycle soak. It is not a live-money run and does not submit Binance Demo orders. The Stage 6.7 exchange-order route remains locked by the server-side feature flag and persistent kill switch. Actual exchange order submission is not silently inferred from connectivity or simulation evidence.

## Acceptance gate

The soak passes only when all 30 samples succeed with zero unresolved reservations, no execution attempt and the kill switch continuously active.
