# Binance Futures Demo-only market pipeline integrity

## Operating mode

The operator console and autonomous market-data pipeline are restricted to Binance USD-M Futures Demo. Live Binance public streams, Bybit, and Delta adapters are disabled. Market-data diagnostic endpoints reject non-Binance exchange names. Live execution remains disabled unless the existing server-side Demo execution gates independently pass.

## Scan-to-decision consistency

Each autonomous scan receives a unique `scan_id`. The runtime records the scan start and the market-snapshot boundary immediately after the scanner response is received. A qualified symbol is eligible for nine-layer evaluation only when its normalized Binance Demo order book:

- is synchronized;
- is not stale;
- has no integrity error;
- has a valid receive timestamp at or after the current scan's market-snapshot boundary.

The runtime captures the book and the trade records once for that cycle. Trade records are restricted to the current cycle's receive-time window. The frozen evidence snapshot is passed to the decision engine; the autonomous loop does not fetch a different cached book during evaluation.

Every resulting decision carries its scan ID, book update sequence, book receive timestamp, trade-window bounds, trade count, and evidence capture timestamp. The scan summary reports symbols rejected for missing, stale, unsynchronized, timestamp-less, or previous-cycle books.

## Subscription startup

The qualified symbol set remains unbounded by a fixed top-N ceiling. Symbols are assigned to eight stable hash buckets; each bucket uses one Binance Futures Demo combined WebSocket carrying depth and aggregate-trade streams for its members. Only buckets whose membership changes are restarted between scans. TLS/WebSocket handshakes are bounded to 12 concurrent attempts, and REST depth snapshots are bounded to 8 concurrent requests. Each symbol retains its own REST snapshot, sequence bridge, continuity checks, stale timer, and recovery state. Reconnects create empty per-symbol event queues so deltas from an old socket cannot leak into a new snapshot. The 8 buckets are connection groups, not an 8-symbol or 20-symbol limit.

## Operator visibility

The Feed Monitor derives healthy-feed counts from the primary feeder's per-symbol status rather than from the disabled external exchange-adapter list. It lists Binance Demo symbol stream health, synchronization, freshness, update IDs, sequence gaps, and errors.

The Test Center is a Binance Demo connection and safety monitor. It no longer presents a simulated paper-session start/pause/resume workflow. The dashboard identifies Binance Futures Demo as the sole operating mode.

## Audit persistence

Scan IDs are included in decision and signal persistence payloads. Distinct scan cycles are not coalesced into one latest-per-symbol persistence item, so delayed persistence can drain each cycle's audit record instead of silently replacing it with a later scan.

## Safety boundary

These changes improve data provenance and monitoring. They do not certify Binance Demo connectivity, make a deployment live, or enable automatic orders. Demo execution remains blocked by existing server-side feature flags, durable risk reservations, persistent kill-switch checks, and protective-order requirements until the corresponding integration workflows pass.

## Runtime risk account source

The autonomous scan loop retrieves the authenticated Binance Futures Demo account and position-risk snapshot once per scan, alongside the durable PostgreSQL execution-risk ledger. The nine-layer risk/execution gate uses that Demo equity, active reservations, exchange positions, protective stop levels, and closed-trade history. If the authenticated Demo account or verified durable risk ledger is unavailable, the runtime marks the risk snapshot unavailable and blocks new entry qualification. The paper simulator is not used as the production scan's account-equity or position source.

The separate Stage 6.3 deterministic fill simulator remains a non-executing test/validation harness. It is not an operator-selectable trading mode and is not used to submit Demo orders. The operator-facing Dashboard, Feed, Test Center, and Controls expose Binance Futures Demo only.
