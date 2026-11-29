# Background Integration Repair Plan

## Confirmed from source audit (2026-11-29)
- Public exchange adapters are configured with environment flags whose defaults are false.
- Binance depth diffs in the unified data engine are marked unsynchronized; REST snapshot bridging and sequence continuity are missing there.
- Autonomous paper runtime scans Binance REST tickers, ranks candidates, then attempts nine-layer evaluation. Book-dependent evidence is unavailable unless a synchronized normalized book exists for the symbol.
- Operator watchlist changes call runtime.set_watchlist when runtime exists, but this is process-memory state and is not durable across restart.
- Controls are protected by CONTROL_API_TOKEN; when missing, mutation endpoints return 503.
- Autonomous paper runtime and controlled paper session are separate control surfaces. Paper-only execution remains enforced; live exchange execution is disabled.

## Repair sequence
1. Implement and test a Binance REST depth snapshot + WebSocket diff bridge in the unified market-data path; enforce sequence continuity and reset/re-sync on gaps.
2. Enable public-feed adapters via explicit safe configuration and verify startup diagnostics. Keep feed enablement distinct from execution enablement.
3. Ensure scanner output is fed to candidate evaluation only when the symbol has fresh, synchronized book and sufficient trade history; unavailable layers remain unavailable.
4. Ensure operator watchlist changes are applied to runtime and are persisted or clearly reported as volatile.
5. Wire refresh-evidence endpoints/actions to return actionable diagnostics, including partial failures.
6. Validate risk status/control-token setup and controlled-session state; do not enable automatic paper entries before these checks.
7. Add targeted regression/integration tests and run the backend suite.

## Safety acceptance gates
- No live exchange order execution.
- No candidate can enter paper execution when critical book evidence is unavailable or stale.
- Sequence gaps trigger invalidation and resynchronization.
- Paper-session and risk blockers remain fail-closed.
- UI status must distinguish connected, synchronized, fresh, stale, and disabled.
