# App Integration Readiness — Consolidated Demo-Only Backend

**Branch:** `app-integration-prep`  
**Status:** PREPARATION IMPLEMENTED — backend, frontend and Android debug APK builds passed  
**Production deployment:** Not performed

## What was consolidated
- Phase 7 certification workflow, report and evidence.
- Phase 8 certification workflow, report and evidence.
- Phase 9 final certification workflow, hardening tests and report.
- Final nine-phase tracker. Phase 9 is the last development phase; app integration is the post-phase operational milestone.

The Phase 7–9 certification branch changes were certification artifacts, not new detector implementations. The existing detector implementations remain from the main baseline.

## App API contract
The backend now exposes a read-only bootstrap endpoint:

`GET /api/app/bootstrap`

It reports:
- Contract version and app mode (`PAPER_ONLY`, `DEMO_ONLY`).
- Whether live execution or exchange order submission is enabled (both always false in this contract).
- Paper simulator availability.
- Durable risk storage readiness and provider.
- Kill-switch state and whether guarded paper entry is ready.
- Whether the control token is configured.
- A stable list of app-facing endpoint paths.
- Explicit blockers when prerequisites are not satisfied.

The endpoint never returns API keys, secrets, or the control token.

## Authentication boundary
A shared HTTP middleware now requires `X-Control-Token` for (using constant-time token comparison):
- Every state-changing request (`POST`, `PUT`, `PATCH`, `DELETE`).
- Private account, order, history, control, runtime, persistence, risk and monitoring reads.

Public health, public market-data and the bootstrap contract remain read-only and available without the control token. CORS preflight remains available for GET, POST, PUT, PATCH and DELETE. Exact allowed origins are configured through `FRONTEND_ORIGINS`.

If `CONTROL_API_TOKEN` is missing, protected operations fail closed with HTTP 503. Missing or incorrect tokens fail with HTTP 401. No mutating route should be treated as app-ready until this middleware and its tests pass.

## Frontend changes
The React console now fetches `/api/app/bootstrap` and displays:
- `DEMO_ONLY` mode confirmation.
- Guarded paper-entry readiness or blocked state.

The frontend sends `X-Control-Token` for protected API calls. The token is held in application memory only and is not written to local or session storage. It must be re-entered after a reload. Before broader distribution, implement platform secure storage or a short-lived authenticated session.

## Android and web CORS
Default allowed origins include:
- `https://orderflow-scalper-ivory.vercel.app`
- `capacitor://localhost`
- `http://localhost`

Set `FRONTEND_ORIGINS` to the exact comma-separated production origins for the deployed web app and Android WebView. Do not use wildcard origins for the authenticated operator app.

## Required backend environment
- `CONTROL_API_TOKEN`: strong random secret, configured only in backend hosting secrets.
- `FRONTEND_ORIGINS`: exact web and Android app origins.
- Supabase connection settings required by the existing durable paper/risk persistence.
- Binance Demo credentials and `DEMO_EXECUTION_ENABLED` remain separate from the local paper simulator. Do not enable Binance Demo exchange execution until the app-to-backend order lifecycle tests have passed and the target is confirmed to be the demo environment.

Never put any secret in frontend source, app bundle, Git history, or a public bootstrap response.

## Trading safety boundary
- App mode is `PAPER_ONLY` / `DEMO_ONLY`.
- No live exchange execution is enabled by the app contract.
- Phase 9 synthetic candles are marked `DUMMY` and `is_live=false`; they are not valid live-market signals.
- Keep the durable risk kill switch active until the controlled demo test is explicitly started after end-to-end verification.
- No automated trading session is started by this preparation work.
- No production deployment, merge to `main`, live API credential setup, or exchange order was performed.

## Preparation CI evidence
- App integration preparation workflow: https://github.com/mahaboobgstp-hub/orderflow-scalper/actions/runs/47158404365
- Backend compile and full regression: passed; 752 tests passed, 1 non-blocking warning, 15 subtests passed.
- React/Vite production build: passed.
- Android debug APK workflow: https://github.com/mahaboobgstp-hub/orderflow-scalper/actions/runs/47158180871 — passed. Artifact: `OrderFlow-Scalper-Android-APK` (debug APK, approximately 4.6 MB; GitHub artifact retention through 17 Dec 2026).

## Next integration checks
1. Verify the latest backend regression and frontend production build.
2. Verify the Android debug build and installability.
3. Test token rejection and CORS from web and Android origins against a staging deployment.
4. Verify the bootstrap reports persistent storage and kill-switch status accurately on the deployed backend.
5. Connect app screens to read-only live market data and paper account views.
6. Exercise demo order entry, protective orders, partial/full close, realized P&L, reconciliation, restart recovery and duplicate/idempotency behavior.
7. Confirm all orders are routed only to the paper simulator or Binance Demo endpoint. Do not connect any live trading endpoint.

Passing this preparation workflow is not a certification of end-to-end app trading. The app-to-backend order lifecycle requires its own test evidence.


## Additional hardening in integration review
- Closed missing authentication coverage on private phase/risk/recovery/paper/infrastructure/trade-management status reads.
- Added automated coverage for all private status endpoints and CORS preflight across state-changing HTTP methods.
- Control tokens are no longer persisted in browser local storage; they remain in memory for the current app session only.
- Token comparison uses constant-time comparison to reduce timing leakage.
