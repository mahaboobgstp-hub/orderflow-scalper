# OrderFlow Scalper – Read-only ChatGPT Research API

This integration exposes the existing Binance Futures Demo trade-replay data to a research client without granting operator or trading permissions.

## Scope

The dedicated `ORDERFLOW_RESEARCH_TOKEN` is accepted only by these GET routes:

- `GET /api/trade-replay/trades` – closed trade records for a requested window (maximum seven days).
- `GET /api/trade-replay/chart` – replay observations, mark-price one-minute candles, and entry-specific protective-order information for one trade.

The token does not authenticate any POST, PUT, PATCH, DELETE, manual-order, engine-control, risk-control, or operator route. Existing `X-Control-Token` authentication remains supported for the Charts application and existing operator clients.

The research endpoints are read-only. They read Binance Futures Demo history through the backend's existing Demo client. No Supabase or persistent-disk data store is introduced.

## Configure the research credential

1. Open the Render service **orderflow-scalper** → Environment.
2. Add `ORDERFLOW_RESEARCH_TOKEN` with a strong, randomly generated secret (at least 32 random bytes).
3. Do not reuse `CONTROL_API_TOKEN`, `ORDERFLOW_CHATGPT_TOKEN`, or either Binance API credential.
4. Save the variable and allow the service to deploy.
5. Configure the research client to send the secret in the `X-OrderFlow-Research-Token` header.
6. Never paste the secret into a chat, source file, GitHub issue, or commit.

The application fails closed: if the variable is absent or the supplied research token is incorrect, research-token authentication returns HTTP 401.

## Request examples

```http
GET /api/trade-replay/trades?start_ms=1798500000000&end_ms=1798586400000
X-OrderFlow-Research-Token: <secret>
```

```http
GET /api/trade-replay/chart?symbol=BTCUSDT&side=LONG&entry_time=1798500000000&entry_price=90000&exit_time=1798500300000&exit_price=90100
X-OrderFlow-Research-Token: <secret>
```

Use timestamps in Unix milliseconds. The trades endpoint defaults to the last 24 hours and returns at most 500 rows. The chart endpoint returns up to 1,000 aggregate-trade observations and one-minute mark-price OHLC context.

## Security boundary

The research token is a separate credential, not a role layered on the operator token. It authorizes only the two replay GET handlers. Keep it private and rotate it in Render if it is exposed. The backend still uses its existing Binance Demo credentials internally; those credentials are never returned by these endpoints.


## Short-lived signed HTTPS access (ChatGPT Go-compatible)

For clients that cannot set custom HTTP headers, the same two GET endpoints also accept a short-lived HMAC-signed URL. Configure a separate `CHATGPT_RESEARCH_SIGNING_SECRET` in Render (at least 32 random bytes). This is not the Binance credential, operator token, or `ORDERFLOW_RESEARCH_TOKEN`.

The signature is HMAC-SHA256 over the UTF-8 string:

```text
<request-path>?<urlencode(sorted(query parameters including exp, excluding sig))>
```

The URL must include `exp` (Unix seconds) and `sig` (hex HMAC). The server accepts signatures only until their expiry and never more than five minutes into the future. Responses set `Cache-Control: no-store, private`. The signed URL authorizes only the existing read-only `/trades` and `/chart` GET routes.

Example URL shape (not a working credential):

```text
/api/trade-replay/trades?start_ms=...&end_ms=...&exp=...&sig=...
```

Do not log or publish signed URLs. They are temporary bearer capabilities and should be generated on demand. Rotate `CHATGPT_RESEARCH_SIGNING_SECRET` in Render to revoke all outstanding links.
