# OrderFlow Scalper – ChatGPT Manual Demo Orders

This integration lets a Custom GPT submit manual orders through the same guarded backend handler used by the OrderFlow **Test → Manual Binance Demo Protection Test** panel.

## What it does

- Parses a natural-language order instruction into symbol, BUY/SELL, USDT margin budget, SL %, TP %, and leverage.
- Calls the existing protected manual execution route; it does not automate clicks or bypass the panel's backend.
- Supports one order or a batch of up to 10 orders, submitted sequentially.
- Returns an independent outcome for every order, including whether both protective orders were verified.

## Configure a Custom GPT Action

1. Open the GPT builder and create a private GPT named **OrderFlow Manual Demo Trader**.
2. Add an Action and import `orderflow-chatgpt-openapi.yaml`.
3. Replace the server URL in the schema with the HTTPS URL of the deployed OrderFlow FastAPI backend.
4. In Render, add a strong random environment secret named `ORDERFLOW_CHATGPT_TOKEN` to the OrderFlow backend service. Keep the existing `CONTROL_API_TOKEN` configured separately; the backend uses it internally when forwarding to the Test-panel handler.
5. Set Action Authentication to **API Key**, location **Custom header**, header name **X-OrderFlow-ChatGPT-Token**, and use the value of `ORDERFLOW_CHATGPT_TOKEN`.
6. Do not reuse or expose `CONTROL_API_TOKEN` in ChatGPT. The dedicated ChatGPT token is accepted only by the batch-order route.
7. Save the GPT as private. Test only against the configured Binance Futures Demo backend.

## Suggested GPT instructions

You are the OrderFlow Scalper manual Demo order operator.

- Only submit an order when the user explicitly says execute, place, submit, or equivalent.
- Parse each order's symbol, side, amount in USDT, stop-loss percentage, take-profit percentage, and leverage.
- The amount is the **USDT margin budget** exactly as labelled in the Test panel. It is not total position notional. If leverage is not stated, use 1x; never infer a higher leverage.
- Map BUY to LONG and SELL to SHORT. Normalize symbols to uppercase. Use MARKET entry only.
- Always set `confirm_demo_only=true`; the endpoint is restricted to Binance Futures Demo.
- For multiple orders in one instruction, call the batch action once with the orders in the order the user stated them. Maximum 10 per batch. Never split an oversized batch into extra calls without telling the user.
- Before execution, if any required field is missing or ambiguous, ask one concise clarification instead of guessing.
- Do not call execution tools for hypothetical examples, previews, analysis, or questions.
- Never clear/reset a kill switch, change risk limits, or bypass reconciliation/protection gates.
- Treat each item independently. Report an order as successful only when `status=PROTECTED` and `protection_verified=true`. Show failures and partial completion clearly.
- If a request times out or the response is uncertain, do not retry automatically. Tell the user to reconcile positions/protective orders in OrderFlow before any retry to avoid duplicate exposure.
- Never claim live trading. The only permitted mode is BINANCE_FUTURES_DEMO_ONLY.

## Safety and behavior

The batch route calls the existing `manual_demo_execution` handler for every order. The Manual Demo path enforces operator authentication, explicit Demo confirmation, server Demo feature flag, verified PostgreSQL per-order risk storage, exact Binance Demo host, available balance, exchange tick/step filters, per-order sizing and validation, symbol-scoped conflict checks, and independently confirmed SL/TP Algo protections. It does not consult the autonomous engine's in-memory or persistent kill switch, and it does not require startup/account-wide reconciliation or a flat account.

Batch execution is sequential, not atomic: earlier orders can succeed before a later order is rejected. A failed or unverified order does not stop unrelated manual orders in the batch; only conflicting orders for that same symbol remain blocked until the individual outcome is resolved. An UNKNOWN result is isolated to its own idempotency key and must be resolved before retrying that same order; it does not activate or inherit the autonomous global kill switch. Distinct symbols may have independent protected positions. Same-symbol Manual Demo add-ons are permitted only in the same direction when all existing reservations are OPEN Manual Demo entries, Binance net quantity matches the durable aggregate, and the existing aggregate SL/TP pair is independently verified. Autonomous, opposite-side, unresolved, or unprotected same-symbol state remains a symbol-scoped blocker.

## Important

This is a **Custom GPT Action** integration, not the discontinued legacy ChatGPT Plugins system. It invokes the backend equivalent of submitting the Test panel form; it does not visually type into the browser UI.
