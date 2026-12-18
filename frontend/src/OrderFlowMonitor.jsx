import { useEffect, useState } from "react";

const card = { background: "#111827", border: "1px solid #263244", borderRadius: 12, padding: 12, minWidth: 0 };
const muted = { color: "#9ca3af", fontSize: 12 };
const number = (v, digits = 4) => Number.isFinite(Number(v)) ? Number(v).toLocaleString(undefined, { maximumFractionDigits: digits }) : "--";
const pct = (v, digits = 2) => Number.isFinite(Number(v)) ? Number(v).toFixed(digits) + "%" : "--";

export default function OrderFlowMonitor({ apiBase = "", symbolOverride = null }) {
  const [environment, setEnvironment] = useState("demo");
  const [symbolInput, setSymbolInput] = useState("BTCUSDT");
  const [symbol, setSymbol] = useState("BTCUSDT");
  const [data, setData] = useState(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [lastUpdated, setLastUpdated] = useState(null);
  const base = String(apiBase || "").trim().replace(/\/$/, "");

  useEffect(() => { if (symbolOverride) { const next=String(symbolOverride).toUpperCase(); setSymbol(next); setSymbolInput(next); setData(null); setError(""); } }, [symbolOverride]);

  useEffect(() => {
    if (!base || !symbol) { setData(null); return undefined; }
    let active = true;
    let inFlight = false;
    const refresh = async () => {
      if (inFlight) return;
      inFlight = true;
      setLoading(true);
      try {
        const response = await fetch(base + "/api/order-flow/" + environment + "/" + encodeURIComponent(symbol));
        const body = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error(body.detail || "Order-flow feed request failed (" + response.status + ")");
        if (active) { setData(body); setError(""); setLastUpdated(new Date()); }
      } catch (e) {
        if (active) setError(e?.message || "Unable to load order-flow data.");
      } finally {
        inFlight = false;
        if (active) setLoading(false);
      }
    };
    void refresh();
    const timer = setInterval(refresh, 1000);
    return () => { active = false; clearInterval(timer); };
  }, [base, environment, symbol]);

  const feed = data?.feed || {};
  const flow = data?.trade_flow_15s || {};
  const depth = data?.depth || {};
  const ready = data?.book_ready === true && feed.connected && feed.synchronized && !feed.stale;
  const trades = data?.recent_trades || [];
  const submitSymbol = () => {
    const next = symbolInput.trim().toUpperCase();
    if (/^[A-Z0-9]{3,24}USDT$/.test(next)) { setSymbol(next); setData(null); setError(""); }
    else setError("Enter a valid USDT perpetual symbol, for example BTCUSDT.");
  };
  const environmentLabel = environment === "demo" ? "BINANCE FUTURES DEMO" : "BINANCE FUTURES LIVE · PUBLIC DATA ONLY";

  return <div style={{ display: "grid", gap: 12, color: "#f3f4f6" }}>
    <div>
      <h1 style={{ margin: "0 0 4px" }}>Order Flow Monitor</h1>
      <p style={muted}>Independent read-only market monitor. No order placement or trading-engine connection.</p>
    </div>
    <div style={{ ...card, display: "grid", gap: 12 }}>
      <div style={{ display: "flex", gap: 8 }}>
        <button type="button" onClick={() => setEnvironment("demo")} style={{ flex: 1, padding: 11, borderRadius: 9, border: "1px solid " + (environment === "demo" ? "#16a34a" : "#374151"), background: environment === "demo" ? "#123323" : "#1f2937", color: "#fff", fontWeight: 700 }}>DEMO</button>
        <button type="button" onClick={() => setEnvironment("live")} style={{ flex: 1, padding: 11, borderRadius: 9, border: "1px solid " + (environment === "live" ? "#3b82f6" : "#374151"), background: environment === "live" ? "#172c49" : "#1f2937", color: "#fff", fontWeight: 700 }}>LIVE DATA</button>
      </div>
      <div style={{ ...muted, fontWeight: 700 }}>{environmentLabel}</div>
      {!symbolOverride && <div style={{ display: "flex", gap: 8 }}>
        <input value={symbolInput} onChange={e => setSymbolInput(e.target.value.toUpperCase())} onKeyDown={e => { if (e.key === "Enter") submitSymbol(); }} aria-label="USDT perpetual symbol" placeholder="BTCUSDT" style={{ flex: 1, minWidth: 0, padding: 11, borderRadius: 8, border: "1px solid #374151", background: "#030712", color: "#fff" }} />
        <button type="button" onClick={submitSymbol} style={{ padding: "0 16px", borderRadius: 8, border: 0, background: "#2563eb", color: "#fff", fontWeight: 700 }}>Load</button>
      </div>}
      <div style={{ display: "flex", justifyContent: "space-between", gap: 8, flexWrap: "wrap" }}>
        <span style={{ fontWeight: 700 }}>{symbol}</span>
        <span style={{ color: ready ? "#4ade80" : "#fbbf24", fontSize: 12, fontWeight: 700 }}>{ready ? "CONNECTED · SYNCED · FRESH" : data?.feed?.status === "NOT_STARTED" ? "STARTING FEED" : "WAITING FOR SYNCHRONIZATION"}</span>
      </div>
      {!base && <div style={{ color: "#fbbf24", fontSize: 13 }}>Configure the backend API URL in Controls & Settings first.</div>}
      {error && <div style={{ color: "#fca5a5", fontSize: 13 }}>{error}</div>}
      {data && !ready && <div style={{ color: "#fbbf24", fontSize: 13 }}>{data.message || feed.last_error || "The book is not ready. Values are withheld until the feed is synchronized and fresh."}</div>}
      <div style={muted}>Last refresh: {lastUpdated ? lastUpdated.toLocaleTimeString() : "--"} · Polling 1s · {loading ? "Refreshing…" : "Automatic refresh"}</div>
    </div>
    {data?.book_ready && <>
      <div style={{ ...card, display: "grid", gridTemplateColumns: "repeat(2,minmax(0,1fr))", gap: 12 }}>
        <div><div style={muted}>Last trade / mid</div><div style={{ fontSize: 21, fontWeight: 800 }}>{number(data.price, 8)}</div></div>
        <div><div style={muted}>Spread</div><div style={{ fontSize: 21, fontWeight: 800 }}>{number(data.spread, 8)}</div><div style={muted}>{number(data.spread_bps, 2)} bps</div></div>
        <div><div style={muted}>Best bid</div><div style={{ color: "#4ade80", fontWeight: 700 }}>{number(data.best_bid, 8)}</div></div>
        <div><div style={muted}>Best ask</div><div style={{ color: "#f87171", fontWeight: 700 }}>{number(data.best_ask, 8)}</div></div>
      </div>
      <div style={{ ...card, display: "grid", gap: 10 }}>
        <b>Order book pressure · resting liquidity</b>
        {[10, 100, 1000].map(n => {
          const d = depth[String(n)] || {};
          return <div key={n} style={{ borderTop: "1px solid #263244", paddingTop: 9 }}>
            <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}><b>Top {n} levels</b><b style={{ color: Number(d.imbalance_pct) >= 0 ? "#4ade80" : "#f87171" }}>{pct(d.imbalance_pct)}</b></div>
            <div style={{ height: 8, borderRadius: 9, overflow: "hidden", background: "#7f1d1d", margin: "7px 0", display: "flex" }}><div style={{ width: Math.max(0, Math.min(100, Number(d.bid_share_pct || 0))) + "%", background: "#16a34a" }} /></div>
            <div style={{ display: "flex", justifyContent: "space-between", gap: 8, ...muted }}><span>Bid {number(d.bid_quantity, 3)} ({number(d.bid_notional_usdt, 0)} USDT)</span><span>Ask {number(d.ask_quantity, 3)} ({number(d.ask_notional_usdt, 0)} USDT)</span></div>
          </div>;
        })}
      </div>
      <div style={{ ...card, display: "grid", gap: 10 }}>
        <b>Aggressive executed trades · last 15 seconds</b>
        <div style={{ display: "grid", gridTemplateColumns: "repeat(2,minmax(0,1fr))", gap: 10 }}>
          <div><div style={muted}>Aggressive BUY quantity</div><div style={{ color: "#4ade80", fontSize: 19, fontWeight: 800 }}>{number(flow.aggressive_buy_qty, 3)}</div><div style={muted}>{number(flow.aggressive_buy_usdt, 0)} USDT</div></div>
          <div><div style={muted}>Aggressive SELL quantity</div><div style={{ color: "#f87171", fontSize: 19, fontWeight: 800 }}>{number(flow.aggressive_sell_qty, 3)}</div><div style={muted}>{number(flow.aggressive_sell_usdt, 0)} USDT</div></div>
          <div><div style={muted}>Delta quantity</div><b>{number(flow.delta, 4)}</b></div>
          <div><div style={muted}>Cumulative delta · retained tape</div><b>{number(data.cvd_quantity, 4)}</b></div>
        </div>
        <div style={muted}>Aggressor side is derived from Binance aggTrade buyer-is-maker flag. CVD starts when this monitor's stream starts; it is not exchange lifetime CVD.</div>
      </div>
      <div style={card}>
      <div style={card}>
        <b>Largest visible liquidity walls · changes since previous refresh</b>
        {(data.liquidity_wall_changes || []).length === 0 ? <p style={muted}>No wall observations yet.</p> : (data.liquidity_wall_changes || []).map((wall, i) => <div key={wall.side + "-" + wall.price} style={{ display: "grid", gridTemplateColumns: "48px 1fr 1fr", gap: 8, padding: "7px 0", borderTop: "1px solid #263244", fontSize: 12 }}>
          <b style={{ color: wall.side === "BID" ? "#4ade80" : "#f87171" }}>{wall.side}</b>
          <span>{number(wall.price, 8)}<small style={{ display: "block", ...muted }}>{number(wall.notional_usdt, 0)} USDT</small></span>
          <span>{wall.change.replaceAll("_", " ")}<small style={{ display: "block", ...muted }}>Qty {number(wall.quantity, 3)}{wall.delta_quantity == null ? "" : " · Δ " + number(wall.delta_quantity, 3)}</small></span>
        </div>)}
        <p style={muted}>Tracks the five largest visible notional levels on each side and compares their quantities with the prior refresh. A disappearing level is not proof of execution; it may have been cancelled or moved.</p>
      </div>
        <b>Absorption watch</b>
        <div style={{ fontSize: 16, fontWeight: 800, marginTop: 8, color: String(data.absorption_watch).includes("POSSIBLE") ? "#fbbf24" : "#e5e7eb" }}>{String(data.absorption_watch || "UNAVAILABLE").replaceAll("_", " ")}</div>
        <p style={muted}>Heuristic watch only: aggressive flow is compared with short-term price movement. Confirm against repeated executions and replenishment; this is not a confirmed absorption signal.</p>
      </div>
      <div style={card}>
        <b>Recent executed trades</b>
        <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr 1fr", gap: 6, marginTop: 8, ...muted }}><span>Side</span><span>Price</span><span>Quantity</span></div>
        {trades.slice(0, 20).map((t, i) => <div key={String(t.trade_id || i)} style={{ display: "grid", gridTemplateColumns: "1fr 1fr 1fr", gap: 6, padding: "6px 0", borderTop: "1px solid #263244", fontSize: 12 }}>
          <b style={{ color: t.aggressor === "BUY" ? "#4ade80" : "#f87171" }}>{t.aggressor}</b><span>{number(t.price, 8)}</span><span>{number(t.quantity, 4)}</span>
        </div>)}
      </div>
    </>}
    <div style={muted}>Displayed depth is resting limit liquidity; executed trade flow is separate. Binance Demo and production data may differ. Live mode is public market data only and cannot place live orders.</div>
  </div>;
}
