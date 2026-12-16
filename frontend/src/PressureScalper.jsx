import { useEffect, useRef, useState } from "react";

const EMPTY_SETTINGS = {
  max_symbols: 10, depth_levels: 10, imbalance_threshold: 0.2,
  delta_threshold: 0.2, min_trade_quote_usdt: 1000,
  min_24h_quote_volume_usdt: 5000000,
  persistence_samples: 3, persistence_seconds: 0.5, sample_window_seconds: 3,
  auto_execution_enabled: false, leverage: 5, margin_allocation_pct: 1, max_slippage_pct: 0.25,
  take_profit_roi_pct: "", stop_loss_roi_pct: "", trailing_activation_roi_pct: "", trailing_stop_roi_pct: ""
};

const num = (value, digits = 2) => Number.isFinite(Number(value)) ? Number(value).toFixed(digits) : "--";
const money = value => Number.isFinite(Number(value)) ? Number(value).toLocaleString(undefined,{maximumFractionDigits:0}) : "--";

export default function PressureScalper({ api }) {
  const [status, setStatus] = useState(null);
  const [settings, setSettings] = useState(EMPTY_SETTINGS);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const settingsInitialized = useRef(false);

  async function refresh() {
    try {
      const result = await api("/api/pressure-scalper/status");
      setStatus(result);
      if (!settingsInitialized.current && result?.settings) {
        setSettings({...EMPTY_SETTINGS, ...result.settings});
        settingsInitialized.current = true;
      }
      setError("");
    } catch (e) { setError(e?.message || "Pressure Scalper API unavailable"); }
  }

  useEffect(() => {
    void refresh();
    const timer = setInterval(refresh, 1000);
    return () => clearInterval(timer);
  }, [api]);

  async function action(path, body) {
    setBusy(true); setError(""); setMessage("");
    try {
      const result = await api(path, body ? {method:"PUT",body:JSON.stringify(body)} : {method:"POST"});
      setStatus(result?.signals ? result : await api("/api/pressure-scalper/status"));
      setMessage(path.endsWith("/start") ? "Independent pressure feed started." : path.endsWith("/stop") ? "Pressure feed stopped." : "Settings saved.");
    } catch (e) { setError(e?.message || "Request failed"); }
    finally { setBusy(false); }
  }

  function update(key, value) {
    setSettings(prev => ({...prev,[key]:value}));
  }

  function saveSettings() {
    const payload = {...settings};
    for (const key of ["take_profit_roi_pct","stop_loss_roi_pct","trailing_activation_roi_pct","trailing_stop_roi_pct"]) {
      payload[key] = payload[key] === "" || payload[key] == null ? null : Number(payload[key]);
    }
    for (const key of ["max_symbols","depth_levels","persistence_samples","leverage"]) payload[key] = Number(payload[key]);
    for (const key of ["imbalance_threshold","delta_threshold","min_trade_quote_usdt","min_24h_quote_volume_usdt","persistence_seconds","sample_window_seconds","margin_allocation_pct","max_slippage_pct"]) payload[key] = Number(payload[key]);
    void action("/api/pressure-scalper/settings", payload);
  }

  const signals = status?.signals || [];
  const confirmedBuy = signals.filter(s=>s.confirmed && s.side==="BUY").length;
  const confirmedSell = signals.filter(s=>s.confirmed && s.side==="SELL").length;

  return <div className="page">
    <div className="page-header"><div><div className="eyebrow">INDEPENDENT STRATEGY · BINANCE USD-M DEMO</div><h1>Pressure Scalper</h1><p className="subtle">Order-book liquidity + actual aggressive trade flow. Independent of the nine-layer engine.</p></div>
      <span className={"status-pill "+(status?.running?"positive":"muted")}>{status?.running?"FEED RUNNING":"STOPPED"}</span>
    </div>
    <div className="stats-grid">
      <div className="stat-card"><small>Pairs monitored</small><strong>{status?.symbols?.length ?? 0} / 10</strong></div>
      <div className="stat-card"><small>Confirmed buy pressure</small><strong className="positive">{confirmedBuy}</strong></div>
      <div className="stat-card"><small>Confirmed sell pressure</small><strong className="negative">{confirmedSell}</strong></div>
      <div className="stat-card"><small>Open positions</small><strong>{status?.open_positions ?? 0}</strong></div>
    </div>
    <section className="panel">
      <div className="panel-heading"><div><h2>Market pressure scanner</h2><p className="subtle">Top 5 gainers + top 5 losers · rolling {status?.settings?.sample_window_seconds ?? 3}s trade-flow window</p></div>
        <div className="button-row"><button className="btn primary" disabled={busy||status?.running} onClick={()=>action("/api/pressure-scalper/start")}>Start feed</button><button className="btn secondary" disabled={busy||!status?.running} onClick={()=>action("/api/pressure-scalper/stop")}>Stop</button></div>
      </div>
      <div className="table-wrap"><table className="data-table"><thead><tr><th>Pair</th><th>Pressure</th><th>Book imbalance</th><th>Trade delta</th><th>Aggressive volume</th><th>Book age</th><th>State</th></tr></thead><tbody>
        {signals.length ? signals.map(s=><tr key={s.symbol}><td><b>{s.symbol}</b></td><td className={s.side==="BUY"?"positive":s.side==="SELL"?"negative":""}>{s.side||"NONE"}</td><td>{s.book_imbalance==null?"--":num(s.book_imbalance*100,1)+"%"}</td><td className={Number(s.trade_delta_quote)>=0?"positive":"negative"}>{s.trade_delta_quote==null?"--":money(s.trade_delta_quote)+" USDT"}</td><td>{s.trade_quote_volume==null?"--":money(s.trade_quote_volume)+" USDT"}</td><td>{s.book_age_ms==null?"--":s.book_age_ms+" ms"}</td><td>{s.confirmed?<b className="positive">CONFIRMED</b>:s.status?.replaceAll("_"," ")||"WAITING"}</td></tr>) : <tr><td colSpan="7">Start the feed to discover and monitor the top gainers and losers.</td></tr>}
      </tbody></table></div>
      <p className="subtle">A signal requires synchronized fresh depth, matching aggressive trade delta, minimum traded quote volume and consecutive persistence samples. A displayed order wall alone never triggers a trade.</p>
    </section>
    <section className="panel">
      <h2>Pressure detection &amp; trade management</h2>
      <div className="settings-grid">
        <label>Maximum pairs<input type="number" min="1" max="10" value={settings.max_symbols} onChange={e=>update("max_symbols",e.target.value)}/></label>
        <label>Depth levels<input type="number" min="1" max="50" value={settings.depth_levels} onChange={e=>update("depth_levels",e.target.value)}/></label>
        <label>Book imbalance threshold<input type="number" min="0.01" max="0.99" step="0.01" value={settings.imbalance_threshold} onChange={e=>update("imbalance_threshold",e.target.value)}/></label>
        <label>Trade delta threshold<input type="number" min="0.01" max="0.99" step="0.01" value={settings.delta_threshold} onChange={e=>update("delta_threshold",e.target.value)}/></label>
        <label>Minimum aggressive volume (USDT)<input type="number" min="0" value={settings.min_trade_quote_usdt} onChange={e=>update("min_trade_quote_usdt",e.target.value)}/></label>
        <label>Minimum 24h quote volume (USDT)<input type="number" min="0" value={settings.min_24h_quote_volume_usdt} onChange={e=>update("min_24h_quote_volume_usdt",e.target.value)}/></label>
        <label>Persistence samples<input type="number" min="1" max="20" value={settings.persistence_samples} onChange={e=>update("persistence_samples",e.target.value)}/></label>
        <label>Minimum pressure duration (seconds)<input type="number" min="0.1" max="3" step="0.1" value={settings.persistence_seconds} onChange={e=>update("persistence_seconds",e.target.value)}/></label>
        <label>Trade-flow window (seconds)<input type="number" min="0.5" max="15" step="0.5" value={settings.sample_window_seconds} onChange={e=>update("sample_window_seconds",e.target.value)}/></label>
      </div>
      <h3>Automatic Demo execution</h3>
      <div className="settings-grid">
        <label className="toggle-row"><input type="checkbox" checked={Boolean(settings.auto_execution_enabled)} onChange={e=>update("auto_execution_enabled",e.target.checked)}/> Enable automatic entries and exits (Demo only)</label>
        <label>Leverage (x)<input type="number" min="1" max="20" step="1" value={settings.leverage} onChange={e=>update("leverage",e.target.value)}/></label>
        <label>Margin allocation (% of available balance)<input type="number" min="0.1" max="10" step="0.1" value={settings.margin_allocation_pct} onChange={e=>update("margin_allocation_pct",e.target.value)}/></label>
        <label>Maximum entry slippage (%)<input type="number" min="0.01" max="2" step="0.01" value={settings.max_slippage_pct} onChange={e=>update("max_slippage_pct",e.target.value)}/></label>
      </div>
      <h3>Exit controls · ROI percentages</h3>
      <div className="settings-grid">
        <label>Take profit ROI (%)<input type="number" min="0.01" step="0.01" placeholder="Set later" value={settings.take_profit_roi_pct ?? ""} onChange={e=>update("take_profit_roi_pct",e.target.value)}/></label>
        <label>Stop loss ROI (%)<input type="number" min="0.01" step="0.01" placeholder="Set later" value={settings.stop_loss_roi_pct ?? ""} onChange={e=>update("stop_loss_roi_pct",e.target.value)}/></label>
        <label>Trailing activation ROI (%)<input type="number" min="0.01" step="0.01" placeholder="Set later" value={settings.trailing_activation_roi_pct ?? ""} onChange={e=>update("trailing_activation_roi_pct",e.target.value)}/></label>
        <label>Trailing stop distance ROI (%)<input type="number" min="0.01" step="0.01" placeholder="Set later" value={settings.trailing_stop_roi_pct ?? ""} onChange={e=>update("trailing_stop_roi_pct",e.target.value)}/></label>
      </div>
      <button className="btn primary" disabled={busy} onClick={saveSettings}>Save pressure settings</button>
      <p className="subtle">TP, SL and trailing-stop fields are included for the strategy. Automatic entries remain blocked until TP and SL ROI values are configured, the server Demo execution flag is enabled, and verified Supabase risk storage is available. The engine uses the protected Demo order lifecycle; live trading is not supported.</p>
    </section>
    {error&&<div className="alert error">{error}</div>}
    {message&&<div className="alert success">{message}</div>}
    {status?.execution_status&&<div className="alert warning">Execution gate: {status.execution_status.replaceAll("_"," ")}</div>}
  </div>;
}
