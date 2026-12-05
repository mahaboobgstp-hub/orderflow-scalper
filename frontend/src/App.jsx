import { useEffect, useMemo, useState } from "react";

const NAV = [
  { key: "dashboard", label: "Dashboard", icon: "⌂" },
  { key: "marketdata", label: "Feed Monitor", icon: "⌁" },
  { key: "testcenter", label: "Test Center", icon: "▣" },
  { key: "activity", label: "Live Activity", icon: "◷" },
  { key: "positions", label: "Positions & Trades", icon: "▤" },
  { key: "watchlist", label: "Watchlist", icon: "☆" },
  { key: "controls", label: "Controls & Settings", icon: "⚙" },
];
const CONFIG_FIELDS = [
  ["risk_per_trade_pct", "Risk per trade (%)", 0.01, 5, 0.01],
  ["initial_stop_loss_pct", "Demo initial stop loss (%)", 0.05, 20, 0.05],
  ["max_daily_loss_pct", "Daily loss limit (%)", 0.1, 20, 0.1],
  ["max_open_positions", "Maximum open positions", 1, 50, 1],
  ["max_leverage", "Maximum leverage", 1, 5, 1],
  ["max_total_exposure_pct", "Max total exposure (%)", 1, 100, 1],
  ["max_position_notional_pct", "Max single-position notional (%)", 1, 100, 1],
  ["max_total_open_risk_pct", "Max aggregate stop risk (%)", 0.1, 20, 0.1],
  ["max_trades_per_day", "Max trades per day", 1, 500, 1],
  ["max_consecutive_losses", "Loss streak limit", 1, 20, 1],
  ["min_risk_reward", "Minimum risk/reward", 0.1, 20, 0.1],
  ["cooldown_seconds", "Cooldown (seconds)", 0, 86400, 30],
  ["trailing_stop_pct", "Trailing stop distance (%)", 0.05, 50, 0.05],
  ["trailing_take_profit_activation_pct", "Trailing TP activation (%)", 0.05, 50, 0.05],
  ["trailing_take_profit_pct", "Trailing TP distance (%)", 0.05, 50, 0.05],
  ["min_opportunity_score", "Minimum opportunity score", 0, 100, 1],
  ["min_liquidity_usd", "Minimum liquidity (USD)", 0, 10000000000, 1000],
  ["min_24h_volume_usd", "Minimum 24h volume (USD)", 0, 10000000000, 10000],
  ["scanner_interval_seconds", "Scanner interval (seconds)", 5, 600, 5],
  ["max_watchlist_symbols", "Maximum watchlist symbols", 1, 200, 1],
];
const EMPTY = "--";
const timeText = (v) => v ? new Date(typeof v === "number" && v < 1e12 ? v * 1000 : v).toLocaleTimeString() : "--";
const labelEvent = (e) => String(e?.event || e?.type || e?.name || "event").replaceAll("_", " ");
const value = (v) => v == null ? EMPTY : v;
const money = (v) => Number.isFinite(Number(v)) ? Number(v).toLocaleString(undefined,{style:"currency",currency:"USD",maximumFractionDigits:2}) : EMPTY;

export default function App() {
  const [page, setPage] = useState("dashboard");
  const [apiBase, setApiBase] = useState(localStorage.getItem("ofs_api") || "");
  const [token, setToken] = useState(localStorage.getItem("ofs_token") || "");
  const [connected, setConnected] = useState(false);
  const [health, setHealth] = useState(null);
  const [marketObs, setMarketObs] = useState(null);
  const [diagnostics, setDiagnostics] = useState(null);
  const [exchanges, setExchanges] = useState(null);
  const [paper, setPaper] = useState(null);
  const [history, setHistory] = useState(null);
  const [testSession, setTestSession] = useState(null);
  const [testOrders, setTestOrders] = useState(null);
  const [decisionStatus, setDecisionStatus] = useState(null);
  const [persistenceStatus, setPersistenceStatus] = useState(null);
  const [riskStatus, setRiskStatus] = useState(null);
  const [demoStatus, setDemoStatus] = useState(null);
  const [demoAccount, setDemoAccount] = useState(null);
  const [demoAccountError, setDemoAccountError] = useState("");
  const [demoAccountLoading, setDemoAccountLoading] = useState(false);
  const [control, setControl] = useState(null);
  const [events, setEvents] = useState([]);
  const [scanner, setScanner] = useState(null);
  const [imbalanceSymbol, setImbalanceSymbol] = useState("BTCUSDT");
  const [imbalanceAnalysis, setImbalanceAnalysis] = useState(null);
  const [imbalanceLoading, setImbalanceLoading] = useState(false);
  const [imbalanceError, setImbalanceError] = useState("");
  const [liquidityAnalysis, setLiquidityAnalysis] = useState(null);
  const [liquidityLoading, setLiquidityLoading] = useState(false);
  const [liquidityError, setLiquidityError] = useState("");
  const [phaseCScanner, setPhaseCScanner] = useState(null);
  const [configDraft, setConfigDraft] = useState({});
  const [symbolInput, setSymbolInput] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [refreshingEvidence, setRefreshingEvidence] = useState(false);
  const [evidenceLastUpdated, setEvidenceLastUpdated] = useState(null);
  const [evidenceRefreshSummary, setEvidenceRefreshSummary] = useState(null);
  const [activityFilter, setActivityFilter] = useState("ALL");
  const base = apiBase.trim().replace(/\/$/, "");

  async function api(path, options = {}) {
    if (!base) throw new Error("Enter your backend API URL in Controls & Settings.");
    const headers = { ...(options.headers || {}) };
    if (options.body) headers["Content-Type"] = "application/json";
    if (token) headers["X-Control-Token"] = token;
    const response = await fetch(base + path, { ...options, headers });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || data.message || "API request failed (" + response.status + ")");
    return data;
  }

  async function refreshImbalance(symbol = imbalanceSymbol) {
    const normalized = String(symbol || "").trim().toUpperCase();
    if (!base || !normalized) return;
    setImbalanceLoading(true); setImbalanceError("");
    try {
      const result = await api(`/api/imbalance/binance/${encodeURIComponent(normalized)}?levels=20`);
      setImbalanceAnalysis(result);
      setImbalanceSymbol(normalized);
    } catch (error) {
      setImbalanceAnalysis(null);
      setImbalanceError(error?.message || "Order-book imbalance is not available for this symbol yet.");
    } finally { setImbalanceLoading(false); }
  }

  async function refreshLiquidity(symbol = imbalanceSymbol) {
    const normalized = String(symbol || "").trim().toUpperCase();
    if (!base || !normalized) return;
    setLiquidityLoading(true); setLiquidityError("");
    try {
      const result = await api(`/api/liquidity-zones/binance/${encodeURIComponent(normalized)}?lookback_seconds=300&limit=500`);
      setLiquidityAnalysis(result);
    } catch (error) {
      setLiquidityAnalysis(null);
      setLiquidityError(error?.message || "Liquidity breakout evidence is not available for this symbol yet.");
    } finally { setLiquidityLoading(false); }
  }

  async function refreshAll() {
    if (!base) {
      setConnected(false);
      setEvidenceRefreshSummary({ ok: false, message: "Refresh not completed: backend API URL is missing.", errors: ["Backend API URL is not configured."] });
      setEvidenceLastUpdated(new Date());
      return;
    }
    setRefreshingEvidence(true);
    const endpointNames = ["Backend health", "Monitoring diagnostics", "Exchange status", "Paper account", "Control status", "Control event log", "Trade history", "Monitoring event log", "Validation session", "Simulated orders", "Decision engine", "Persistence & recovery", "Risk status", "Market-feed observability", "Binance Demo execution readiness"];
    try {
      const results = await Promise.allSettled([
        api("/health"), api("/api/monitoring/diagnostics"), api("/api/exchanges/status"),
        api("/api/paper/account"), api("/api/control/status"), api("/api/control/events"),
        api("/api/paper/history?limit=50"), api("/api/monitoring/events?limit=100"),
        api("/api/paper/validation/status"), api("/api/paper/orders"), api("/api/decision-engine/status"), api("/api/paper/persistence/status"), api("/api/risk/status"), api("/api/market-data/observability"), api("/api/phase6-demo/status?symbol=BTCUSDT")
      ]);
      const [h,d,x,p,controlStatus,controlLog,tradeHistory,monitorLog,validation,orders,decision,persist,risk,feed,demo] = results;
      if (h.status === "fulfilled") { setHealth(h.value); setConnected(true); } else { setHealth(null); setConnected(false); }
      setDiagnostics(d.status==="fulfilled" ? d.value : null);
      setExchanges(x.status==="fulfilled" ? x.value : null);
      setPaper(p.status==="fulfilled" ? p.value : null);
      if (controlStatus.status==="fulfilled") { setControl(controlStatus.value); setConfigDraft(prev => Object.keys(prev).length ? prev : (controlStatus.value.config || {})); }
      const controlEvents=controlLog.status==="fulfilled" ? controlLog.value.events || [] : [];
      const monitoringEvents=monitorLog.status==="fulfilled" ? (monitorLog.value.events || []).filter(evt=>evt.event!=="http_request") : [];
      setEvents([...controlEvents,...monitoringEvents].sort((a,b)=>(b.timestamp||0)-(a.timestamp||0)).slice(0,100));
      setHistory(tradeHistory.status==="fulfilled" ? tradeHistory.value : null);
      setTestSession(validation.status==="fulfilled" ? validation.value : null);
      setTestOrders(orders.status==="fulfilled" ? orders.value : null);
      setDecisionStatus(decision.status==="fulfilled" ? decision.value : null);
      setPersistenceStatus(persist.status==="fulfilled" ? persist.value : null);
      setRiskStatus(risk.status==="fulfilled" ? risk.value : null);
      setMarketObs(feed.status==="fulfilled" ? feed.value : null);
      setDemoStatus(demo.status==="fulfilled" ? demo.value : null);
      const selectedEntryMode = controlStatus.status==="fulfilled" ? controlStatus.value?.config?.entry_mode : null;
      if (selectedEntryMode === "AUTONOMOUS_DEMO") {
        setDemoAccountLoading(true);
        try {
          const accountSnapshot = await api("/api/phase6-demo/positions");
          if (accountSnapshot?.mode !== "BINANCE_FUTURES_DEMO_ONLY" || !accountSnapshot?.account) throw new Error("Backend did not return a verified Binance Futures Demo account snapshot.");
          setDemoAccount(accountSnapshot);
          setDemoAccountError("");
        } catch (accountError) {
          setDemoAccount(null);
          setDemoAccountError(accountError?.message || "Binance Futures Demo account data is unavailable.");
        } finally { setDemoAccountLoading(false); }
      } else {
        setDemoAccount(null); setDemoAccountError(""); setDemoAccountLoading(false);
      }
      if (feed.status === "fulfilled") {
        const activeBooks = Object.keys(feed.value?.unified_market_data?.books || {}).filter(key => key.startsWith("binance:"));
        const selected = activeBooks.includes("binance:" + imbalanceSymbol) ? imbalanceSymbol : (activeBooks[0]?.split(":")[1] || "");
        if (selected) {
          void refreshImbalance(selected);
          void refreshLiquidity(selected);
        }
      }
      const failed = results.map((result,index) => result.status === "rejected" ? endpointNames[index] + ": " + (result.reason?.message || "request failed") : null).filter(Boolean);
      setEvidenceLastUpdated(new Date());
      setEvidenceRefreshSummary({ ok: failed.length === 0, message: failed.length === 0 ? "Refresh completed successfully. All 15 evidence requests returned data." : "Refresh completed with " + failed.length + " failed request(s). Successful sections were updated.", errors: failed });
    } catch (error) {
      setEvidenceLastUpdated(new Date());
      setEvidenceRefreshSummary({ ok: false, message: "Refresh failed: " + (error?.message || "unexpected error"), errors: [error?.message || "Unexpected error"] });
    } finally {
      setRefreshingEvidence(false);
    }
  }

  async function refreshScanner() {
    if (!base) return;
    try { const result = await api("/api/scanner/coins?include_rejected=false"); setScanner(result); }
    catch { setScanner(null); }
  }

  async function refreshPhaseCScanner() {
    if (!base) return;
    try { setPhaseCScanner(await api("/api/scanner/opportunities?min_score=0&min_volume_usdt=5000000&max_spread_pct=0.12&include_filtered=false")); }
    catch { setPhaseCScanner(null); }
  }

  useEffect(() => {
    localStorage.setItem("ofs_api", apiBase);
    localStorage.setItem("ofs_token", token);
    refreshAll();
    refreshScanner();
    refreshPhaseCScanner();
    const timer = setInterval(refreshAll, 10000);
    const scanTimer = setInterval(refreshScanner, 45000);
    const phaseCTimer = setInterval(refreshPhaseCScanner, 45000);
    return () => { clearInterval(timer); clearInterval(scanTimer); clearInterval(phaseCTimer); };
  }, [apiBase, token]);

  async function command(cmd) {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/engine", { method:"POST", body:JSON.stringify({command:cmd}) });
      setNotice(cmd === "EMERGENCY_HALT" ? ("Emergency risk halt activated. Persistent storage: " + (result.risk_kill_switch_persisted ? "confirmed" : "not confirmed; active in memory only") + ". Existing paper-position monitoring remains running.") : (result.message || "Command accepted."));
      await refreshAll();
    } catch (e) { setNotice(e.message); }
    finally { setBusy(false); }
  }
  async function resetEmergencyRiskHalt() {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/risk/kill-switch/reset", { method:"POST" });
      setNotice(result.reset ? "Emergency risk halt reset. Engine remains stopped until manually started." : "Reset response received.");
      await refreshAll();
    } catch (e) { setNotice(e.message); }
    finally { setBusy(false); }
  }

  async function saveConfig() {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/config", { method:"PUT", body:JSON.stringify({config:configDraft}) });
      setNotice(result.message || "Configuration response received.");
      setControl((prev) => ({...prev, config:result.config}));
    } catch(e) { setNotice(e.message); }
    finally { setBusy(false); }
  }
  async function addCoin() {
    const symbol=symbolInput.trim().toUpperCase();
    if (!symbol) return;
    setBusy(true);
    try { const r=await api("/api/control/watchlist/add",{method:"POST",body:JSON.stringify({symbol})}); setControl(prev=>({...prev,watchlist:r.watchlist})); setSymbolInput(""); setNotice(symbol+" added to watchlist."); }
    catch(e){setNotice(e.message)} finally {setBusy(false)}
  }
  async function removeCoin(symbol) {
    setBusy(true);
    try { const r=await api("/api/control/watchlist/remove",{method:"POST",body:JSON.stringify({symbol})}); setControl(prev=>({...prev,watchlist:r.watchlist})); setNotice(symbol+" removed."); }
    catch(e){setNotice(e.message)} finally {setBusy(false)}
  }

  const isDemoMode = control?.config?.entry_mode === "AUTONOMOUS_DEMO";
  const openPositions = isDemoMode
    ? (demoAccount?.positions || []).map(p => ({...p, side: Number(p.positionAmt||0)>0?"long":"short", quantity:Math.abs(Number(p.positionAmt||0)), entry_price:p.entryPrice, mark_price:p.markPrice, unrealized_pnl:p.unRealizedProfit}))
    : (paper?.positions || []);
  const closed = isDemoMode ? (demoAccount?.closed_trades || []) : (history?.closed_trades || []);
  const demoRealizedPnl = isDemoMode ? (demoAccount?.closed_trades || []).reduce((sum,t)=>sum+Number(t.net_pnl||0),0) : 0;
  const totalPnl = isDemoMode ? demoRealizedPnl + Number(demoAccount?.account?.total_unrealized_profit || 0) : Number(paper?.realized_pnl || 0) + Number(paper?.unrealized_pnl || 0);
  const engineLabel = control?.engine_state || "UNKNOWN";
  const isLiveFeed = Boolean(exchanges && Object.values(exchanges).some(x=>x?.connected || x?.status==="connected"));
  const opportunities = scanner?.markets || scanner?.coins || scanner?.results || scanner?.data || [];
  const displayEvents = useMemo(()=>events.slice(0,60),[events]);

  function header(title, subtitle) {
    return <div className="page-heading"><div><p className="eyebrow">ORDERFLOW SCALPER · OPERATOR CONSOLE</p><h1>{title}</h1><p className="subtitle">{subtitle}</p></div><div className="live-badge"><span className={connected?"dot green":"dot red"}/>{connected?"API CONNECTED":"API OFFLINE"}</div></div>;
  }
  function stat(label, val, foot, tone="") {
    return <div className="stat-card"><span className="stat-label">{label}</span><strong className={tone}>{value(val)}</strong><small>{foot || ""}</small></div>;
  }
  async function validationCommand(action) {
    setBusy(true); setNotice("");
    const endpoint={START:"/api/paper/validation/start",PAUSE:"/api/paper/validation/pause",RESUME:"/api/paper/validation/resume",STOP:"/api/paper/validation/stop"}[action];
    try { const result=await api(endpoint,{method:"POST"}); setTestSession(result); setNotice("Paper validation session: "+(result.state||action)); await refreshAll(); }
    catch(e){setNotice(e.message)} finally {setBusy(false)}
  }
  function renderTestCenter() {
    const decisions=decisionStatus?.runtime?.recent_decisions || [];
    const last=decisions.length ? decisions[decisions.length-1] : null;
    const orderList=testOrders?.orders || testOrders?.data?.orders || [];
    const sessionEvents=testSession?.events || [];
    const layerEntries=last?.layers ? Object.entries(last.layers) : [];
    const fmtDate=(v)=>v ? new Date(v).toLocaleString() : "--";
    return <>
      {header("Test Center","Observe actual paper-session events, orders, decisions, risk and recovery data")}
      <div className="status-strip"><span className="status-chip paper">PAPER ONLY</span><span className="status-chip">{testSession?.state || "SESSION STATUS UNAVAILABLE"}</span><span className="subtle">No live exchange orders are possible from this console.</span></div>
      <div className="stats-grid">
        {stat("Validation Session",testSession?.state || "Unavailable","Controller status")}
        {stat("Trades Started",testSession?.trades_started ?? "--","Session entry count")}
        {stat("Closed Session Trades",testSession?.closed_trades ?? "--","Session tracked exits")}
        {stat("Session Realized P&L",money(testSession?.realized_pnl),"Controller-reported value")}
      </div>
      <div className="panel"><div className="panel-title"><h2>Controlled Paper Session</h2><span className="subtle">Session controls only</span></div>
        <div className="control-buttons">
          <button className="btn primary" onClick={()=>validationCommand("START")} disabled={busy||!connected||testSession?.state==="ACTIVE"}>Start Session</button>
          <button className="btn warn" onClick={()=>validationCommand("PAUSE")} disabled={busy||testSession?.state!=="ACTIVE"}>Pause</button>
          <button className="btn secondary" onClick={()=>validationCommand("RESUME")} disabled={busy||testSession?.state!=="PAUSED"}>Resume</button>
          <button className="btn danger" onClick={()=>validationCommand("STOP")} disabled={busy||!["ACTIVE","PAUSED"].includes(testSession?.state)}>Stop Session</button>
          <button className="btn secondary" onClick={refreshAll} disabled={busy||refreshingEvidence}>{refreshingEvidence ? "Refreshing Evidence…" : "Refresh Evidence"}</button>
        </div>
        <div className="evidence-refresh-feedback" style={{marginTop:12,padding:12,borderRadius:10,border:"1px solid var(--border, #334155)",background:"var(--panel-soft, #0f1c2d)"}} role="status" aria-live="polite">
          <strong>{refreshingEvidence ? "Refresh in progress" : evidenceRefreshSummary ? (evidenceRefreshSummary.ok ? "Refresh successful" : "Refresh completed with issues") : "Refresh evidence status"}</strong>
          <div style={{marginTop:6}}>{refreshingEvidence ? "Requesting live evidence from backend endpoints…" : evidenceRefreshSummary?.message || "Tap Refresh Evidence to fetch and verify the latest test evidence."}</div>
          {evidenceLastUpdated && <div style={{marginTop:6,opacity:.8}}>Last refresh attempt: {evidenceLastUpdated.toLocaleString()}</div>}
          {evidenceRefreshSummary?.errors?.length > 0 && <ul style={{marginTop:8,marginBottom:0,paddingLeft:20}}>{evidenceRefreshSummary.errors.map((err,i)=><li key={i}>{err}</li>)}</ul>}
        </div>
        <div className="notice warning">Starting a session enables the controlled paper-validation runtime. This is not live trading. Do not start until we explicitly begin the test phase.</div>
        <div className="diagnostic">{JSON.stringify(testSession?.config || {},null,2)}</div>
      </div>
      <div className="split-grid">
        <div className="panel"><h2>Actual Simulated Orders</h2><p className="subtle">Read-only records returned by the paper simulator</p>
          {!testOrders ? <div className="empty-state">Order records unavailable or API not connected.</div> : orderList.length===0 ? <div className="empty-state">No simulator orders recorded.</div> : orderList.slice().reverse().map((o,i)=><div className="list-row" key={o.order_id||i}><div><b>{o.symbol} · {String(o.side||"").toUpperCase()}</b><small>{o.status} · {fmtDate(o.created_at_ms)}</small></div><div className="align-right"><b>{value(o.quantity)}</b><small>Entry {value(o.entry_price)} · {o.leverage}x</small></div></div>)}
        </div>
        <div className="panel"><h2>Paper Account Snapshot</h2>{paper ? <pre className="diagnostic">{JSON.stringify({cash_balance:paper.cash_balance,equity:paper.equity,realized_pnl:paper.realized_pnl,unrealized_pnl:paper.unrealized_pnl,open_position_count:paper.open_position_count},null,2)}</pre> : <div className="empty-state">Account snapshot unavailable.</div>}</div>
      </div>
      <div className="panel"><div className="panel-title"><h2>Nine-Layer Decision Trace</h2><span className="subtle">Latest runtime decision, if available</span></div>
        {!last ? <div className="empty-state">No recent decision trace returned by runtime yet.</div> : <><div className="list-row"><b>{last.symbol} · {last.decision}</b><span className="status-chip">{last.score ?? "--"} score</span></div><div className="layer-grid">{layerEntries.map(([key,l])=><div className="layer-card" key={key}><b>{key.replaceAll("_"," ")}</b><span className="status-chip">{l.direction||"N/A"}</span><small>Score: {l.score??"--"} · Confidence: {l.confidence??"--"}</small><p>{(l.reasons||[]).join(" | ")||"No reason detail"}</p></div>)}</div><pre className="diagnostic">{JSON.stringify(last,null,2)}</pre></>}
      </div>
      <div className="split-grid">
        <div className="panel"><h2>Risk Monitor</h2>{riskStatus?<pre className="diagnostic">{JSON.stringify(riskStatus,null,2)}</pre>:<div className="empty-state">Risk status unavailable.</div>}</div>
        <div className="panel"><h2>Persistence & Recovery</h2>{persistenceStatus?<pre className="diagnostic">{JSON.stringify(persistenceStatus,null,2)}</pre>:<div className="empty-state">Persistence diagnostics unavailable.</div>}</div>
      </div>
      <div className="panel"><h2>Session Event Timeline</h2>{sessionEvents.length===0?<div className="empty-state">No controlled-session events reported yet.</div>:sessionEvents.slice().reverse().map((e,i)=><div className="event-row full" key={i}><span className="event-time">{e.at?fmtDate(e.at):"--"}</span><b>{e.event||"Session event"}</b><small>{JSON.stringify(e.data||{})}</small></div>)}</div>
    </>;
  }
  function renderMarketData() {
    const payload=marketObs||{};
    const summary=payload.summary||{};
    const unified=payload.unified_market_data||{};
    const adapterList=payload.exchange_connections?.exchanges||[];
    const books=unified.books||{};
    const bookSymbols=Object.keys(books).filter(key=>key.startsWith("binance:")).map(key=>key.split(":")[1]).sort();
    const primary=payload.primary_binance_demo_stream||{};
    const primaryStale=primary.stale??(primary.last_event_age_seconds==null||primary.last_event_age_seconds>(primary.stale_after_seconds??3));
    const healthy=(x)=>x.connected && x.last_message_age_seconds!=null && x.last_message_age_seconds<= (unified.stale_after_seconds||3);
    const layer3=liquidityAnalysis?.layer3_evaluation||{};
    const liquidityZones=liquidityAnalysis?.zones||[];
    return <>{header("Live Market & Feed Monitor","Read-only diagnostics: feed connectivity, freshness, book sync and integrity")}
      <div className="stats-grid">
        {stat("Connected Feeds",summary.healthy_feed_count??0,"Fresh messages within stale threshold")}
        {stat("Synchronized Books",summary.synchronized_book_count??0,"Fresh synchronized books")}
        {stat("Unified Books",summary.unified_book_count??0,"Book entries currently tracked")}
        {stat("Feed Errors",summary.feed_errors??0,"Adapters reporting errors")}
        {stat("Active Order Books",bookSymbols.length,"All active Binance symbols · no 20-symbol cap")}
        {stat("Scanner Candidates",scanner?.candidate_count??"--","Full scanner result count")}
      </div>
      <div className="panel"><div className="panel-title"><h2>Safety & Runtime Boundary</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
        <div className="list-row"><b>Market data mode</b><span>{payload.mode||"Unknown"}</span></div>
        <div className="list-row"><b>Real exchange execution</b><span className="negative">Disabled</span></div>
        <div className="list-row"><b>Primary Binance demo book</b><span>{primary.synchronized&&!primaryStale?"SYNCHRONIZED & FRESH":primary.synchronized&&primaryStale?"SYNCHRONIZED / STALE":primary.connected?"CONNECTED / WAITING FOR SYNC":"NOT CONNECTED"}</span></div>
        <div className="list-row"><b>Binance demo last update ID</b><span>{value(payload.primary_binance_demo_stream?.last_update_id)}</span></div>
        <div className="list-row"><b>Primary stream freshness</b><span className={"status-chip "+(primaryStale?"bad":"good")}>{primaryStale?"STALE":"FRESH"} · {primary.last_event_age_seconds==null?"--":primary.last_event_age_seconds+"s age"}</span></div>
        <div className="list-row"><b>Connected for</b><span>{primary.connected_duration_seconds==null?"--":primary.connected_duration_seconds+"s"}</span></div>
        <div className="list-row"><b>Synchronized for</b><span>{primary.synchronized_duration_seconds==null?"--":primary.synchronized_duration_seconds+"s"}</span></div>
        <div className="list-row"><b>Connection attempts / successes</b><span>{primary.connection_attempt_count??0} / {primary.successful_connection_count??0}</span></div>
        <div className="list-row"><b>Reconnects / recoveries</b><span>{primary.reconnect_count??0} / {primary.recovery_count??0}</span></div>
        <div className="list-row"><b>Last recovery</b><span>{primary.last_recovery_age_seconds==null?"Never":primary.last_recovery_age_seconds+"s ago"}</span></div>
        <div className="list-row"><b>REST snapshots loaded</b><span>{primary.snapshot_count??0}</span></div>
        <div className="list-row"><b>Last disconnect reason</b><span>{primary.last_disconnect_reason||"None recorded"}</span></div>
        <div className="list-row"><b>Sequence gaps</b><span className={payload.primary_binance_demo_stream?.sequence_gap_count?"negative":""}>{payload.primary_binance_demo_stream?.sequence_gap_count??0}</span></div>
        <div className="list-row"><b>Depth events received</b><span>{payload.primary_binance_demo_stream?.messages_received??0}</span></div>
        <div className="list-row"><b>Primary stream error</b><span>{payload.primary_binance_demo_stream?.last_error||"None reported"}</span></div>
        <div className="list-row"><b>Safety</b><span>{payload.summary?.safety||"PUBLIC FEEDS ONLY"}</span></div>
      </div>
      <div className="panel"><div className="panel-title"><h2>Exchange Feed Connections</h2></div>
        {adapterList.length===0?<div className="empty-state">No exchange feed diagnostics available. Connect to backend and refresh.</div>:adapterList.map(x=><div className="event-row full" key={x.exchange}>
          <b>{String(x.exchange||"Exchange").toUpperCase()}</b><span className={"status-chip "+(healthy(x)?"paper":"")}>{x.connected?"CONNECTED":"DISCONNECTED"}</span>
          <small>Enabled {String(x.enabled)} · Symbol {x.symbol} · Message age {x.last_message_age_seconds==null?"--":x.last_message_age_seconds+"s"} · Reconnects {x.reconnect_count??0}</small>
          <small>Error: {x.last_error||"None"}</small>
        </div>)}
      </div>
      <div className="panel"><div className="panel-title"><h2>Unified Order Books</h2></div>
        {Object.keys(books).length===0?<div className="empty-state">No normalized books received yet. This is a live status, not simulated sample data.</div>:Object.entries(books).map(([key,b])=><div className="decision-card" key={key}>
          <div className="decision-head"><b>{key}</b><span className={"status-chip "+(b.synchronized&&!b.stale?"paper":"")}>{b.synchronized&&!b.stale?"SYNCED & FRESH":b.stale?"STALE":"UNSYNCHRONIZED"}</span></div>
          <div className="decision-metrics"><span>Sequence <b>{value(b.sequence)}</b></span><span>Age <b>{b.age_seconds==null?"--":b.age_seconds+"s"}</b></span><span>Spread <b>{b.spread==null?"--":b.spread}</b></span><span>Top-10 Imbalance <b>{b.imbalance_top10==null?"--":(b.imbalance_top10*100).toFixed(1)+"%"}</b></span></div>
          <div className="decision-metrics"><span>Best Bid <b>{value(b.best_bid)}</b></span><span>Best Ask <b>{value(b.best_ask)}</b></span><span>Bid Depth <b>{b.bid_depth_top10??"--"}</b></span><span>Ask Depth <b>{b.ask_depth_top10??"--"}</b></span></div>
          <div className="decision-outcome">Integrity: {b.integrity_error||"No error reported"}</div>
        </div>)}
      </div>
      <div className="panel"><div className="panel-title"><h2>Order Book Imbalance</h2><span className="subtle">Live analysis · synchronized books only</span></div>
        <div className="control-buttons">
          <label>Binance Demo symbol <select value={bookSymbols.includes(imbalanceSymbol)?imbalanceSymbol:(bookSymbols[0]||imbalanceSymbol)} onChange={e=>{setImbalanceSymbol(e.target.value);refreshImbalance(e.target.value);}}>
            {bookSymbols.length===0?<option value={imbalanceSymbol}>{imbalanceSymbol}</option>:bookSymbols.map(symbol=><option key={symbol} value={symbol}>{symbol}</option>)}
          </select></label>
          <button className="btn secondary" onClick={()=>refreshImbalance(bookSymbols.includes(imbalanceSymbol)?imbalanceSymbol:(bookSymbols[0]||imbalanceSymbol))} disabled={imbalanceLoading||!connected}>{imbalanceLoading?"Analyzing…":"Analyze / Refresh"}</button>
        </div>
        {imbalanceError?<div className="notice warning">{imbalanceError}</div>:!imbalanceAnalysis?<div className="empty-state">Select an active synchronized order book and tap Analyze / Refresh. The detector will refuse stale or unsynchronized books.</div>:<>
          <div className="status-strip"><b>{imbalanceAnalysis.symbol}</b><span className={"status-chip "+(imbalanceAnalysis.classification==="BUY_PRESSURE"?"paper":imbalanceAnalysis.classification==="SELL_PRESSURE"?"negative":"")}>{imbalanceAnalysis.classification}</span><span className="status-chip">Quality {imbalanceAnalysis.quality?.score??"--"}/100</span><span className="subtle">{imbalanceAnalysis.levels_used?.bids??0} bid / {imbalanceAnalysis.levels_used?.asks??0} ask levels</span></div>
          <div className="decision-metrics"><span>Weighted imbalance <b>{imbalanceAnalysis.metrics?.weighted_imbalance==null?"--":(imbalanceAnalysis.metrics.weighted_imbalance*100).toFixed(2)+"%"}</b></span><span>Raw imbalance <b>{imbalanceAnalysis.metrics?.raw_imbalance==null?"--":(imbalanceAnalysis.metrics.raw_imbalance*100).toFixed(2)+"%"}</b></span><span>Top of book <b>{imbalanceAnalysis.metrics?.top_of_book_imbalance==null?"--":(imbalanceAnalysis.metrics.top_of_book_imbalance*100).toFixed(2)+"%"}</b></span><span>Pressure score <b>{imbalanceAnalysis.metrics?.pressure_score??"--"}</b></span></div>
          <div className="decision-metrics"><span>Bid quantity <b>{imbalanceAnalysis.metrics?.raw_bid_quantity??"--"}</b></span><span>Ask quantity <b>{imbalanceAnalysis.metrics?.raw_ask_quantity??"--"}</b></span><span>Persistence <b>{imbalanceAnalysis.persistence?.current_pressure_persistence==null?"--":(imbalanceAnalysis.persistence.current_pressure_persistence*100).toFixed(1)+"%"}</b></span><span>Samples <b>{imbalanceAnalysis.persistence?.samples??0}</b></span></div>
          <h3 className="subsection-title">Price-Grouped Imbalance · All Supported Increments</h3>
          <div className="table-wrap"><table><thead><tr><th>Price increment</th><th>Bid quantity</th><th>Ask quantity</th><th>Imbalance</th><th>Bid buckets</th><th>Ask buckets</th></tr></thead><tbody>{(imbalanceAnalysis.price_grouping||[]).map(group=><tr key={group.increment}><td>{group.increment}</td><td>{group.bid_quantity}</td><td>{group.ask_quantity}</td><td>{(Number(group.imbalance)*100).toFixed(2)}%</td><td>{group.bid_bucket_count}</td><td>{group.ask_bucket_count}</td></tr>)}</tbody></table></div>
          <p className="subtle">Descriptive market-depth evidence only; not a standalone entry signal. Stale, crossed, invalid or unsynchronized books are rejected.</p>
        </>}
      </div>

      <div className="panel"><div className="panel-title"><h2>Liquidity Breakout · Layer 3</h2><span className="subtle">Live Binance Futures Demo trades + synchronized book · read-only</span></div>
        <div className="control-buttons">
          <label>Binance Demo symbol <select value={bookSymbols.includes(imbalanceSymbol)?imbalanceSymbol:(bookSymbols[0]||imbalanceSymbol)} onChange={e=>{setImbalanceSymbol(e.target.value);refreshImbalance(e.target.value);refreshLiquidity(e.target.value);}}>
            {bookSymbols.length===0?<option value={imbalanceSymbol}>{imbalanceSymbol}</option>:bookSymbols.map(symbol=><option key={symbol} value={symbol}>{symbol}</option>)}
          </select></label>
          <button className="btn secondary" onClick={()=>refreshLiquidity(bookSymbols.includes(imbalanceSymbol)?imbalanceSymbol:(bookSymbols[0]||imbalanceSymbol))} disabled={liquidityLoading||!connected}>{liquidityLoading?"Analyzing…":"Analyze / Refresh"}</button>
        </div>
        {liquidityError?<div className="notice warning">{liquidityError}</div>:!liquidityAnalysis?<div className="empty-state">Waiting for a synchronized Binance Demo order book and recent trade tape.</div>:<>
          <div className="stats-grid">
            {stat("Layer 3 Score",layer3.available?(layer3.score??0):"--","Directional evidence · -100 to +100",layer3.direction==="BUY"?"positive":layer3.direction==="SELL"?"negative":"")}
            {stat("Direction",layer3.available?(layer3.direction||"NEUTRAL"):"UNAVAILABLE","Breakout classification")}
            {stat("Liquidity Zones",liquidityAnalysis.zone_count??0,"Trade-derived price clusters")}
            {stat("Breakout Candidates",layer3.data?.breakout_candidate_count??0,"Across all detected zones")}
          </div>
          <div className="status-strip"><b>{liquidityAnalysis.symbol}</b><span className={"status-chip "+(layer3.direction==="BUY"?"paper":layer3.direction==="SELL"?"negative":"")}>{layer3.available?(layer3.direction||"NEUTRAL"):"UNAVAILABLE"}</span><span className="status-chip">Nearest zone: {layer3.data?.nearest_zone_state||"NONE"}</span><span className="subtle">Lookback {liquidityAnalysis.lookback_seconds??300}s · Trades used {liquidityAnalysis.trade_count??"--"}</span></div>
          <p className="subtle">{(layer3.reasons||[]).join(" · ")||"No Layer 3 explanation supplied."}</p>
          {liquidityZones.length===0?<div className="empty-state">No valid trade-price clusters in the selected lookback. Layer 3 is unavailable, not a false neutral score.</div>:<div className="table-wrap"><table><thead><tr><th>Zone</th><th>State</th><th>Low</th><th>High</th><th>Distance</th><th>Touches</th></tr></thead><tbody>{liquidityZones.slice(0,8).map((zone,i)=><tr key={zone.zone_id||i}><td>{zone.type||"ZONE"}</td><td><span className={"status-chip "+(zone.interaction_state==="BREAKOUT_UP"?"paper":zone.interaction_state==="BREAKOUT_DOWN"?"negative":"")}>{zone.interaction_state||"UNKNOWN"}</span></td><td>{value(zone.low)}</td><td>{value(zone.high)}</td><td>{zone.distance_to_zone_pct??"--"}%</td><td>{zone.touch_count??"--"}</td></tr>)}</tbody></table></div>}
          <p className="subtle">A breakout score is produced only when a detected zone is beyond its configured price buffer. Possible rejection remains neutral. Zones are inferred from captured trades, not exchange heatmap liquidity.</p>
        </>}
      </div>
      <div className="panel"><div className="panel-title"><h2>Full Scanner Universe</h2><span className="subtle">All returned Binance Demo candidates · no 20-symbol ceiling</span></div>
        <div className="status-strip"><span>Symbols scanned <b>{scanner?.total_symbols_scanned??"--"}</b></span><span>Qualified candidates <b>{scanner?.candidate_count??"--"}</b></span><span>Displayed <b>{opportunities.length}</b></span></div>
        {!scanner?<div className="empty-state">Scanner data is not available yet. Connect the backend and refresh.</div>:opportunities.length===0?<div className="empty-state">No qualified candidates returned by the scanner.</div>:<div className="table-wrap"><table><thead><tr><th>Symbol</th><th>Price</th><th>24h Volume</th><th>Spread</th><th>Suitability</th><th>Activity</th></tr></thead><tbody>{opportunities.map((coin,i)=><tr key={coin.symbol||i}><td><b>{coin.symbol}</b></td><td>{value(coin.last_price)}</td><td>{money(coin.quote_volume_24h)}</td><td>{coin.spread_pct==null?"--":coin.spread_pct+"%"}</td><td>{value(coin.suitability_score)}</td><td>{coin.activity_acceleration_label||"Unavailable"}</td></tr>)}</tbody></table></div>}
      </div>
      <div className="panel"><h2>Exchange Message Activity</h2>{Object.entries(unified.exchanges||{}).length===0?<div className="empty-state">No unified exchange messages recorded.</div>:Object.entries(unified.exchanges).map(([name,stats])=><div className="list-row" key={name}><b>{name.toUpperCase()}</b><span>Messages {stats.messages_received} · Last seen {stats.last_message_age_seconds==null?"--":stats.last_message_age_seconds+"s ago"}</span></div>)}
        <p className="subtle">This page refreshes with the existing polling cadence. Counts and timestamps are taken from backend diagnostics.</p>
      </div>
    </>;
  }

  function renderDashboard() {
    return <>
      {header("Dashboard","A concise live view of the trading system")}
      <div className="status-strip">
        <div><span className={connected?"dot green":"dot red"}/><b>{connected?"Backend reachable":"Backend unavailable"}</b></div>
        <span className="status-chip">{engineLabel}</span>
        <span className={"status-chip "+(isDemoMode?"good":"paper")}>{isDemoMode?"BINANCE FUTURES DEMO":"PAPER ONLY"}</span>
      </div>
      {!connected && <div className="notice warning">Backend is not connected. Enter the API URL under Controls & Settings. No live exchange data or engine state is available yet.</div>}
      {diagnostics && diagnostics.status !== "ok" && <div className="notice warning">Backend reports degraded component initialization. Check Diagnostics.</div>}
      {isDemoMode ? <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Account</h2><button className="btn small secondary" onClick={refreshAll} disabled={refreshingEvidence||demoAccountLoading}>{demoAccountLoading?"Refreshing…":"Refresh account"}</button></div>
        {demoAccountError ? <div className="notice warning">Demo account data unavailable: {demoAccountError}. Paper balances are not shown as a fallback.</div> : !demoAccount ? <div className="empty-state">{demoAccountLoading?"Fetching authenticated Binance Futures Demo account…":"Demo account snapshot has not been loaded yet."}</div> : <>
          <div className="stats-grid">
            {stat("Wallet Balance",money(demoAccount.account.total_wallet_balance),"Binance Futures Demo wallet")}
            {stat("Available Balance",money(demoAccount.account.available_balance),"Available margin for new positions")}
            {stat("Unrealized P&L",money(demoAccount.account.total_unrealized_profit),"Open Demo positions",Number(demoAccount.account.total_unrealized_profit)>=0?"positive":"negative")}
            {stat("Total P&L",money(totalPnl),"Closed Demo P&L + unrealized",totalPnl>=0?"positive":"negative")}
          </div>
          <p className="subtle">Source: authenticated Binance Futures Demo account · Updated {timeText(demoAccount.observed_at_ms)} · Read-only account view</p>
        </>}
      </div> : null}
      <div className="stats-grid">
        {stat("Total P&L", money(totalPnl), isDemoMode?"Closed + unrealized from Binance Demo":"Realized + unrealized from paper account", totalPnl>=0?"positive":"negative")}
        {stat("Open Positions", openPositions.length, isDemoMode?"Binance Futures Demo positions":"Paper positions")}
        {stat("Qualified Scanner Results", scanner?.candidate_count ?? opportunities.length, "Candidate coins returned")}
        {stat("Closed Trades", closed.length, isDemoMode?"Demo execution history":"History returned by backend")}
      </div>
      <div className="panel">
        <div className="panel-title"><h2>Engine Controls</h2><span className="subtle">Command state is backend-confirmed</span></div>
        <div className="control-buttons">
          <button className="btn primary" onClick={()=>command("START")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Start</button>
          <button className="btn warn" onClick={()=>command("PAUSE")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Pause New Entries</button>
          <button className="btn secondary" onClick={()=>command("RESUME")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Resume</button>
          <button className="btn danger" onClick={()=>command("STOP")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Stop</button>
          <button className="btn danger-outline" onClick={()=>command("EMERGENCY_HALT")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Emergency Halt</button>
        </div>
        {!control?.autonomous_engine_integrated && <p className="notice warning">Autonomous strategy/execution loop is not yet integrated. Start is intentionally blocked by the backend.</p>}
      </div>
      <div className="split-grid">
        <div className="panel"><div className="panel-title"><h2>Open Positions</h2><button className="link-button" onClick={()=>setPage("positions")}>View all</button></div>
          {isDemoMode && demoAccountError ? <div className="empty-state">Demo positions unavailable: {demoAccountError}</div> : openPositions.length===0 ? <div className="empty-state">No open {isDemoMode?"Binance Demo":"paper"} positions returned.</div> : openPositions.slice(0,5).map(p=><div className="list-row" key={p.symbol}><div><b>{p.symbol}</b><small>{String(p.side||"").toUpperCase()} · {p.quantity}</small></div><div className="align-right"><b>{money(p.unrealized_pnl)}</b><small>Mark: {value(p.mark_price)}</small></div></div>)}
        </div>
        <div className="panel"><div className="panel-title"><h2>Backend & Feed</h2><button className="link-button" onClick={()=>setPage("controls")}>Details</button></div>
          <div className="list-row"><div><b>API Health</b><small>Last refresh {timeText(Date.now())}</small></div><span className={connected?"status-chip good":"status-chip bad"}>{connected?"OK":"OFFLINE"}</span></div>
          <div className="list-row"><div><b>Market feeds</b><small>Exchange connection manager</small></div><span className="status-chip">{isLiveFeed?"CONNECTED":"UNKNOWN"}</span></div>
          <div className="list-row"><div><b>Diagnostics</b><small>Component initialization</small></div><span className="status-chip">{diagnostics?.status || "N/A"}</span></div>
        </div>
      </div>
      <div className="panel"><div className="panel-title"><h2>Scanner Candidates</h2><button className="link-button" onClick={refreshScanner}>Refresh scanner</button></div><div className="subtle">Public Binance scanner · ranking only, not trading signals</div>{opportunities.length===0?<div className="empty-state">No candidates returned or scanner unavailable.</div>:opportunities.slice(0,8).map((coin,i)=><div className="list-row" key={coin.symbol||i}><div><b>{coin.symbol}</b><small>{coin.activity_acceleration_label||"Activity"} · {value(coin.price_change_24h_pct)}% 24h change</small></div><div className="align-right"><b>{value(coin.suitability_score)}</b><small>Suitability score</small></div></div>)}</div>
      <div className="panel"><div className="panel-title"><h2>Phase C · Ranked Opportunities</h2><button className="link-button" onClick={refreshPhaseCScanner}>Refresh ranking</button></div><div className="subtle">Read-only heuristic score · public market scan · not a trade signal. Ranking excludes scanner-filtered markets by default.</div>{!phaseCScanner?<div className="empty-state">Phase C scan unavailable. API endpoint may not yet be deployed.</div>:phaseCScanner.markets?.length===0?<div className="empty-state">No ranked candidates meet the selected quality filters.</div>:phaseCScanner.markets.slice(0,8).map((coin,i)=><div className="list-row" key={coin.symbol||i}><div><b>#{coin.phase_c_rank} · {coin.symbol}</b><small>Score breakdown: Vol {coin.phase_c_score_components?.volume??"--"} · Spread {coin.phase_c_score_components?.spread??"--"} · Range {coin.phase_c_score_components?.range??"--"} · Activity {coin.phase_c_score_components?.trade_activity??"--"} · Momentum {coin.phase_c_score_components?.momentum_proxy??"--"}</small><small>{(coin.phase_c_quality_flags||[]).join(" · ")||"No quality flags"}</small></div><div className="align-right"><b>{coin.phase_c_score}</b><small>Phase C score</small></div></div>)}</div>
      <div className="panel"><div className="panel-title"><h2>Recent Engine Events</h2><button className="link-button" onClick={()=>setPage("activity")}>View activity</button></div>{displayEvents.length===0?<div className="empty-state">No operator events yet.</div>:displayEvents.slice(0,8).map((e,i)=><div className="event-row" key={i}><span className="event-time">{timeText(e.timestamp)}</span><b>{labelEvent(e)}</b><small>{JSON.stringify(e.details||{})}</small></div>)}</div>
    </>;
  }
  function renderActivity() {
    const runtime=decisionStatus?.runtime || {};
    const decisions=[...(runtime.recent_decisions||[])].reverse();
    const filtered=activityFilter==="ALL" ? decisions : decisions.filter(d=>String(d.decision||"").toUpperCase()===activityFilter);
    const layerInfo={
      order_book_imbalance:["Order Book Imbalance","Bid vs ask depth pressure"],
      absorption:["Absorption","Aggressive flow versus price response"],
      liquidity_breakout:["Liquidity Breakout","Break or reclaim of liquidity zones"],
      aggressive_order_flow:["Aggressive Order Flow","Market-buy and market-sell activity"],
      momentum:["Momentum","Directional price and activity acceleration"],
      spread_liquidity:["Spread & Liquidity","Execution friction and available depth"],
      volatility_regime:["Volatility Regime","Volatility conditions and risk context"],
      broader_market_context:["Broader Market Context","BTC / market-wide directional context"],
      risk_execution:["Risk & Execution Gate","Risk limits and entry permission"],
    };
    const decisionLayers=(d)=>Object.keys(layerInfo).map((key)=>[key,(d.layers||{})[key]||{direction:"N/A",score:null,confidence:null,available:false,reasons:[],data:{},_missing:true}]);
    const layerSummary=(d)=>{
      const ls=decisionLayers(d).map((entry)=>entry[1]);
      return {available:ls.filter((l)=>l.available).length,unavailable:ls.filter((l)=>!l.available&&!l._missing).length,
        missing:ls.filter((l)=>l._missing).length,
        buy:ls.filter((l)=>l.available&&l.direction==="BUY").length,sell:ls.filter((l)=>l.available&&l.direction==="SELL").length,
        neutral:ls.filter((l)=>l.available&&l.direction==="NEUTRAL").length,block:ls.filter((l)=>l.direction==="BLOCK").length};
    };
    const decisionTime=runtime.last_scan_time ? timeText(runtime.last_scan_time) : "Last scan time unavailable";
    return <>
      {header("Live Activity","Live nine-layer decisions, paper execution outcomes and backend events")}
      <div className="stats-grid">
        {stat("Runtime State",runtime.state||"Unavailable","Autonomous paper runtime")}
        {stat("Decision Count",runtime.decision_count??"--","Runtime decision records")}
        {stat("Last Scan",decisionTime,"Latest scan timestamp")}
        {stat("Mode",runtime.mode||"PAPER_ONLY","Exchange orders disabled")}
      </div>
      <div className="panel">
        <div className="panel-title"><h2>Recent Nine-Layer Decisions</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
        <div className="control-buttons">
          <label>Filter decisions <select value={activityFilter} onChange={e=>setActivityFilter(e.target.value)}><option value="ALL">All</option><option value="BUY">BUY</option><option value="SELL">SELL</option><option value="HOLD">HOLD</option><option value="REJECT">REJECT</option></select></label>
          <span className="subtle">Auto-refreshes with backend polling · displayed decisions are real backend responses, not sample data.</span>
        </div>
        {!connected ? <div className="empty-state">Connect to the backend to load decision traces.</div> : filtered.length===0 ? <div className="empty-state">No decisions for this filter yet. The engine may be stopped, scanning may be unavailable, or the current scan produced no records.</div> : filtered.map((d,i)=><div className="decision-card" key={d.symbol+"-"+i}>
          <div className="decision-head"><div><b>{d.symbol||"Unknown symbol"}</b><small>{timeText(d.evaluated_at||runtime.last_scan_time)} · Exchange {d.exchange||"--"} · Paper only</small></div><span className={"status-chip "+(["BUY","SELL"].includes(String(d.decision).toUpperCase())?"paper":"")}>{String(d.decision||"UNKNOWN").toUpperCase()}</span></div>
          <div className="decision-metrics"><span>Score <b>{value(d.score)}</b></span><span>Consensus <b>{d.consensus_ratio==null?"--":(Number(d.consensus_ratio)*100).toFixed(1)+"%"}</b></span><span>Directional layers <b>{d.directional_layers_available??"--"}/{d.minimum_layers_required??"--"} min</b></span><span>Decision eligible <b>{typeof d.entry_eligible==="boolean"?(d.entry_eligible?"YES":"NO"):"UNKNOWN"}</b></span><span>Session gate <b>{d.controlled_session_gate?.allowed===true?"PASS":d.controlled_session_gate?.allowed===false?"BLOCKED":"NOT REPORTED"}</b></span></div>
          <div className="layer-summary"><span>Available <b>{layerSummary(d).available}/9</b></span><span>Unavailable <b>{layerSummary(d).unavailable}</b></span><span>Missing <b>{layerSummary(d).missing}</b></span><span>BUY <b>{layerSummary(d).buy}</b></span><span>SELL <b>{layerSummary(d).sell}</b></span><span>Neutral <b>{layerSummary(d).neutral}</b></span><span>Blocks <b>{layerSummary(d).block}</b></span></div><div className="layer-grid">{decisionLayers(d).map(([key,l])=><div className="layer-card" key={key}><b>{layerInfo[key]?.[0]||key.replaceAll("_"," ")}</b><small className="layer-purpose">{layerInfo[key]?.[1]||"Decision evidence"}</small><span className={"status-chip "+(l.direction==="BUY"?"paper":l.direction==="SELL"?"negative":"")}>{l._missing?"MISSING":l.direction||"N/A"}</span><small>Score <strong>{l.score??"--"}</strong> · Confidence <strong>{l.confidence??"--"}</strong> · {l._missing?"Missing output":l.available?"Available":"Unavailable"}</small>{l.score!=null&&<div className="layer-score-track"><div className={"layer-score-fill "+(Number(l.score)>=0?"buy":"sell")} style={{width:(Math.min(100,Math.abs(Number(l.score))))+"%"}}/></div>}<p>{l._missing?"Layer output missing from backend decision record":(l.reasons||[]).join(" · ")||"No explanation supplied"}</p>{l.data&&Object.keys(l.data).length>0&&<details><summary>Layer data</summary><pre className="diagnostic">{JSON.stringify(l.data,null,2)}</pre></details>}</div>)}</div>
          <div className="decision-outcome"><b>Controlled session gate:</b> {d.controlled_session_gate?.allowed===true?"PASS":d.controlled_session_gate?.allowed===false?"BLOCKED":"NOT REPORTED"}{d.controlled_session_gate?.session_state?" · Session: "+d.controlled_session_gate.session_state:""}{Array.isArray(d.controlled_session_gate?.blockers)&&d.controlled_session_gate.blockers.length?" · Blockers: "+d.controlled_session_gate.blockers.join(", "):""}</div><div className="decision-outcome"><b>Backend records:</b> Decision {d.decision_persistence?.status||"NOT REPORTED"}{d.decision_persistence?.record_id?" · ID "+d.decision_persistence.record_id:""} · Signal {d.signal_persistence?.status||"NOT REPORTED"}{d.signal_persistence?.record_id?" · ID "+d.signal_persistence.record_id:""}</div><div className="decision-outcome"><b>Paper execution:</b> {d.paper_execution?.status||"Not reported"}{d.paper_execution?.reason? " — "+d.paper_execution.reason:""}{d.paper_execution?.session_blockers?.length? " · Blockers: "+d.paper_execution.session_blockers.join(", "):""}</div>
          <details><summary>Full decision data</summary><pre className="diagnostic">{JSON.stringify(d,null,2)}</pre></details>
        </div>)}
      </div>
      <div className="panel"><div className="panel-title"><h2>Backend / Operator Events</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>{displayEvents.length===0?<div className="empty-state">No events recorded.</div>:displayEvents.map((e,i)=><div className="event-row full" key={i}><span className="event-time">{timeText(e.timestamp)}</span><b>{labelEvent(e)}</b><small>{JSON.stringify(e.details||{})}</small></div>)}</div>
      <div className="notice">Decision records are sourced from the runtime's recent in-memory decision list. They are not yet a durable, searchable decision-history archive; the timestamp shown is the latest scan timestamp shared by this batch.</div>
    </>;
  }
  function renderPositions() {
    return <>{header("Positions & Trades",isDemoMode?"Binance Futures Demo positions and trade history":"Simulated positions, management parameters and trade history")}<div className="panel"><div className="panel-title"><h2>{isDemoMode?"Open Binance Demo Positions":"Open Paper Positions"}</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>{openPositions.length===0?<div className="empty-state">No open {isDemoMode?"Binance Demo":"paper"} positions.</div>:openPositions.map(p=><div className="position-card" key={p.position_id||p.symbol}><div className="position-head"><b>{p.symbol}</b><span className={"side-pill "+p.side}>{String(p.side).toUpperCase()}</span></div><div className="position-grid"><span>Entry<b>{value(p.entry_price)}</b></span><span>Mark<b>{value(p.mark_price)}</b></span><span>Quantity<b>{value(p.quantity)}</b></span><span>Leverage<b>{value(p.leverage)}x</b></span><span>SL<b>{value(p.stop_loss_price)}</b></span><span>TP<b>{value(p.take_profit_price)}</b></span><span>Trailing SL<b>{value(p.tsl_price)}</b></span><span>Trailing TP<b>{value(p.ttp_price)}</b></span></div><div className="list-row"><b>Unrealized P&L</b><b className={Number(p.unrealized_pnl)>=0?"positive":"negative"}>{money(p.unrealized_pnl)}</b></div></div>)}</div><div className="panel"><h2>Closed Trade History</h2>{closed.length===0?<div className="empty-state">No closed trades recorded.</div>:closed.slice().reverse().map((t,i)=><div className="list-row" key={t.trade_id||i}><div><b>{t.symbol} · {String(t.side).toUpperCase()}</b><small>{t.close_reason} · {timeText(t.closed_at_ms)}</small></div><div className="align-right"><b className={Number(t.net_pnl)>=0?"positive":"negative"}>{money(t.net_pnl)}</b><small>Exit {value(t.exit_price)}</small></div></div>)}</div></>;
  }
  function renderWatchlist() {
    const list=control?.watchlist||[];
    return <>{header("Watchlist","Symbols the operator has added to the control list")}<div className="panel"><div className="panel-title"><h2>Tracked Symbols</h2><span className="subtle">{list.length} listed</span></div><div className="add-symbol"><input placeholder="Enter symbol e.g. XRPUSDT" value={symbolInput} onChange={e=>setSymbolInput(e.target.value)} onKeyDown={e=>e.key==="Enter"&&addCoin()}/><button className="btn primary" onClick={addCoin} disabled={busy||!connected}>Add Symbol</button></div>{list.length===0?<div className="empty-state">Watchlist empty.</div>:list.map(s=><div className="list-row" key={s}><div><b>{s}</b><small>Operator watchlist · does not authorize a trade</small></div><button className="btn danger-outline small" onClick={()=>removeCoin(s)} disabled={busy||!connected}>Remove</button></div>)}</div><div className="notice">Watchlist changes currently update the backend control service's in-memory list. Scanner/strategy integration and persistence are not yet connected.</div></>;
  }
  function renderControls() {
    const cfg=control?.config||configDraft;
    return <>{header("Controls & Settings","Operator decisions sent to and validated by the backend")}
      <div className="panel connection-panel"><h2>Backend Connection</h2><label>Backend API URL<input placeholder="https://your-backend-host" value={apiBase} onChange={e=>setApiBase(e.target.value)}/></label><label>Control API token<input type="password" placeholder="Backend CONTROL_API_TOKEN" value={token} onChange={e=>setToken(e.target.value)}/></label><div className="control-buttons"><button className="btn primary" onClick={refreshAll}>Test / Refresh Connection</button></div><p className="subtle">Token is saved in this browser's local storage. Configure CONTROL_API_TOKEN on your backend before using controls.</p></div>
      <div className="panel"><div className="panel-title"><h2>Engine State</h2><span className="status-chip">{engineLabel}</span></div><p className="notice warning">Autonomous paper runtime is integrated. Emergency halt blocks new entries while the runtime continues monitoring existing paper positions; no live exchange orders are enabled.</p><div className="list-row"><b>Emergency risk halt</b><span className="status-chip">{control?.runtime?.risk_kill_switch?.active ? "ACTIVE — ENTRIES BLOCKED" : "CLEAR"}</span></div>{control?.runtime?.risk_kill_switch?.active && <button className="btn warn wide" onClick={resetEmergencyRiskHalt} disabled={busy||!connected||control?.runtime?.state!=="STOPPED"}>Reset Emergency Risk Halt (runtime must be stopped)</button>}<div className="control-buttons"><button className="btn primary" onClick={()=>command("START")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Start</button><button className="btn warn" onClick={()=>command("PAUSE")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Pause New Entries</button><button className="btn secondary" onClick={()=>command("RESUME")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Resume</button><button className="btn danger" onClick={()=>command("STOP")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Stop</button><button className="btn danger-outline" onClick={()=>command("EMERGENCY_HALT")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Emergency Halt</button></div></div>
      <div className="panel"><div className="panel-title"><h2>Trading Preferences</h2><span className="subtle">Saved to backend configuration only</span></div><div className="settings-grid"><label>Trading Direction<select value={cfg.trading_direction||"BOTH"} onChange={e=>setConfigDraft(prev=>({...prev,trading_direction:e.target.value}))}><option value="BOTH">Long & Short</option><option value="LONG">Long Only</option><option value="SHORT">Short Only</option></select></label><label>Entry Mode<select value={cfg.entry_mode||"AUTONOMOUS_PAPER"} onChange={e=>setConfigDraft(prev=>({...prev,entry_mode:e.target.value}))}><option value="AUTONOMOUS_PAPER">Autonomous Paper</option><option value="AUTONOMOUS_DEMO">Binance Futures Demo (exchange orders)</option><option value="MANUAL_APPROVAL">Manual Approval</option></select></label></div>{cfg.entry_mode==="AUTONOMOUS_DEMO"&&<div className="notice warning">Binance Futures Demo mode only. Enabling the operator switch requests automatic Demo orders; the backend independently requires DEMO_EXECUTION_ENABLED, verified PostgreSQL risk storage, a cleared persistent kill switch, a fresh synchronized book, and confirmed stop-loss/take-profit protection. Live-money execution is not supported.</div>}<div className="toggle-grid">{cfg.entry_mode==="AUTONOMOUS_DEMO"&&<label className="toggle-row"><span>Enable automatic Binance Demo orders</span><input type="checkbox" checked={Boolean(cfg.demo_auto_execution_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,demo_auto_execution_enabled:e.target.checked}))}/></label>}<label className="toggle-row"><span>Market regime filter</span><input type="checkbox" checked={Boolean(cfg.market_regime_filter_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,market_regime_filter_enabled:e.target.checked}))}/></label></div><h3 className="subsection-title">Strategy Enable / Disable</h3><div className="toggle-grid">{Object.entries(cfg.strategy_enabled||{}).map(([key,on])=><label className="toggle-row" key={key}><span>{key.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(on)} onChange={e=>setConfigDraft(prev=>({...prev,strategy_enabled:{...(prev.strategy_enabled||cfg.strategy_enabled),[key]:e.target.checked}}))}/></label>)}</div><p className="subtle">Strategy switches are recorded in backend memory; they do not currently turn strategy modules on/off.</p></div>
      <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Execution Readiness</h2><span className="status-chip">{demoStatus?.execution_route_enabled?"READY":"LOCKED"}</span></div>{demoStatus?<><div className="list-row"><b>Server execution feature flag</b><span className="status-chip">{demoStatus.demo_execution_feature_flag?"ENABLED":"DISABLED"}</span></div><div className="list-row"><b>Persistent PostgreSQL risk ledger</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.status||"UNKNOWN"}</span></div><div className="list-row"><b>Persistent kill switch</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.kill_switch_active?"ACTIVE — BLOCKED":demoStatus.persistent_risk_ledger?.kill_switch_active===false?"CLEAR":"UNKNOWN"}</span></div><div className="list-row"><b>Demo credentials</b><span className="status-chip">{demoStatus.demo_credentials_configured?"CONFIGURED":"MISSING"}</span></div><div className="list-row"><b>Demo book ticker / account / filters</b><span className="status-chip">{[demoStatus.demo_readiness?.book_ticker,demoStatus.demo_readiness?.account,demoStatus.demo_readiness?.exchange_filters].join(" / ")}</span></div><div className="list-row"><b>Automatic order route</b><span className="status-chip">{demoStatus.execution_route_enabled?"AVAILABLE":"LOCKED"}</span></div><p className="subtle">This is a read-only readiness check. It does not place an order. Refresh to recheck Binance Demo account access and exchange filters.</p></>:<div className="empty-state">Demo readiness could not be loaded. Check backend connectivity and refresh.</div>}<button className="btn secondary wide" onClick={refreshAll} disabled={refreshingEvidence||!connected}>Refresh Demo readiness</button></div>
      <div className="panel"><div className="panel-title"><h2>Risk & Position Limits</h2><span className="subtle">Range-validated by backend</span></div><div className="settings-grid">{CONFIG_FIELDS.map(([key,label,min,max,step])=><label key={key}>{label}<input type="number" min={min} max={max} step={step} value={cfg[key]??""} onChange={e=>setConfigDraft(prev=>({...prev,[key]:Number(e.target.value)}))}/></label>)}</div><div className="toggle-grid">{["trailing_stop_enabled","trailing_take_profit_enabled","break_even_enabled"].map(k=><label className="toggle-row" key={k}><span>{k.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(cfg[k])} onChange={e=>setConfigDraft(prev=>({...prev,[k]:e.target.checked}))}/></label>)}</div><button className="btn primary wide" onClick={saveConfig} disabled={busy||!connected}>Save Risk & Management Settings</button><p className="subtle">Risk controls are applied to the autonomous paper runtime and manual paper entries. Settings remain in backend process memory and are not durable across backend restarts.</p></div>
      <div className="panel"><h2>Exchange Data Sources</h2>{exchanges?Object.entries(exchanges).map(([name,status])=><div className="list-row" key={name}><b>{name}</b><span className="status-chip">{typeof status==="object"?status.status||status.connected?"CONNECTED":"UNKNOWN":String(status)}</span></div>):<div className="empty-state">Exchange status unavailable.</div>}<div className="toggle-grid">{["binance","bybit","delta"].map(name=><label className="toggle-row" key={name}><span>{name.toUpperCase()} feed preference</span><input type="checkbox" checked={Boolean(cfg.exchange_enabled?.[name])} onChange={e=>setConfigDraft(prev=>({...prev,exchange_enabled:{...(prev.exchange_enabled||cfg.exchange_enabled),[name]:e.target.checked}}))}/></label>)}</div><p className="subtle">Feed preferences are recorded only; the live exchange manager does not yet apply these runtime toggles. Save them using the risk/settings save button.</p></div>
      <div className="panel"><h2>Runtime Diagnostics</h2><pre className="diagnostic">{JSON.stringify({health,diagnostics,control},null,2)}</pre></div>
    </>;
  }

  const pages={dashboard:renderDashboard,marketdata:renderMarketData,testcenter:renderTestCenter,activity:renderActivity,positions:renderPositions,watchlist:renderWatchlist,controls:renderControls};
  return <div className="app-root"><aside className="desktop-nav"><div className="brand-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><nav>{NAV.map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>setPage(n.key)}><span className="nav-symbol">{n.icon}</span>{n.label}</button>)}</nav><div className="nav-foot"><span className={connected?"dot green":"dot red"}/>{connected?"API reachable":"API offline"}<small>Remote operator console</small></div></aside><main className="main"><div className="mobile-top"><div className="brand-mark small-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><button className="refresh" onClick={refreshAll}>↻</button></div><div className="page-content">{pages[page]()}</div><footer className="footnote">OrderFlow Scalper · Remote Operator Console · Paper trading only</footer></main><nav className="mobile-nav">{NAV.map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>setPage(n.key)}><span>{n.icon}</span><small>{n.label.split(" ")[0]}</small></button>)}</nav>{notice&&<div className="toast" onClick={()=>setNotice("")}>{notice}<span>×</span></div>}</div>;
}
