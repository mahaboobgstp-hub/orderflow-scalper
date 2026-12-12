import { useEffect, useMemo, useState } from "react";

const NAV = [
  { key: "dashboard", label: "Dashboard", icon: "⌂" },
  { key: "marketdata", label: "Feed Monitor", icon: "⌁" },
  { key: "test", label: "Test Center", icon: "▣" },
  { key: "activity", label: "Live Trading", icon: "◷" },
  { key: "positions", label: "Positions & Trades", icon: "▤" },
  { key: "watchlist", label: "Watchlist", icon: "☆" },
  { key: "controls", label: "Controls & Settings", icon: "⚙" },
];
const CONFIG_FIELDS = [
  ["risk_per_trade_pct", "Risk per trade (%)", 0.01, 5, 0.01],
  ["initial_stop_loss_pct", "Demo initial stop loss (%)", 0.05, 20, 0.05],
  ["max_daily_loss_pct", "Daily loss limit (%)", 0.1, 20, 0.1],
  ["max_open_positions", "Maximum simultaneous positions", 1, 10, 1],
  ["same_symbol_cooldown_seconds", "Same-symbol re-entry cooldown (seconds)", 0, 3600, 5],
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
  const [controlAuthStatus, setControlAuthStatus] = useState("UNKNOWN");
  const [health, setHealth] = useState(null);
  const [marketObs, setMarketObs] = useState(null);
  const [diagnostics, setDiagnostics] = useState(null);
  const [exchanges, setExchanges] = useState(null);
  const [demoAccount, setDemoAccount] = useState(null);
  const [history, setHistory] = useState(null);
  const [testOrders, setTestOrders] = useState(null);
  const [decisionStatus, setDecisionStatus] = useState(null);
  const [persistenceStatus, setPersistenceStatus] = useState(null);
  const [riskStatus, setRiskStatus] = useState(null);
  const [demoStatus, setDemoStatus] = useState(null);
  const [executionEnvironmentStatus, setExecutionEnvironmentStatus] = useState(null);
  const [executionPositions, setExecutionPositions] = useState(null);
  const [liveActionResult, setLiveActionResult] = useState(null);
  const [liveActionBusy, setLiveActionBusy] = useState(false);
  const [positionCloseBusyKey, setPositionCloseBusyKey] = useState("");
  const [control, setControl] = useState(null);
  const selectedLive = control?.config?.execution_environment === "BINANCE_FUTURES_LIVE";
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
  const [manualDemo, setManualDemo] = useState({symbol:"ETHUSDT",side:"BUY",amount_usdt:"100",stop_loss_pct:"0.25",take_profit_pct:"0.5",leverage:"20",confirm_demo_only:false,confirm_live:false,enforce_single_position_notional:false,enforce_total_exposure:false});
  const [manualDemoResult, setManualDemoResult] = useState(null);
  const [manualDemoBusy, setManualDemoBusy] = useState(false);
  const [manualContractRules, setManualContractRules] = useState(null);
  const [manualContractLoading, setManualContractLoading] = useState(false);
  const [refreshingEvidence, setRefreshingEvidence] = useState(false);
  const [evidenceLastUpdated, setEvidenceLastUpdated] = useState(null);
  const [evidenceRefreshSummary, setEvidenceRefreshSummary] = useState(null);
  const [activityFilter, setActivityFilter] = useState("ALL");
  const [livePanel, setLivePanel] = useState("overview");
  const [selectedOpportunity, setSelectedOpportunity] = useState(null);
  const [liveStatusUpdated, setLiveStatusUpdated] = useState(null);
  const [liveStatusError, setLiveStatusError] = useState("");
  const base = apiBase.trim().replace(/\/$/, "");

  async function api(path, options = {}) {
    if (!base) throw new Error("Enter your backend API URL in Controls & Settings.");
    const headers = { ...(options.headers || {}) };
    if (options.body) headers["Content-Type"] = "application/json";
    if (token) headers["X-Control-Token"] = token;
    const response = await fetch(base + path, { ...options, headers });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      const detail = data.detail ?? data.message;
      const readable = typeof detail === "string" ? detail : detail != null ? JSON.stringify(detail) : "API request failed (" + response.status + ")";
      throw new Error(readable);
    }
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
    const endpointNames = ["Backend health", "Monitoring diagnostics", "Exchange status", "Binance Demo positions", "Control status", "Control event log", "Demo trade history", "Monitoring event log", "Decision engine", "Persistence & recovery", "Risk status", "Market-feed observability", "Binance Demo execution readiness", "Execution environment status"];
    try {
      const results = await Promise.allSettled([
        api("/health"), api("/api/monitoring/diagnostics"), api("/api/exchanges/status"),
        api("/api/phase6-demo/positions"), api("/api/control/status"), api("/api/control/events"),
        api("/api/phase6-demo/positions"), api("/api/monitoring/events?limit=100"),
        api("/api/decision-engine/status"), api("/api/phase6-recovery/status"), api("/api/risk/status"), api("/api/market-data/observability"), api("/api/phase6-demo/status?symbol=BTCUSDT"), api("/api/execution-environments/status")
      ]);
      const [h,d,x,p,controlStatus,controlLog,tradeHistory,monitorLog,decision,persist,risk,feed,demo,environmentStatus] = results;
      if (h.status === "fulfilled") { setHealth(h.value); setConnected(true); } else { setHealth(null); setConnected(false); }
      setDiagnostics(d.status==="fulfilled" ? d.value : null);
      setExchanges(x.status==="fulfilled" ? x.value : null);
      setDemoAccount(p.status==="fulfilled" ? p.value : null);
      if (controlStatus.status==="fulfilled") { setControl(controlStatus.value); setConfigDraft(prev => Object.keys(prev).length ? prev : (controlStatus.value.config || {})); }
      // Status and event-log endpoints are public. Use a dedicated authenticated, read-only probe.
      let authProbe;
      try { authProbe = await api("/api/control/auth-check"); } catch (authError) { authProbe = { error: authError }; }
      if (authProbe?.authenticated === true) setControlAuthStatus("VALID");
      else {
        const authError = authProbe?.error?.message || controlLog.reason?.message || "";
        setControlAuthStatus(/invalid or missing control token/i.test(authError) ? "INVALID" : /control actions are disabled|CONTROL_API_TOKEN is not configured/i.test(authError) ? "NOT_CONFIGURED" : "UNVERIFIED");
      }
      const controlEvents=controlLog.status==="fulfilled" ? controlLog.value.events || [] : [];
      const monitoringEvents=monitorLog.status==="fulfilled" ? (monitorLog.value.events || []).filter(evt=>evt.event!=="http_request") : [];
      setEvents([...controlEvents,...monitoringEvents].sort((a,b)=>(b.timestamp||0)-(a.timestamp||0)).slice(0,100));
      setHistory(tradeHistory.status==="fulfilled" ? tradeHistory.value : null);
      setDecisionStatus(decision.status==="fulfilled" ? decision.value : null);
      setPersistenceStatus(persist.status==="fulfilled" ? persist.value : null);
      setRiskStatus(risk.status==="fulfilled" ? risk.value : null);
      setMarketObs(feed.status==="fulfilled" ? feed.value : null);
      setDemoStatus(demo.status==="fulfilled" ? demo.value : null);
      setExecutionEnvironmentStatus(environmentStatus.status==="fulfilled" ? environmentStatus.value : null);
      const selectedEnvironment = controlStatus.status==="fulfilled" ? controlStatus.value?.config?.execution_environment : control?.config?.execution_environment;
      if (selectedEnvironment === "BINANCE_FUTURES_LIVE") {
        try { setExecutionPositions(await api("/api/execution/positions")); }
        catch { setExecutionPositions(null); }
      } else setExecutionPositions(null);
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
      setEvidenceRefreshSummary({ ok: failed.length === 0, message: failed.length === 0 ? "Refresh completed successfully. All 14 evidence requests returned data." : "Refresh completed with " + failed.length + " failed request(s). Successful sections were updated.", errors: failed });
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

  // Live Activity gets a lightweight runtime-status poll so completed scans
  // appear promptly without waiting for the heavier 10-second dashboard refresh.
  useEffect(() => {
    if (page !== "activity" || !base) return;
    let active = true;
    let inFlight = false;
    const pollLiveRuntime = async () => {
      if (inFlight) return;
      inFlight = true;
      try {
        const result = await api("/api/decision-engine/status");
        if (active) { setDecisionStatus(result); setLiveStatusUpdated(new Date()); setLiveStatusError(""); }
      } catch (error) {
        if (active) setLiveStatusError(error?.message || "Live status request failed");
      } finally {
        inFlight = false;
      }
    };
    void pollLiveRuntime();
    const liveTimer = setInterval(pollLiveRuntime, 2000);
    return () => { active = false; clearInterval(liveTimer); };
  }, [page, apiBase, token]);

  async function command(cmd) {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/engine", { method:"POST", body:JSON.stringify({command:cmd}) });
      setNotice(cmd === "EMERGENCY_HALT" ? ("Emergency risk halt activated. Persistent storage: " + (result.risk_kill_switch_persisted ? "confirmed" : "not confirmed; active in memory only") + ". Order-scoped reservation lifecycle remains active.") : (result.message || "Command accepted."));
      await refreshAll();
    } catch (e) { setNotice(e.message); }
    finally { setBusy(false); }
  }
  useEffect(() => { setManualDemo(prev=>({...prev,confirm_demo_only:false,confirm_live:false,amount_usdt:selectedLive?"5":"100",leverage:selectedLive?"1":"20"})); setManualDemoResult(null); },[selectedLive]);

  useEffect(() => {
    const symbol=String(manualDemo.symbol||"").trim().toUpperCase();
    const amount=Number(manualDemo.amount_usdt), leverage=Number(manualDemo.leverage);
    const maxLeverage=selectedLive?5:20;
    if (!base || !token || controlAuthStatus!=="VALID" || !symbol || !Number.isFinite(amount) || amount<0 || !Number.isInteger(leverage) || leverage<1 || leverage>maxLeverage) { setManualContractRules(null); return; }
    let cancelled=false;
    const timer=setTimeout(async()=>{
      setManualContractLoading(true);
      try {
        const result=await api("/api/execution/contract-rules?symbol="+encodeURIComponent(symbol)+"&amount_usdt="+encodeURIComponent(amount)+"&leverage="+encodeURIComponent(leverage));
        if(!cancelled) setManualContractRules(result);
      } catch(error) {
        if(!cancelled) setManualContractRules({symbol,valid:false,issues:[{code:"RULES_UNAVAILABLE",message:error.message||"Binance contract rules unavailable."}]});
      } finally { if(!cancelled) setManualContractLoading(false); }
    },400);
    return ()=>{cancelled=true;clearTimeout(timer);};
  },[manualDemo.symbol,manualDemo.amount_usdt,manualDemo.leverage,base,token,controlAuthStatus,selectedLive]);

  async function submitManualDemo() {
    setManualDemoBusy(true); setManualDemoResult(null); setNotice("");
    try {
      const payload = {
        symbol:String(manualDemo.symbol||"").trim().toUpperCase(),
        side:manualDemo.side,
        amount_usdt:Number(manualDemo.amount_usdt),
        order_type:"MARKET",
        stop_loss_pct:Number(manualDemo.stop_loss_pct),
        take_profit_pct:Number(manualDemo.take_profit_pct),
        leverage:Number(manualDemo.leverage),
        confirm_demo_only:manualDemo.confirm_demo_only === true,
        confirm_live:manualDemo.confirm_live === true,
        enforce_single_position_notional:manualDemo.enforce_single_position_notional === true,
        enforce_total_exposure:manualDemo.enforce_total_exposure === true
      };
      const result = await api("/api/execution/manual",{method:"POST",body:JSON.stringify(payload)});
      setManualDemoResult(result);
      setNotice(result.protection_verified ? `Manual ${selectedLive?"Live":"Demo"} position opened and both Binance Algo protections independently verified.` : "Execution response received, but protection verification is not confirmed.");
      await refreshAll();
    } catch (error) {
      setManualDemoResult({status:"FAILED_OR_BLOCKED",error:error?.message||"Manual Binance request failed"});
      setNotice(error?.message||"Manual Demo request failed");
      await refreshAll();
    } finally { setManualDemoBusy(false); }
  }

  async function runLivePreflight() {
    setLiveActionBusy(true); setLiveActionResult(null); setNotice("");
    try {
      const result = await api("/api/execution/live/preflight", { method:"POST" });
      setLiveActionResult(result);
      setNotice(result.read_only_preflight_passed ? "Binance Live read-only account preflight passed. No orders were submitted." : "Binance Live preflight completed but account readiness did not pass.");
      await refreshAll();
    } catch (error) {
      setLiveActionResult({status:"FAILED",error:error?.message||"Live preflight failed"});
      setNotice(error?.message||"Live preflight failed");
    } finally { setLiveActionBusy(false); }
  }

  async function connectLivePrivateStream() {
    if (!window.confirm("This will reconcile the Live account and connect its private stream. Reconciliation may cancel stale or unsafe orders. It will not submit new entries. Continue?")) return;
    setLiveActionBusy(true); setLiveActionResult(null); setNotice("");
    try {
      const result = await api("/api/execution/live/connect?confirm_live=true", { method:"POST" });
      setLiveActionResult(result);
      setNotice(result.connected ? "Live private stream connected and reconciliation completed. Live entries remain disarmed." : "Live reconciliation did not complete or the private stream is not connected. Live remains halted.");
      await refreshAll();
    } catch (error) {
      setLiveActionResult({status:"FAILED",error:error?.message||"Live connect failed"});
      setNotice(error?.message||"Live connect failed");
      await refreshAll();
    } finally { setLiveActionBusy(false); }
  }

  async function armLiveExecution() {
    if (!window.confirm("REAL-MONEY ACTION: Arm Binance Futures Live. This permits Live order entry after all server-side gates pass. Confirm that you intend to enable real-money trading.")) return;
    setLiveActionBusy(true); setLiveActionResult(null); setNotice("");
    try {
      const result = await api("/api/execution/live/arm", { method:"POST", body:JSON.stringify({confirm_live:true}) });
      setLiveActionResult(result);
      setNotice(result.armed ? "Binance Live is armed. New entries are still subject to all risk and protection gates." : "Live arming was not confirmed.");
      await refreshAll();
    } catch (error) {
      setLiveActionResult({status:"FAILED",error:error?.message||"Live arming failed"});
      setNotice(error?.message||"Live arming failed");
      await refreshAll();
    } finally { setLiveActionBusy(false); }
  }

  async function disarmLiveExecution() {
    setLiveActionBusy(true); setLiveActionResult(null); setNotice("");
    try {
      const result = await api("/api/execution/live/disarm", { method:"POST" });
      setLiveActionResult(result);
      setNotice("Live new entries have been persistently halted. Protective exits remain available.");
      await refreshAll();
    } catch (error) {
      setLiveActionResult({status:"FAILED",error:error?.message||"Live disarm failed"});
      setNotice(error?.message||"Live disarm failed");
      await refreshAll();
    } finally { setLiveActionBusy(false); }
  }

  async function resetEmergencyRiskHalt() {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/risk/kill-switch/reset", { method:"POST" });
      setNotice(result.reset ? (result.early_unlock ? "Consecutive-loss cooldown unlocked early. The runtime remains in its current state; all other risk checks remain active." : "Emergency risk halt reset. Engine remains stopped until manually started.") : "Reset response received.");
      await refreshAll();
    } catch (e) { setNotice(e.message); }
    finally { setBusy(false); }
  }
  async function setPersistentDemoKillSwitch(active) {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/risk/kill-switch/enabled", { method:"PUT", body:JSON.stringify({enabled:active}) });
      setNotice(result.message || (active ? "Persistent Demo kill switch armed." : "Persistent Demo kill switch disabled."));
      await refreshAll();
    } catch (e) {
      setNotice(e.message);
      await refreshAll();
    } finally { setBusy(false); }
  }

  async function closeSelectedPosition(idempotencyKey, symbol) {
    if (!idempotencyKey) return;
    const environment = selectedLive ? "Binance Futures Live" : "Binance Futures Demo";
    const warning = selectedLive
      ? `REAL-MONEY ACTION: Close the protected ${symbol} ${environment} position using a reduce-only order?`
      : `Close the protected ${symbol} ${environment} position?`;
    if (!window.confirm(warning)) return;
    setPositionCloseBusyKey(idempotencyKey); setNotice("");
    try {
      const result = await api("/api/execution/close-position", {
        method:"POST",
        body:JSON.stringify({idempotency_key:idempotencyKey,confirm_live:selectedLive})
      });
      setNotice(result?.status ? `${environment} close result: ${result.status}` : `${environment} close request completed.`);
      await refreshAll();
    } catch (error) {
      setNotice(error?.message||`${environment} close failed; verify the exchange position before retrying.`);
      await refreshAll();
    } finally { setPositionCloseBusyKey(""); }
  }

  async function saveConfig() {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/config", { method:"PUT", body:JSON.stringify({config:configDraft}) });
      setNotice(result.message || "Configuration response received.");
      setControl((prev) => ({...prev, config:result.config}));
      setConfigDraft(result.config || configDraft);
    } catch(e) {
      setNotice(e.message);
      setConfigDraft(prev=>({...prev,execution_environment:control?.config?.execution_environment||"BINANCE_FUTURES_DEMO",entry_mode:control?.config?.entry_mode||"AUTONOMOUS_DEMO"}));
    }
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

  const selectedAccount = selectedLive ? executionPositions : demoAccount;
  const openPositions = selectedAccount?.positions || [];
  const closed = selectedLive ? (executionPositions?.closed_trades || []) : (history?.closed_trades || []);
  const totalPnl = Number(selectedAccount?.realized_pnl || 0) + Number(selectedAccount?.unrealized_pnl || 0);
  const engineLabel = control?.engine_state || "UNKNOWN";
  const selectedPrimaryStream = selectedLive ? marketObs?.primary_binance_stream : marketObs?.primary_binance_demo_stream;
  const demoStreamRows = Object.values(selectedPrimaryStream?.symbol_status || {});
  const isLiveFeed = demoStreamRows.some(x=>x.connected && x.synchronized && !x.stale && x.book_valid);
  const opportunities = scanner?.markets || scanner?.coins || scanner?.results || scanner?.data || [];
  const displayEvents = useMemo(()=>events.slice(0,60),[events]);

  function header(title, subtitle) {
    return <div className="page-heading"><div><p className="eyebrow">ORDERFLOW SCALPER · OPERATOR CONSOLE</p><h1>{title}</h1><p className="subtitle">{subtitle}</p></div><div className="live-badge"><span className={connected?"dot green":"dot red"}/>{connected?(controlAuthStatus==="VALID"?"API + CONTROL AUTHENTICATED":controlAuthStatus==="INVALID"?"API REACHABLE · CONTROL TOKEN INVALID":controlAuthStatus==="NOT_CONFIGURED"?"API REACHABLE · CONTROL TOKEN NOT CONFIGURED":"API REACHABLE · CONTROL AUTH UNVERIFIED"):"API OFFLINE"}</div></div>;
  }
  function stat(label, val, foot, tone="") {
    return <div className="stat-card"><span className="stat-label">{label}</span><strong className={tone}>{value(val)}</strong><small>{foot || ""}</small></div>;
  }
  function renderTestCenter() {
    const readiness=demoStatus?.demo_readiness || {};
    const ledger=demoStatus?.persistent_risk_ledger || {};
    const decisions=decisionStatus?.runtime?.recent_decisions || [];
    const last=decisions.length ? decisions[decisions.length-1] : null;
    const layerEntries=last?.layers ? Object.entries(last.layers) : [];
    const live=executionEnvironmentStatus?.live||{};
    const livePreflight=live.last_read_only_preflight||{};
    const demoReady=readiness.book_ticker==="CONNECTED" && readiness.account==="CONNECTED"
      && readiness.exchange_filters==="VALID" && ledger.status==="VERIFIED";
    const liveReady=live.execution_armed===true;
    const ready=selectedLive?liveReady:demoReady;
    return <>
      {header(selectedLive?"Binance Live Test Center":"Binance Demo Test Center",selectedLive?"Verify the isolated Binance Futures Live account, private stream, reconciliation and guarded protected execution readiness":"Verify the actual Binance Futures Demo connection, account, market evidence and protected execution readiness")}
      <div className="status-strip"><span className="status-chip">{selectedLive?"BINANCE FUTURES LIVE":"BINANCE FUTURES DEMO ONLY"}</span><span className={"status-chip "+(ready?"good":"negative")}>{ready?(selectedLive?"LIVE EXECUTION ARMED":"DEMO CONNECTION CHECKS PASSED"):(selectedLive?"LIVE EXECUTION NOT ARMED":"DEMO CONNECTION NOT READY")}</span><span className="subtle">{selectedLive?"Live entries remain subject to explicit arm and server flags.":"Live trading remains locked until router certification."}</span></div>
      <div className="stats-grid">
        {stat(selectedLive?"Live Credentials":"Demo Credentials",(selectedLive?live.credentials_configured:demoStatus?.demo_credentials_configured)?"CONFIGURED":"MISSING",selectedLive?"Separate Live API credentials":"Binance Demo API credentials")}
        {stat("Market Read",selectedLive?(livePreflight.endpoint_verified?"CONNECTED":"NOT CHECKED"):(readiness.book_ticker||"NOT CHECKED"),selectedLive?"Read-only Live REST endpoint":"Demo REST market endpoint")}
        {stat("Account",selectedLive?(livePreflight.account_can_trade?"CONNECTED":"NOT CHECKED"):(readiness.account||"NOT CHECKED"),selectedLive?"Live Futures account permission":"Authenticated Demo account")}
        {stat("Ledger Connectivity",live.risk_storage_ready?"AVAILABLE":"UNAVAILABLE","Live PostgreSQL connectivity only; schema isolation is shown separately")}
        {selectedLive&&stat("Schema Isolation",live.schema_isolation_certified_flag?"CERTIFIED":"NOT CERTIFIED","Live trigger/function separation")}
      </div>
      <div className="panel"><div className="panel-title"><h2>{selectedLive?"Binance Futures Live Connection":"Binance Futures Demo Connection"}</h2><button className="btn small secondary" onClick={refreshAll} disabled={busy||refreshingEvidence}>{refreshingEvidence?"Refreshing…":selectedLive?"Refresh Live Checks":"Refresh Demo Checks"}</button></div>
        <div className="list-row"><b>Exchange mode</b><span>{selectedLive?"BINANCE FUTURES LIVE":"BINANCE FUTURES DEMO ONLY"}</span></div>
        <div className="list-row"><b>API endpoint</b><span>{selectedLive?"https://fapi.binance.com":demoStatus?.demo_base_url||"--"}</span></div>
        <div className="list-row"><b>New-entry feature flag</b><span>{selectedLive?(live.server_execution_enabled?"ENABLED":"DISABLED"):(demoStatus?.demo_execution_feature_flag?"ENABLED":"DISABLED")}</span></div>
        <div className="list-row"><b>Persistent risk ledger</b><span>{selectedLive?(live.risk_storage_ready?"VERIFIED":"UNAVAILABLE"):(ledger.status||"UNAVAILABLE")}</span></div>
        <div className="list-row"><b>Persistent kill switch</b><span>{selectedLive?(live.kill_switch?.active===false?"CLEAR":"ACTIVE / UNVERIFIED"):(ledger.kill_switch_active===false?"CLEAR":"ACTIVE / UNVERIFIED")}</span></div>
        <div className="list-row"><b>Protected execution route</b><span>{selectedLive?(live.execution_armed?"ARMED":"BLOCKED"):(demoStatus?.execution_route_enabled?"READY":"BLOCKED")}</span></div>
        <div className="notice warning">{selectedLive?"Live connection checks are read-only. Manual Live entries remain blocked until router certification, preflight, private stream, reconciliation, server flags and explicit arm all pass.":"This connection monitor is read-only. Use the separate Manual Binance Demo Protection Test panel below to submit a guarded Demo test order."}</div>
        <pre className="diagnostic">{JSON.stringify(selectedLive?live:demoStatus||{},null,2)}</pre>
      </div>
      <div className="panel manual-demo-panel">
        <div className="panel-title"><h2>Manual Binance {selectedLive?"Live":"Demo"} Protection Test</h2><span className="status-chip">{selectedLive?"LIVE ONLY":"DEMO ONLY"}</span></div>
        <p className="subtle">This manual path bypasses the scanner and nine-layer signal engine. It still requires authenticated operator access, isolated PostgreSQL risk storage, exchange filters, per-trade risk sizing and independently verified stop-loss / take-profit Algo orders. Live additionally requires the certified router, successful read-only preflight, connected private stream, completed reconciliation and cleared Live persistent kill switch.</p>
        <div className="notice info">{selectedLive?"Last read-only Live preflight balance: Wallet "+(livePreflight.wallet_balance_usdt!=null?Number(livePreflight.wallet_balance_usdt).toFixed(2)+" USDT":"unavailable")+" · Available "+(livePreflight.available_balance_usdt!=null?Number(livePreflight.available_balance_usdt).toFixed(2)+" USDT":"unavailable"):"Binance Demo balance: Wallet "+(demoAccount?.account?.total_wallet_balance!=null?Number(demoAccount.account.total_wallet_balance).toFixed(2)+" USDT":"unavailable")+" · Available "+(demoAccount?.account?.available_balance!=null?Number(demoAccount.account.available_balance).toFixed(2)+" USDT":"unavailable")}. Amount is your margin budget; leverage determines approximate position notional. The server checks current available balance and may reduce size through the risk engine.</div>
        <div className="settings-grid">
          <label>Binance Futures symbol<input value={manualDemo.symbol} onChange={e=>setManualDemo(p=>({...p,symbol:e.target.value.toUpperCase()}))} placeholder="ETHUSDT"/></label>
          <label>Direction<select value={manualDemo.side} onChange={e=>setManualDemo(p=>({...p,side:e.target.value}))}><option value="BUY">LONG / BUY</option><option value="SELL">SHORT / SELL</option></select></label>
          <label>Amount to spend (USDT margin)<input type="number" min="0.01" step="0.01" value={manualDemo.amount_usdt} onChange={e=>setManualDemo(p=>({...p,amount_usdt:e.target.value}))} placeholder="e.g. 10.00"/></label>
          <label>Entry type<input value="MARKET" readOnly/></label>
          <label>Stop-loss (%)<input type="number" min="0.01" max="50" step="0.01" value={manualDemo.stop_loss_pct} onChange={e=>setManualDemo(p=>({...p,stop_loss_pct:e.target.value}))} placeholder="e.g. 1.00"/></label>
          <label>Take-profit (%)<input type="number" min="0.01" max="100" step="0.01" value={manualDemo.take_profit_pct} onChange={e=>setManualDemo(p=>({...p,take_profit_pct:e.target.value}))} placeholder="e.g. 2.00"/></label>
          <label>Requested leverage<input type="number" min="1" max={selectedLive?5:20} step="1" value={manualDemo.leverage} onChange={e=>setManualDemo(p=>({...p,leverage:e.target.value}))}/></label>
        </div>
        <div className="risk-option-list">
          <label className="toggle-row"><span>Apply single-position notional limit</span><input type="checkbox" checked={manualDemo.enforce_single_position_notional} onChange={e=>setManualDemo(p=>({...p,enforce_single_position_notional:e.target.checked}))}/></label>
          <label className="toggle-row"><span>Apply total account-exposure limit</span><input type="checkbox" checked={manualDemo.enforce_total_exposure} onChange={e=>setManualDemo(p=>({...p,enforce_total_exposure:e.target.checked}))}/></label>
          <p className="subtle">Unchecked means that specific notional limit is not applied to this manual entry. Per-trade loss sizing, exchange limits, available margin, leverage ceiling, and mandatory SL/TP verification remain active.</p>
        </div>
        <div className="notice info">
          <b>{selectedLive?"Live Binance contract checks":"Demo Binance contract checks"}</b>
          {manualContractLoading?<p>Checking symbol, minimum/maximum filters and leverage tier…</p>:!manualContractRules?<p>Enter a symbol and authenticate Control API to load selected Binance environment rules.</p>:<>
            <p><b>{manualContractRules.symbol}</b> · {manualContractRules.tradable===true?"TRADABLE":manualContractRules.tradable===false?"NOT TRADABLE":"UNAVAILABLE"}</p>
            {manualContractRules.reference_price&&<p>Reference price {manualContractRules.reference_price} · rounded estimated notional {Number(manualContractRules.estimated_notional||0).toFixed(4)} USDT</p>}
            {manualContractRules.min_notional>0&&<p>Minimum notional {manualContractRules.min_notional} USDT {manualContractRules.max_notional>0?"· maximum "+manualContractRules.max_notional+" USDT":""}</p>}
            {manualContractRules.maximum_leverage&&<p>Maximum leverage for this tier: {manualContractRules.maximum_leverage}x</p>}
            {(manualContractRules.issues||[]).map((issue,index)=><p className="negative" key={issue.code||index}>{issue.message}{issue.suggested_margin_usdt?" Suggested minimum margin: "+Number(issue.suggested_margin_usdt).toFixed(4)+" USDT":""}</p>)}
            {manualContractRules.valid&&<p className="positive">Contract filters currently satisfied. Final server-side risk and protection checks still apply.</p>}
          </>}
        </div>
        {selectedLive?<label className="toggle-row"><span>I explicitly confirm this is a Binance Futures Live order and may open a real-money position.</span><input type="checkbox" checked={manualDemo.confirm_live} onChange={e=>setManualDemo(p=>({...p,confirm_live:e.target.checked}))}/></label>:<label className="toggle-row"><span>I confirm this order is for Binance Futures Demo only. It may open a Demo position.</span><input type="checkbox" checked={manualDemo.confirm_demo_only} onChange={e=>setManualDemo(p=>({...p,confirm_demo_only:e.target.checked}))}/></label>}
        <div className="notice warning">MARKET entry is enabled for the protection test. LIMIT entry is intentionally not offered yet because its partial-fill, expiry and cancellation lifecycle needs a separate protected implementation. Requested USDT margin budget is converted to notional using leverage; the server risk engine may reduce the resulting quantity. SL/TP trigger prices are calculated server-side from the fresh executable quote for the selected Binance environment using your percentages.</div>
        <button className="btn primary wide" onClick={submitManualDemo} disabled={manualDemoBusy||busy||!connected||controlAuthStatus!=="VALID"||(selectedLive?(!manualDemo.confirm_live||!live.execution_armed):!manualDemo.confirm_demo_only)||!manualDemo.symbol||Number(manualDemo.amount_usdt)<=0||Number(manualDemo.stop_loss_pct)<=0||Number(manualDemo.take_profit_pct)<=0||manualContractLoading||manualContractRules?.valid!==true}>{manualDemoBusy?"Submitting & verifying protections…":`Execute Manual ${selectedLive?"Live":"Demo"} Protection Test`}</button>
        {controlAuthStatus!=="VALID"&&<p className="subtle">A valid Control API token is required before the execute button becomes available.</p>}
        {manualDemoResult&&<><div className={"notice "+(manualDemoResult.protection_verified?"success":"warning")}>{manualDemoResult.protection_verified?`Both protective orders are confirmed by Binance ${selectedLive?"Live":"Demo"}.`:manualDemoResult.error||"Review the execution result; protection is not certified."}</div><pre className="diagnostic">{JSON.stringify(manualDemoResult,null,2)}</pre></>}
      </div>
      <div className="panel"><div className="panel-title"><h2>Nine-Layer Decision Trace</h2><span className="subtle">Latest autonomous runtime decision</span></div>
        {!last?<div className="empty-state">No runtime decision trace is available yet.</div>:<>
          <div className="list-row"><b>{last.symbol} · {last.decision}</b><span className="status-chip">{last.score??"--"} score</span></div>
          {last.market_evidence&&<pre className="diagnostic">{JSON.stringify(last.market_evidence,null,2)}</pre>}
          <div className="layer-grid">{layerEntries.map(([key,l])=><div className="layer-card" key={key}><b>{key.replaceAll("_"," ")}</b><span className="status-chip">{l.direction||"N/A"}</span><small>Score: {l.score??"--"} · Confidence: {l.confidence??"--"}</small><p>{(l.reasons||[]).join(" | ")||"No reason detail"}</p></div>)}</div>
          <pre className="diagnostic">{JSON.stringify(last,null,2)}</pre>
        </>}
      </div>
      <div className="split-grid">
        <div className="panel"><h2>Risk Monitor</h2>{riskStatus?<pre className="diagnostic">{JSON.stringify(riskStatus,null,2)}</pre>:<div className="empty-state">Risk status unavailable.</div>}</div>
        <div className="panel"><h2>Persistence & Recovery</h2>{persistenceStatus?<pre className="diagnostic">{JSON.stringify(persistenceStatus,null,2)}</pre>:<div className="empty-state">Persistence diagnostics unavailable.</div>}</div>
      </div>
    </>;
  }
  function renderMarketData() {
    const payload=marketObs||{};
    const summary=payload.summary||{};
    const unified=payload.unified_market_data||{};
    const books=unified.books||{};
    const bookSymbols=Object.keys(books).filter(key=>key.startsWith("binance:")).map(key=>key.split(":")[1]).sort();
    const primary=selectedLive?(payload.primary_binance_stream||{}):(payload.primary_binance_demo_stream||{});
    const primarySymbols=Object.values(primary.symbol_status||{});
    const healthyPrimary=primarySymbols.filter(x=>x.connected&&x.synchronized&&!x.stale&&x.book_valid);
    const stalePrimary=primarySymbols.filter(x=>x.stale||!x.connected||!x.synchronized);
    const primaryStale=primarySymbols.length===0||stalePrimary.length>0;
    const oldestBookAge=primarySymbols.reduce((age,x)=>x.last_book_update_age_seconds==null?age:Math.max(age??0,x.last_book_update_age_seconds),null);
    const sumPrimary=(key)=>primarySymbols.reduce((n,x)=>n+Number(x[key]||0),0);
    const layer3=liquidityAnalysis?.layer3_evaluation||{};
    const liquidityZones=liquidityAnalysis?.zones||[];
    return <>{header("Live Market & Feed Monitor","Read-only diagnostics: feed connectivity, freshness, book sync and integrity")}
      <div className="stats-grid">
        {stat(`Healthy Binance ${selectedLive?"Live":"Demo"} Feeds`,healthyPrimary.length,"Connected, synchronized and fresh symbol streams")}
        {stat("Synchronized Demo Books",healthyPrimary.length,"Fresh validated Binance Demo order books")}
        {stat("Unified Books",summary.unified_book_count??0,"Book entries currently tracked")}
        {stat(`Unhealthy ${selectedLive?"Live":"Demo"} Streams`,stalePrimary.length,"Disconnected, stale or unsynchronized symbols")}
        {stat("Active Order Books",bookSymbols.length,"All active Binance symbols · no 20-symbol cap")}
        {stat("Scanner Candidates",scanner?.candidate_count??"--","Full scanner result count")}
      </div>
      <div className="panel"><div className="panel-title"><h2>Safety & Runtime Boundary</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
        <div className="list-row"><b>Market data mode</b><span>{selectedLive?"BINANCE FUTURES LIVE · PUBLIC MARKET DATA":"BINANCE FUTURES DEMO · PUBLIC MARKET DATA"}</span></div>
        <div className="list-row"><b>Real exchange execution</b><span className="negative">Disabled</span></div>
        <div className="list-row"><b>Binance Demo stream health</b><span>{healthyPrimary.length}/{primarySymbols.length} SYMBOLS HEALTHY</span></div>
        <div className="list-row"><b>Subscription architecture</b><span>{primary.subscription_architecture||"BINANCE DEMO" } · {primary.websocket_group_count??0} combined connections</span></div>
        <div className="list-row"><b>Binance demo last update ID</b><span>{primarySymbols.reduce((n,x)=>n+(x.last_update_id?1:0),0)} symbols with update IDs</span></div>
        <div className="list-row"><b>Primary stream freshness</b><span className={"status-chip "+(primaryStale?"bad":"good")}>{primaryStale?"DEGRADED / STALE":"ALL ACTIVE STREAMS FRESH"} · oldest book {oldestBookAge==null?"--":oldestBookAge+"s"}</span></div>
        <div className="list-row"><b>Connection attempts / successes</b><span>{sumPrimary("connection_attempt_count")} / {sumPrimary("successful_connection_count")}</span></div>
        <div className="list-row"><b>Reconnects / recoveries</b><span>{sumPrimary("reconnect_count")} / {sumPrimary("recovery_count")}</span></div>
        <div className="list-row"><b>REST snapshots loaded</b><span>{sumPrimary("snapshot_count")}</span></div>
        <div className="list-row"><b>Last disconnect reasons</b><span>{primarySymbols.filter(x=>x.last_disconnect_reason).length} streams have a disconnect record</span></div>
        <div className="list-row"><b>Sequence gaps</b><span className={sumPrimary("sequence_gaps")?"negative":""}>{sumPrimary("sequence_gaps")}</span></div>
        <div className="list-row"><b>Depth events received</b><span>{primarySymbols.reduce((n,x)=>n+(x.messages_received||0),0)}</span></div>
        <div className="list-row"><b>Primary stream error</b><span>{primarySymbols.filter(x=>x.error).length} symbol streams reporting errors</span></div>
        <div className="list-row"><b>Safety</b><span>{payload.summary?.safety||"PUBLIC FEEDS ONLY"}</span></div>
      </div>
      <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Symbol Streams</h2></div>
        {primarySymbols.length===0?<div className="empty-state">No Binance Demo symbol streams are active yet.</div>:primary.active_symbols?.map(symbol=>{const x=primary.symbol_status?.[symbol]||{};return <div className="event-row full" key={symbol}>
          <b>{symbol}</b><span className={"status-chip "+(x.connected&&x.synchronized&&!x.stale&&x.book_valid?"good":"negative")}>{x.connected&&x.synchronized&&!x.stale&&x.book_valid?"CONNECTED · SYNCED · FRESH":"NOT READY"}</span>
          <small>Book age {x.last_book_update_age_seconds==null?"--":x.last_book_update_age_seconds+"s"} · Update ID {x.last_update_id??"--"} · Sequence gaps {x.sequence_gaps??0}</small>
          <small>{x.error||x.last_disconnect_reason||"No stream error reported"}</small>
        </div>})}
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
      <div className="panel"><h2>Binance Demo Message Activity</h2>{Object.entries(unified.exchanges||{}).length===0?<div className="empty-state">No unified exchange messages recorded.</div>:Object.entries(unified.exchanges).map(([name,stats])=><div className="list-row" key={name}><b>{name.toUpperCase()}</b><span>Messages {stats.messages_received} · Last seen {stats.last_message_age_seconds==null?"--":stats.last_message_age_seconds+"s ago"}</span></div>)}
        <p className="subtle">This page refreshes with the existing polling cadence. Counts and timestamps are taken from backend diagnostics.</p>
      </div>
    </>;
  }

  function renderDashboard() {
    return <>
      {header("Dashboard","A concise live view of the trading system")}
      <div className="status-strip">
        <div><span className={connected?"dot green":"dot red"}/><b>{connected?"Backend reachable":"Backend unavailable"}</b></div>
        <span className="status-chip">{engineLabel}</span><span className="status-chip">{selectedLive?"BINANCE FUTURES LIVE":"BINANCE FUTURES DEMO"}</span>
      </div>
      {!connected && <div className="notice warning">Backend is not connected. Enter the API URL under Controls & Settings. No Binance Futures Demo data or engine state is available yet.</div>}
      {diagnostics && diagnostics.status !== "ok" && <div className="notice warning">Backend reports degraded component initialization. Check Diagnostics.</div>}
      <div className="stats-grid">
        {stat("Total P&L", money(totalPnl), "Realized + unrealized from selected Binance account", totalPnl>=0?"positive":"negative")}
        {stat("Open Positions", openPositions.length, selectedLive?"Binance Live positions":"Binance Demo positions")}
        {stat("Qualified Scanner Results", scanner?.candidate_count ?? opportunities.length, "Candidate coins returned")}
        {stat("Closed Trades", closed.length, "History returned by backend")}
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
          {openPositions.length===0 ? <div className="empty-state">No open Binance {selectedLive?"Live":"Demo"} positions returned.</div> : openPositions.slice(0,5).map(p=><div className="list-row" key={p.symbol}><div><b>{p.symbol}</b><small>{String(p.side||(Number(p.positionAmt)>=0?"LONG":"SHORT")).toUpperCase()} · {p.quantity??p.positionAmt}</small></div><div className="align-right"><b>{money(p.unRealizedProfit)}</b><small>Mark: {value(p.markPrice)}</small></div></div>)}
        </div>
        <div className="panel"><div className="panel-title"><h2>Backend & Feed</h2><button className="link-button" onClick={()=>setPage("controls")}>Details</button></div>
          <div className="list-row"><div><b>API Health</b><small>Last refresh {timeText(Date.now())}</small></div><span className={connected?"status-chip good":"status-chip bad"}>{connected?"OK":"OFFLINE"}</span></div>
          <div className="list-row"><div><b>{selectedLive?"Binance Live feeds":"Binance Demo feeds"}</b><small>{demoStreamRows.filter(x=>x.connected&&x.synchronized&&!x.stale&&x.book_valid).length}/{demoStreamRows.length} symbol streams healthy</small></div><span className={"status-chip "+(isLiveFeed?"good":"bad")}>{isLiveFeed?"CONNECTED":"NOT READY"}</span></div>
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
    const decisions=[...(runtime.recent_decisions||[])].slice().reverse();
    const opportunities=decisions.filter(d=>["BUY","SELL","WATCH","HOLD"].includes(String(d.decision||"").toUpperCase()));
    const scan=runtime.last_scan_summary||{};
    const progress=runtime.scan_progress||{};
    const stage1=runtime.pipeline?.stage1_universe||{};
    const stage2=runtime.pipeline?.stage2_eligibility||{};
    const stage3Count=scan.order_book_readiness?.requested??scan.shortlist_count??stage2.count??"--";
    const stage3Done=scan.decision_summary?.evaluated??runtime.decision_count??"--";
    const isRunning=["RUNNING","ACTIVE"].includes(String(runtime.state||control?.engine_state||"").toUpperCase());
    const wallet=demoAccount?.account?.total_wallet_balance;
    const inUse=demoAccount?.account?.total_position_initial_margin??demoAccount?.account?.total_initial_margin??demoAccount?.account?.total_maint_margin;
    const layers=[
      ["Order Book Imbalance","Bid vs ask depth pressure"],
      ["Absorption","Aggressive flow versus price response"],
      ["Liquidity Breakout","Break or reclaim of liquidity zones"],
      ["Aggressive Order Flow","Market-buy and market-sell activity"],
      ["Momentum","Directional price and activity acceleration"],
      ["Spread & Liquidity","Execution friction and available depth"],
      ["Volatility Regime","Closed-candle volatility classification"],
      ["Broader Market Context","BTC and market-wide directional context"],
      ["Risk & Execution Gate","Risk limits and entry permission"]
    ];
    const selected=selectedOpportunity||opportunities[0]||null;
    const decisionLayers=selected?layers.map(([label],i)=>{const key=["order_book_imbalance","absorption","liquidity_breakout","aggressive_order_flow","momentum","spread_liquidity","volatility_regime","broader_market_context","risk_execution"][i];return {key,label,detail:layers[i][1],data:selected.layers?.[key]||{}};}):[];
    const stageRow=(number,title,metric,sub,when,done)=> <div className="approved-stage-row" key={number}><span className="approved-stage-number">{number}</span><div className="approved-stage-copy"><b>{title}</b><strong>{metric}</strong><small>{sub}</small></div><div className="approved-stage-meta"><span className={"approved-stage-state "+(done?"ready":"")}>{done?"●":"○"} {done?"READY":"WAITING"}</span><small>{when}</small></div></div>;
    return <>
      <div className="approved-live-toolbar">
        <div className="approved-engine-state"><span className={"dot "+(isRunning?"green":"red")}/><div><b>{isRunning?"Auto Trading Active":"Auto Trading Inactive"}</b><small>Nine-layer engine · autonomous market monitoring</small></div></div>
        <button className={"approved-toggle "+(isRunning?"on":"")} onClick={()=>command(isRunning?"PAUSE":String(runtime.state||"").toUpperCase()==="PAUSED"?"RESUME":"START")} disabled={busy||!connected||!control?.autonomous_engine_integrated} aria-label={isRunning?"Pause automatic trading":"Start automatic trading"}><span/></button>
      </div>
      <div className="approved-account-strip">
        <div><small>Balance</small><b>{wallet!=null?money(wallet):"--"}</b></div>
        <div><small>In Use</small><b>{inUse!=null?money(inUse):"--"}</b></div>
        <div><small>Today's P&amp;L</small><b className={totalPnl>=0?"positive":"negative"}>{money(totalPnl)}</b></div>
      </div>
      <section className="approved-panel">
        <div className="approved-panel-heading"><div><span className="approved-section-icon">▤</span><h2>Trading Pipeline</h2></div><button className="approved-text-button" onClick={()=>setLivePanel("stages")}>Stage details ↗</button></div>
        {livePanel==="stages" ? <>
          <div className="approved-subview-heading"><button className="approved-back" onClick={()=>setLivePanel("overview")}>← Back</button><b>Pipeline · Stage Details</b></div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>01</span><div><b>Stage 1 · Universe</b><small>Market universe discovery</small></div><strong>{stage1.count??"--"}</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Schedule</small><b>Every 3 hours</b></div><div><small>Last completed</small><b>{timeText(stage1.last_success_at)}</b></div><div><small>Next scheduled</small><b>{timeText(stage1.next_scan_at)}</b></div><div><small>Universe pairs</small><b>{stage1.count??"--"}</b></div></div>
            <div className="approved-stage-result"><span className="dot green"/> Universe scan status · {stage1.error?"ERROR":"Completed / latest result available"}</div>
          </div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>02</span><div><b>Stage 2 · Eligibility</b><small>Market filtering &amp; qualification</small></div><strong>{stage2.count??"--"}</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Schedule</small><b>Every 3 minutes</b></div><div><small>Universe input</small><b>{stage2.universe_count??"--"}</b></div><div><small>Last completed</small><b>{timeText(stage2.last_success_at)}</b></div><div><small>Next scheduled</small><b>{timeText(stage2.next_scan_at)}</b></div></div>
            <div className="approved-stage-result"><span className="dot green"/> Eligibility filtering · {stage2.error?"ERROR":"Latest result available"}</div>
          </div>
          {stageRow("03","Stage 3 · Nine-Layer Engine",stage3Done+" evaluated","Monitored: "+stage3Count+" · Feed: "+(isLiveFeed?"Connected":"Not ready"),"Every 30 sec",isLiveFeed)}
          {stageRow("04","Stage 4 · Order Lifecycle","Immediate","Qualified signals handed to guarded execution","Immediate",true)}
        </> : <>
          {stageRow("01","Stage 1 · Universe",(stage1.count??"--")+" pairs","Market universe discovery", "Every 3 hours",!!stage1.last_success_at)}
          {stageRow("02","Stage 2 · Eligibility",(stage2.count??"--")+" eligible","Market filtering &amp; qualification", "Every 3 minutes",!!stage2.last_success_at)}
          {stageRow("03","Stage 3 · Nine-Layer Engine",stage3Done+" evaluated","Monitored: "+stage3Count+" · "+(isLiveFeed?"Feed connected":"Feed not ready"),"Every 30 sec",isLiveFeed)}
          {stageRow("04","Stage 4 · Order Lifecycle","Immediate","Qualified signals handed to guarded execution","Immediate",true)}
        </>}
        <div className="approved-pipeline-footer"><span>Pipeline flow</span><b>{stage1.count??"--"} pairs → {stage2.count??"--"} eligible → {stage3Done} evaluations → {openPositions.length} active positions</b></div>
      </section>
      {livePanel==="all-opportunities" ? <section className="approved-panel">
        <div className="approved-subview-heading"><button className="approved-back" onClick={()=>setLivePanel("overview")}>← Live overview</button><b>All Live Opportunities ({opportunities.length})</b></div>
        {opportunities.length===0?<div className="empty-state">No current opportunities from the backend.</div>:<div className="approved-opportunity-list">
          <div className="approved-opportunity-header"><span>Pair</span><span>Signal</span><span>Conf.</span><span>Price</span></div>
          {opportunities.map((d,i)=><button className="approved-opportunity-row" key={(d.symbol||"symbol")+"-all-"+i} onClick={()=>{setSelectedOpportunity(d);setLivePanel("opportunity");}}><b>{d.symbol||"--"}</b><span className={"approved-signal "+(String(d.decision).toUpperCase()==="BUY"?"buy":String(d.decision).toUpperCase()==="SELL"?"sell":"watch")}>{String(d.decision||"HOLD").toUpperCase()}</span><b>{d.consensus_ratio==null?(d.confidence!=null?Math.round(Number(d.confidence)*100)+"%":"--"):(Number(d.consensus_ratio)*100).toFixed(0)+"%"}</b><span>{value(d.price??d.current_price??d.mark_price)}</span><span className="approved-row-chevron">›</span></button>)}
        </div>}
      </section> : livePanel==="opportunity"&&selected ? <section className="approved-panel">
        <div className="approved-subview-heading"><button className="approved-back" onClick={()=>setLivePanel("overview")}>← Opportunities</button><b>Nine-Layer Analysis</b></div>
        <div className="approved-opportunity-title"><div><b>{selected.symbol||"Unknown symbol"}</b><small>{timeText(selected.evaluated_at||runtime.last_scan_time)} · Binance Futures Demo</small></div><span className={"approved-signal "+(String(selected.decision).toUpperCase()==="BUY"?"buy":"sell")}>{String(selected.decision||"HOLD").toUpperCase()}</span></div>
        <div className="approved-opportunity-summary"><div><small>Total Score</small><b>{value(selected.score)}</b></div><div><small>Consensus</small><b>{selected.consensus_ratio==null?"--":(Number(selected.consensus_ratio)*100).toFixed(1)+"%"}</b></div><div><small>Decision</small><b>{String(selected.decision||"--").toUpperCase()}</b></div></div>
        <div className="approved-layer-list">{decisionLayers.map((layer,i)=>{const d=layer.data||{};const direction=String(d.direction||"N/A").toUpperCase();return <div className="approved-layer-row" key={layer.key}><span className="approved-layer-index">{i+1}</span><div className="approved-layer-main"><b>{layer.label}</b><small>{layer.detail}</small><small>{(d.reasons||[]).join(" · ")||d.reason||"Layer evidence returned by backend"}</small></div><div className="approved-layer-result"><b>{direction}</b><small>{d.score??"--"}</small></div></div>})}</div>
        <div className="approved-stage-result">Execution eligibility: <b>{selected.entry_eligible===true?"ELIGIBLE":"NOT ELIGIBLE / NOT CONFIRMED"}</b> · Risk and execution gate remains authoritative.</div>
      </section> : livePanel==="opportunity" ? <section className="approved-panel"><div className="approved-subview-heading"><button className="approved-back" onClick={()=>setLivePanel("overview")}>← Opportunities</button><b>Nine-Layer Analysis</b></div><div className="empty-state">No opportunity details are currently available from the backend.</div></section> : <section className="approved-panel">
        <div className="approved-panel-heading"><div><span className="approved-section-icon">⌁</span><h2>Live Opportunities ({opportunities.length})</h2></div><button className="approved-text-button" onClick={()=>setLivePanel("all-opportunities")}>View all ↗</button></div>
        {opportunities.length===0?<div className="empty-state">No current opportunities. The list will populate from actual backend decisions when available.</div>:<div className="approved-opportunity-list">
          <div className="approved-opportunity-header"><span>Pair</span><span>Signal</span><span>Conf.</span><span>Price</span></div>
          {opportunities.slice(0,5).map((d,i)=><button className="approved-opportunity-row" key={(d.symbol||"symbol")+"-"+i} onClick={()=>{setSelectedOpportunity(d);setLivePanel("opportunity");}}><b>{d.symbol||"--"}</b><span className={"approved-signal "+(String(d.decision).toUpperCase()==="BUY"?"buy":String(d.decision).toUpperCase()==="SELL"?"sell":"watch")}>{String(d.decision||"HOLD").toUpperCase()}</span><b>{d.consensus_ratio==null?(d.confidence!=null?Math.round(Number(d.confidence)*100)+"%":"--"):(Number(d.consensus_ratio)*100).toFixed(0)+"%"}</b><span>{value(d.price??d.current_price??d.mark_price)}</span><span className="approved-row-chevron">›</span></button>)}
        </div>}
      </section>}
      <div className="approved-live-footer"><span className={"dot "+(liveStatusError?"red":"green")}/><span>{liveStatusError?"Live status delayed: "+liveStatusError:"Live data · refreshed "+timeText(liveStatusUpdated)}</span><button className="approved-text-button" onClick={refreshAll}>Refresh</button></div>
    </>;
  }
  function renderPositions() {
    const activeReservations=selectedLive?(executionPositions?.active_reservations||[]):(demoAccount?.active_reservations||[]);
    const liveStatus=executionEnvironmentStatus?.live||{};
    const liveCloseReady=liveStatus.schema_isolation_certified_flag===true&&liveStatus.execution_router_ready===true&&liveStatus.last_read_only_preflight?.read_only_preflight_passed===true&&liveStatus.last_read_only_preflight?.position_mode==="ONE_WAY"&&liveStatus.private_stream?.connected===true&&liveStatus.reconciliation?.complete===true;
    return <>{header("Positions",`Open Binance Futures ${selectedLive?"Live":"Demo"} positions and closed trades`)}
      <div className="approved-position-summary"><div><small>Active Positions</small><b>{openPositions.length}</b></div><div><small>Total P&amp;L</small><b className={totalPnl>=0?"positive":"negative"}>{money(totalPnl)}</b></div><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
      <section className="approved-panel"><div className="approved-panel-heading"><div><span className="approved-section-icon">▣</span><h2>Active Positions ({openPositions.length})</h2></div><span className="positive">{money(totalPnl)}</span></div>
        {openPositions.length===0?<div className="empty-state">No open Binance Futures {selectedLive?"Live":"Demo"} positions.</div>:openPositions.map(p=>{const lots=activeReservations.filter(r=>String(r.symbol||"").toUpperCase()===String(p.symbol||"").toUpperCase());return <div className="approved-position-card" key={p.position_id||p.symbol}><div className="approved-position-head"><div><b>{p.symbol}</b><small>Entry {value(p.entryPrice)} · Size {value(p.positionAmt)}</small></div><span className={"side-pill "+(Number(p.positionAmt)>=0?"long":"short")}>{Number(p.positionAmt)>=0?"LONG":"SHORT"}</span></div><div className="approved-position-metrics"><div><small>Entry</small><b>{value(p.entryPrice)}</b></div><div><small>Mark</small><b>{value(p.markPrice)}</b></div><div><small>Leverage</small><b>{value(p.leverage)}x</b></div><div><small>Unrealized P&amp;L</small><b className={Number(p.unRealizedProfit)>=0?"positive":"negative"}>{money(p.unRealizedProfit)}</b></div></div><div className="reservation-list">{lots.length===0?<small>No matching app-managed reservation. Manage this position directly in Binance.</small>:lots.map(lot=><div className="approved-stage-row" key={lot.idempotency_key}><div className="approved-stage-copy"><b>{String(lot.side||"").toUpperCase()} · {lot.status}</b><small>SL {value(lot.stop_loss_price)} · TP {value(lot.take_profit_price)} · {lot.execution_mode||"managed"}</small></div><button className="btn danger small" onClick={()=>closeSelectedPosition(lot.idempotency_key,p.symbol)} disabled={!lot.idempotency_key||lot.status!=="OPEN"||(selectedLive&&!liveCloseReady)||positionCloseBusyKey===lot.idempotency_key}>{positionCloseBusyKey===lot.idempotency_key?"Closing…":"Close protected lot"}</button></div>)}</div></div>})}
      </section>
      <section className="approved-panel"><div className="approved-panel-heading"><div><span className="approved-section-icon">◷</span><h2>Closed Trade History</h2></div></div>{closed.length===0?<div className="empty-state">No closed trades recorded.</div>:closed.slice().reverse().map((t,i)=><div className="approved-stage-row" key={t.idempotency_key||i}><div className="approved-stage-copy"><b>{t.symbol} · {String(t.side).toUpperCase()}</b><small>Closed {timeText(t.closed_ms)}</small></div><div className="approved-stage-meta"><strong className={Number(t.net_pnl)>=0?"positive":"negative"}>{money(t.net_pnl)}</strong><small>Exit {value(t.exit_price)}</small></div></div>)}</section>
    </>;
  }
  function renderWatchlist() {
    const list=control?.watchlist||[];
    return <>{header("Watchlist","Symbols the operator has added to the control list")}<div className="panel"><div className="panel-title"><h2>Tracked Symbols</h2><span className="subtle">{list.length} listed</span></div><div className="add-symbol"><input placeholder="Enter symbol e.g. XRPUSDT" value={symbolInput} onChange={e=>setSymbolInput(e.target.value)} onKeyDown={e=>e.key==="Enter"&&addCoin()}/><button className="btn primary" onClick={addCoin} disabled={busy||!connected}>Add Symbol</button></div>{list.length===0?<div className="empty-state">Watchlist empty.</div>:list.map(s=><div className="list-row" key={s}><div><b>{s}</b><small>Operator watchlist · does not authorize a trade</small></div><button className="btn danger-outline small" onClick={()=>removeCoin(s)} disabled={busy||!connected}>Remove</button></div>)}</div><div className="notice">Watchlist changes currently update the backend control service's in-memory list. Scanner/strategy integration and persistence are not yet connected.</div></>;
  }
  function renderControls() {
    const cfg=Object.keys(configDraft||{}).length?configDraft:(control?.config||{});
    const riskHalt=control?.runtime?.risk_kill_switch||{};
    const isConsecutiveLossCooldown=riskHalt.reason==="CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED";
    const live=executionEnvironmentStatus?.live||{};
    const livePreflight=live.last_read_only_preflight||{};
    const liveRouterReady=live.execution_router_ready===true;
    const liveKillActive=live.kill_switch?.active!==false;
    const liveCanArm=liveRouterReady&&live.schema_isolation_certified_flag===true&&live.risk_storage_ready===true&&live.credentials_configured===true&&live.server_execution_enabled===true&&live.router_certified_flag===true&&livePreflight.read_only_preflight_passed===true&&livePreflight.position_mode==="ONE_WAY"&&livePreflight.arm_eligible===true&&live.private_stream?.connected===true&&live.reconciliation?.complete===true&&liveKillActive&&selectedLive;
    const liveCanPreflight=live.risk_storage_ready===true&&live.credentials_configured===true;
    const liveCanConnect=liveRouterReady&&live.schema_isolation_certified_flag===true&&selectedLive&&liveCanPreflight&&livePreflight.read_only_preflight_passed===true&&livePreflight.position_mode==="ONE_WAY";
    return <>{header("Controls & Settings","Operator decisions sent to and validated by the backend")}
      <div className="panel connection-panel"><h2>Backend Connection</h2><label>Backend API URL<input placeholder="https://your-backend-host" value={apiBase} onChange={e=>setApiBase(e.target.value)}/></label><label>Control API token<input type="password" placeholder="Backend CONTROL_API_TOKEN" value={token} onChange={e=>{const next=e.target.value;setToken(next);localStorage.setItem("ofs_token",next);setControlAuthStatus("CHECKING");}}/></label><div className="control-buttons"><button className="btn primary" onClick={refreshAll}>Test / Refresh Connection</button></div><p className="subtle">Token is saved in this browser's local storage. Configure CONTROL_API_TOKEN on your backend before using controls.</p></div>
      <div className="panel"><div className="panel-title"><h2>Engine State</h2><span className="status-chip">{engineLabel}</span></div><p className="notice warning">Execution mode is Binance Futures {selectedLive?"Live":"Demo"}. Live entries require certified database isolation, router and server flags, read-only account preflight, private-stream reconciliation, explicit arming and verified protective orders.</p><div className="list-row"><b>Emergency risk halt</b><span className="status-chip">{control?.runtime?.risk_kill_switch?.active ? "ACTIVE — ENTRIES BLOCKED" : "CLEAR"}</span></div><div className="list-row"><b>Automatic Binance {selectedLive?"Live":"Demo"} execution</b><span className="status-chip">{control?.runtime?.automatic_exchange_order_execution ? "ENABLED" : "BLOCKED"}</span></div>{(selectedLive?(control?.runtime?.automatic_live_execution_blockers||[]):(control?.runtime?.automatic_demo_execution_blockers||[])).length>0&&<p className="subtle">Execution blockers: {(selectedLive?(control.runtime.automatic_live_execution_blockers||[]):(control.runtime.automatic_demo_execution_blockers||[])).join(", ")}</p>}{control?.runtime?.risk_kill_switch?.active && <button className="btn warn wide" onClick={resetEmergencyRiskHalt} disabled={busy||!connected||(!isConsecutiveLossCooldown&&control?.runtime?.state!=="STOPPED")}>{isConsecutiveLossCooldown?"Unlock Consecutive-Loss Cooldown Early":"Reset Emergency Risk Halt (runtime must be stopped)"}</button>}<div className="control-buttons"><button className="btn primary" onClick={()=>command("START")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Start</button><button className="btn warn" onClick={()=>command("PAUSE")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Pause New Entries</button><button className="btn secondary" onClick={()=>command("RESUME")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Resume</button><button className="btn danger" onClick={()=>command("STOP")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Stop</button><button className="btn danger-outline" onClick={()=>command("EMERGENCY_HALT")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Emergency Halt</button></div></div>
      <div className="panel"><div className="panel-title"><h2>Trading Preferences</h2><span className="subtle">Saved to backend configuration only</span></div><div className="settings-grid"><label>Execution Environment<select value={cfg.execution_environment||"BINANCE_FUTURES_DEMO"} disabled={!liveRouterReady||busy} onChange={e=>{const selected=e.target.value;const liveSelected=selected==="BINANCE_FUTURES_LIVE";setConfigDraft(prev=>({...prev,execution_environment:selected,entry_mode:liveSelected?"AUTONOMOUS_LIVE":"AUTONOMOUS_DEMO",demo_auto_execution_enabled:liveSelected?false:prev.demo_auto_execution_enabled,live_auto_execution_enabled:liveSelected?prev.live_auto_execution_enabled:false}));}}><option value="BINANCE_FUTURES_DEMO">Binance Futures Demo</option><option value="BINANCE_FUTURES_LIVE" disabled={live.schema_isolation_certified_flag!==true}>Binance Futures Live {live.schema_isolation_certified_flag===true?"":"(database isolation not certified)"}</option></select></label><label>Trading Direction<select value={cfg.trading_direction||"BOTH"} onChange={e=>setConfigDraft(prev=>({...prev,trading_direction:e.target.value}))}><option value="BOTH">Long & Short</option><option value="LONG">Long Only</option><option value="SHORT">Short Only</option></select></label><label>Engine Session Duration<select value={Number(cfg.run_duration_seconds||604800)} onChange={e=>setConfigDraft(prev=>({...prev,run_duration_seconds:Number(e.target.value)}))}><option value={3600}>1 hour</option><option value={7200}>2 hours</option><option value={86400}>24 hours (1 day)</option><option value={604800}>7 days</option></select></label></div><p className="subtle">The selected duration is saved to Supabase and applies to the current running session while preserving elapsed time. Render restarts or service limits can still interrupt a session; the duration does not guarantee uninterrupted hosting.</p><div className="notice warning">Binance Futures Demo is the default. Live selection remains locked until database isolation and router certification are verified; switching also requires both accounts to be flat with no open orders or active reservations.</div>{isConsecutiveLossCooldown&&<p className="notice warning">Consecutive-loss cooling lock: 2 hours. {riskHalt.cooldown_remaining_seconds!=null?Math.ceil(riskHalt.cooldown_remaining_seconds/60)+" minutes remaining. ":""}Scheduled expiry: {riskHalt.cooldown_until_ms?new Date(riskHalt.cooldown_until_ms).toLocaleString():"not available"}. You may unlock early; reservation-ledger, unresolved-order and SL/TP safety checks still apply.</p>}<div className="toggle-grid"><label className="toggle-row"><span>Demo persistent kill switch (checked = Demo automatic halt triggers enabled)</span><input type="checkbox" checked={demoStatus?.persistent_risk_ledger?.kill_switch_enabled!==false} disabled={busy||!connected||demoStatus?.persistent_risk_ledger?.status!=="VERIFIED"} onChange={e=>setPersistentDemoKillSwitch(e.target.checked)}/></label></div><p className="subtle">Unchecked: automatic persistent kill-switch triggers and the two-hour consecutive-loss lock are disabled, and any existing persistent latch/cooldown is cleared. Checked: the configured automatic triggers can activate the persistent halt. This test-mode toggle does not disable per-order stop-loss/take-profit placement and verification, fill reconciliation, or emergency handling of an unprotected position.</p><div className="toggle-grid">{cfg.entry_mode==="AUTONOMOUS_DEMO"&&<label className="toggle-row"><span>Enable automatic Binance Demo orders</span><input type="checkbox" checked={Boolean(cfg.demo_auto_execution_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,demo_auto_execution_enabled:e.target.checked}))}/></label>}{cfg.entry_mode==="AUTONOMOUS_LIVE"&&<label className="toggle-row"><span>Enable automatic Binance Live orders (server flags and explicit arm still required)</span><input type="checkbox" checked={Boolean(cfg.live_auto_execution_enabled)} disabled={!liveRouterReady} onChange={e=>setConfigDraft(prev=>({...prev,live_auto_execution_enabled:e.target.checked}))}/></label>}<label className="toggle-row"><span>Market regime filter</span><input type="checkbox" checked={Boolean(cfg.market_regime_filter_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,market_regime_filter_enabled:e.target.checked}))}/></label></div><h3 className="subsection-title">Strategy Enable / Disable</h3><div className="toggle-grid">{Object.entries(cfg.strategy_enabled||{}).map(([key,on])=><label className="toggle-row" key={key}><span>{key.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(on)} onChange={e=>setConfigDraft(prev=>({...prev,strategy_enabled:{...(prev.strategy_enabled||cfg.strategy_enabled),[key]:e.target.checked}}))}/></label>)}</div><p className="subtle">These switches are persisted to Supabase when you save. An unchecked strategy remains disabled after a backend restart until you enable it and save again.</p><button className="btn primary wide" onClick={saveConfig} disabled={busy||!connected}>Save Operator Switches & Session Settings</button></div>
      <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Execution Readiness</h2><span className="status-chip">{demoStatus?.execution_route_enabled?"READY":"LOCKED"}</span></div>{demoStatus?<><div className="list-row"><b>Server execution feature flag</b><span className="status-chip">{demoStatus.demo_execution_feature_flag?"ENABLED":"DISABLED"}</span></div><div className="list-row"><b>Persistent PostgreSQL risk ledger</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.status||"UNKNOWN"}</span></div><div className="list-row"><b>Persistent kill switch</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.kill_switch_active?"ACTIVE — BLOCKED":demoStatus.persistent_risk_ledger?.kill_switch_active===false?"CLEAR":"UNKNOWN"}</span></div><div className="list-row"><b>Demo credentials</b><span className="status-chip">{demoStatus.demo_credentials_configured?"CONFIGURED":"MISSING"}</span></div><div className="list-row"><b>Demo book ticker / account / filters</b><span className="status-chip">{[demoStatus.demo_readiness?.book_ticker,demoStatus.demo_readiness?.account,demoStatus.demo_readiness?.exchange_filters].join(" / ")}</span></div><div className="list-row"><b>Automatic order route</b><span className="status-chip">{demoStatus.execution_route_enabled?"AVAILABLE":"LOCKED"}</span></div><p className="subtle">This is a read-only readiness check. It does not place an order. Refresh to recheck Binance Demo account access and exchange filters.</p></>:<div className="empty-state">Demo readiness could not be loaded. Check backend connectivity and refresh.</div>}<button className="btn secondary wide" onClick={refreshAll} disabled={refreshingEvidence||!connected}>Refresh Demo readiness</button></div>
      <div className="panel live-integration-panel">
        <div className="panel-title"><h2>Binance Futures Live Integration</h2><span className="subtle">{liveRouterReady?"Router wired":"Router not wired"}</span></div>
        <p className="subtle">Live order entry remains fail-closed. The backend requires three independent Render flags, including database-isolation certification, a successful read-only account preflight, a connected private stream, completed reconciliation and explicit operator arming. API secrets are never displayed here.</p>
        <div className="stats-grid">
          <div className="stat-card"><span>Live credentials</span><strong>{live.credentials_configured?"Configured":"Not configured"}</strong></div>
          <div className="stat-card"><span>Live ledger connectivity</span><strong>{live.risk_storage_ready?"Available":"Unavailable"}</strong></div>
          <div className="stat-card"><span>Server entry flag</span><strong>{live.server_execution_enabled?"Enabled":"Disabled"}</strong></div>
          <div className="stat-card"><span>Router certification flag</span><strong>{live.router_certified_flag?"Enabled":"Disabled"}</strong></div>
          <div className="stat-card"><span>Database isolation</span><strong>{live.schema_isolation_certified_flag?"Certified":"Not certified"}</strong></div>
          <div className="stat-card"><span>Read-only preflight</span><strong>{livePreflight.read_only_preflight_passed?"Passed":"Pending / failed"}</strong></div>
          <div className="stat-card"><span>Position mode</span><strong>{livePreflight.position_mode||"Not checked"}</strong></div>
          <div className="stat-card"><span>Open orders</span><strong>{livePreflight.open_orders??"Not checked"}</strong></div>
          <div className="stat-card"><span>Active reservations</span><strong>{livePreflight.active_reservations??"Not checked"}</strong></div>
          <div className="stat-card"><span>Private stream</span><strong>{live.private_stream?.connected?"Connected":"Disconnected"}</strong></div>
          <div className="stat-card"><span>Reconciliation</span><strong>{live.reconciliation?.complete?"Complete":"Incomplete"}</strong></div>
          <div className="stat-card"><span>Startup recovery</span><strong>{live.startup_recovery?.complete?"Recovered":live.startup_recovery?.attempted?"Failed / blocked":"Not armed"}</strong></div>
          <div className="stat-card"><span>Live persistent kill switch</span><strong>{liveKillActive?"ACTIVE — BLOCKED":"CLEAR"}</strong></div>
          <div className="stat-card"><span>Live entry armed</span><strong>{live.execution_armed?"ARMED":"DISARMED"}</strong></div>
          <div className="stat-card"><span>Persistent Live halt</span><strong>{liveKillActive?"ACTIVE":"CLEARED"}</strong></div>
          <div className="stat-card"><span>Live execution</span><strong>{live.execution_armed?"ARMED":"DISARMED"}</strong></div>
        </div>
        <div className="control-buttons">
          <button className="btn secondary" onClick={runLivePreflight} disabled={!connected||!liveCanPreflight||liveActionBusy}>{liveActionBusy?"Working…":"Run read-only preflight"}</button>
          <button className="btn secondary" onClick={connectLivePrivateStream} disabled={!connected||!liveCanConnect||liveActionBusy}>Reconcile & connect private stream</button>
          <button className="btn primary" onClick={armLiveExecution} disabled={!connected||!liveCanArm||liveActionBusy}>Arm Live</button>
          <button className="btn danger" onClick={disarmLiveExecution} disabled={!connected||live.schema_isolation_certified_flag!==true||!live.risk_storage_ready||liveKillActive||liveActionBusy}>Disarm Live</button>
        </div>
        {liveActionResult&&<pre className="diagnostic">{JSON.stringify(liveActionResult,null,2)}</pre>}
        {!executionEnvironmentStatus&&<div className="empty-state">Live environment diagnostics are not available from the current backend deployment.</div>}
      </div>
      <div className="panel"><div className="panel-title"><h2>Risk & Position Limits</h2><span className="subtle">Range-validated by backend</span></div><div className="settings-grid">{CONFIG_FIELDS.map(([key,label,min,max,step])=><label key={key}>{label}<input type="number" min={min} max={max} step={step} value={cfg[key]??""} onChange={e=>setConfigDraft(prev=>({...prev,[key]:Number(e.target.value)}))}/></label>)}</div><div className="toggle-grid"><label className="toggle-row"><span>Apply single-position notional limit to automatic entries</span><input type="checkbox" checked={cfg.enforce_single_position_notional===true} onChange={e=>setConfigDraft(prev=>({...prev,enforce_single_position_notional:e.target.checked}))}/></label><label className="toggle-row"><span>Apply total account-exposure limit to automatic entries</span><input type="checkbox" checked={cfg.enforce_total_exposure===true} onChange={e=>setConfigDraft(prev=>({...prev,enforce_total_exposure:e.target.checked}))}/></label></div><p className="subtle">Both caps default to enforced for automatic entries in the selected Binance environment and can be explicitly changed by the operator. Manual entries use their separate per-order checkboxes. Live execution remains independently gated by its certified risk engine. Per-trade loss sizing, daily loss, aggregate stop-risk, available margin, exchange filters, leverage limits and mandatory SL/TP protection remain active regardless.</p><div className="toggle-grid">{["trailing_stop_enabled","trailing_take_profit_enabled","break_even_enabled"].map(k=><label className="toggle-row" key={k}><span>{k.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(cfg[k])} onChange={e=>setConfigDraft(prev=>({...prev,[k]:e.target.checked}))}/></label>)}</div><button className="btn primary wide" onClick={saveConfig} disabled={busy||!connected}>Save Risk & Management Settings</button><p className="subtle">Risk checks use the authenticated Binance {selectedLive?"Live":"Demo"} wallet, selected-environment positions and the corresponding isolated PostgreSQL risk ledger. If account or ledger data is unavailable, new entries are blocked.</p></div>
      <div className="panel"><h2>Market Data Source</h2>
        <div className="list-row"><b>Supported venue</b><span>{selectedLive?"BINANCE FUTURES LIVE":"BINANCE FUTURES DEMO"}</span></div>
        <div className="list-row"><b>Combined stream groups</b><span>{marketObs?.primary_binance_stream?.websocket_group_count??marketObs?.primary_binance_demo_stream?.websocket_group_count??0}</span></div>
        <div className="list-row"><b>Qualified symbols subscribed</b><span>{marketObs?.primary_binance_stream?.active_symbols?.length??marketObs?.primary_binance_demo_stream?.active_symbols?.length??0}</span></div>
        <div className="list-row"><b>Healthy synchronized books</b><span>{marketObs?.summary?.healthy_feed_count??0}</span></div>
        <p className="subtle">Market data follows the selected Binance Futures execution environment. Live order entry remains separately gated and disabled until certification.</p>
      </div>
      <div className="panel"><h2>Runtime Diagnostics</h2><pre className="diagnostic">{JSON.stringify({health,diagnostics,control},null,2)}</pre></div>
    </>;
  }

  const pages={dashboard:renderDashboard,marketdata:renderMarketData,test:renderTestCenter,activity:renderActivity,positions:renderPositions,watchlist:renderWatchlist,controls:renderControls};
  return <div className="app-root"><aside className="desktop-nav"><div className="brand-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><nav>{NAV.map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>{setPage(n.key);if(n.key==="activity")setLivePanel("overview");}}><span className="nav-symbol">{n.icon}</span>{n.label}</button>)}</nav><div className="nav-foot"><span className={connected?"dot green":"dot red"}/>{connected?"API reachable":"API offline"}<small>Remote operator console</small></div></aside><main className="main"><div className="mobile-top"><div className="brand-mark small-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><button className="refresh" onClick={refreshAll}>↻</button></div><div className="page-content">{pages[page]()}</div><footer className="footnote">OrderFlow Scalper · Remote Operator Console · {selectedLive?"Binance Futures Live · guarded":"Binance Futures Demo"}</footer></main><nav className="mobile-nav">{NAV.filter(n=>["dashboard","marketdata","activity","positions","controls"].includes(n.key)).map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>{setPage(n.key);if(n.key==="activity")setLivePanel("overview");}}><span>{n.icon}</span><small>{n.key==="marketdata"?"Feed":n.key==="activity"?"Live":n.key==="positions"?"Positions":n.key==="controls"?"Control":"Dashboard"}</small></button>)}</nav>{notice&&<div className="toast" onClick={()=>setNotice("")}>{notice}<span>×</span></div>}</div>;
}