import { Component, useEffect, useMemo, useRef, useState } from "react";
import FlowTradingWorkspace from "./FlowTradingWorkspace.jsx";
import TradeReplay from "./TradeReplay.jsx";
import DecisionHistory from "./DecisionHistory.jsx";

const NAV = [
  { key: "dashboard", label: "Dashboard", icon: "⌂" },
  { key: "marketdata", label: "Feed Monitor", icon: "⌁" },
  { key: "orderflow", label: "Flow", icon: "⇄" },
  { key: "charts", label: "Charts", icon: "⌁" },
  { key: "test", label: "Test Center", icon: "▣" },
  { key: "decision", label: "Decision", icon: "◷" },
  { key: "positions", label: "Positions & Trades", icon: "▤" },
  { key: "watchlist", label: "Watchlist", icon: "☆" },
  { key: "alerts", label: "Market Alerts", icon: "◉" },
  { key: "controls", label: "Controls & Settings", icon: "⚙" },
];
const CONFIG_FIELDS = [
  ["risk_per_trade_pct", "Risk per trade (%)", 0.01, 100, 0.01],
  ["initial_stop_loss_pct", "Demo initial stop loss (%)", 0.05, 20, 0.05],
  ["max_daily_loss_pct", "Daily loss limit (%)", 0.1, 100, 0.1],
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

class FlowTabErrorBoundary extends Component {
  constructor(props) {
    super(props);
    this.state = { error: null };
  }
  static getDerivedStateFromError(error) {
    return { error };
  }
  componentDidCatch(error, info) {
    console.error("Flow tab render failure", error, info?.componentStack || "");
  }
  render() {
    if (this.state.error) {
      return <section className="panel" role="alert">
        <h2>Flow tab could not render</h2>
        <p className="subtle">The Flow screen encountered a display error. Other tabs remain available.</p>
        <pre className="diagnostic">{String(this.state.error?.message || this.state.error)}</pre>
        <button className="btn secondary wide" onClick={() => this.setState({ error: null })}>Retry Flow screen</button>
      </section>;
    }
    return this.props.children;
  }
}

export default function App() {
  const [page, setPage] = useState("dashboard");
  const [chartsMounted, setChartsMounted] = useState(false);
  const [replayEntryOrderId, setReplayEntryOrderId] = useState(null);
  const [decisionReturnId, setDecisionReturnId] = useState(null);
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
  const [protectionAudit, setProtectionAudit] = useState(null);
  const [protectionAuditBusy, setProtectionAuditBusy] = useState(false);\n  const [protectionCheckSymbol, setProtectionCheckSymbol] = useState("BTCUSDT");\n  const [protectionCheckBusy, setProtectionCheckBusy] = useState(false);\n  const [protectionCheckResult, setProtectionCheckResult] = useState([]);
  const [positionPrices, setPositionPrices] = useState({});
  const [positionTape, setPositionTape] = useState({});
  const [closingSymbols, setClosingSymbols] = useState({});
  const [positionCloseError, setPositionCloseError] = useState("");
  const [dashboardMetrics, setDashboardMetrics] = useState(null);
  const [control, setControl] = useState(null);
  const [events, setEvents] = useState([]);
  const [scanner, setScanner] = useState(null);
  const [marketAlert, setMarketAlert] = useState(null);
  const [marketAlertBusy, setMarketAlertBusy] = useState(false);
  const [marketAlertError, setMarketAlertError] = useState("");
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
  const [manualDemo, setManualDemo] = useState({symbol:"ETHUSDT",side:"BUY",amount_usdt:"100",stop_loss_pct:"0.25",take_profit_pct:"0.5",leverage:"20",confirm_demo_only:false,enforce_single_position_notional:false,enforce_total_exposure:false});
  const [manualDemoResult, setManualDemoResult] = useState(null);
  const [manualDemoBusy, setManualDemoBusy] = useState(false);
  const [manualContractRules, setManualContractRules] = useState(null);
  const [manualContractLoading, setManualContractLoading] = useState(false);
  const [manualContractError, setManualContractError] = useState("");
  const [momentumAssessment, setMomentumAssessment] = useState(null);
  const [momentumAssessmentBusy, setMomentumAssessmentBusy] = useState(false);
  const [momentumAssessmentError, setMomentumAssessmentError] = useState("");
  const manualContractRequestId = useRef(0);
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

  const positionsRefreshInFlight = useRef(false);

  async function refreshPositions() {
    if (!base || positionsRefreshInFlight.current) return;
    positionsRefreshInFlight.current = true;
    try {
      const result = await api("/api/phase6-demo/positions");
      setDemoAccount(result);
      setHistory(result);
    } catch {
      // Preserve the last confirmed snapshot; the next short poll retries.
    } finally {
      positionsRefreshInFlight.current = false;
    }
  }

  async function refreshAll() {
    if (!base) {
      setConnected(false);
      setEvidenceRefreshSummary({ ok: false, message: "Refresh not completed: backend API URL is missing.", errors: ["Backend API URL is not configured."] });
      setEvidenceLastUpdated(new Date());
      return;
    }
    setRefreshingEvidence(true);
    const endpointNames = ["Backend health", "Monitoring diagnostics", "Exchange status", "Binance Demo positions", "Control status", "Control event log", "Demo trade history", "Monitoring event log", "Decision engine", "Persistence & recovery", "Risk status", "Market-feed observability", "Binance Demo execution readiness"];
    try {
      const results = await Promise.allSettled([
        api("/health"), api("/api/monitoring/diagnostics"), api("/api/exchanges/status"),
        api("/api/control/status"), api("/api/control/events"),
        api("/api/monitoring/events?limit=100"),
        api("/api/decision-engine/status"), api("/api/phase6-recovery/status"), api("/api/risk/status"), api("/api/market-data/observability"), api("/api/phase6-demo/status?symbol=BTCUSDT")
      ]);
      const [h,d,x,controlStatus,controlLog,monitorLog,decision,persist,risk,feed,demo] = results;
      if (h.status === "fulfilled") { setHealth(h.value); setConnected(true); } else { setHealth(null); setConnected(false); }
      setDiagnostics(d.status==="fulfilled" ? d.value : null);
      setExchanges(x.status==="fulfilled" ? x.value : null);
      // Positions are refreshed by the dedicated 2-second lightweight poll.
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
      // Keep the last confirmed trade-history snapshot; position polling is independent.
      setDecisionStatus(decision.status==="fulfilled" ? decision.value : null);
      setPersistenceStatus(persist.status==="fulfilled" ? persist.value : null);
      setRiskStatus(risk.status==="fulfilled" ? risk.value : null);
      setMarketObs(feed.status==="fulfilled" ? feed.value : null);
      setDemoStatus(demo.status==="fulfilled" ? demo.value : null);
      let dashboardMetricsError = null;
      try {
        const stage2LastSuccess = decision.status==="fulfilled" ? decision.value?.runtime?.pipeline?.stage2_eligibility?.last_success_at : null;
        const stage2StartMs = stage2LastSuccess ? Date.parse(stage2LastSuccess) : null;
        const metricsPath = stage2StartMs != null && Number.isFinite(stage2StartMs) ? "/api/phase6-demo/dashboard-metrics?window_start_ms="+encodeURIComponent(stage2StartMs) : "/api/phase6-demo/dashboard-metrics";
        setDashboardMetrics(await api(metricsPath));
      } catch (metricsError) {
        setDashboardMetrics(null);
        dashboardMetricsError = "Durable dashboard metrics: "+(metricsError?.message||"request failed");
      }
      if (feed.status === "fulfilled") {
        const activeBooks = Object.keys(feed.value?.unified_market_data?.books || {}).filter(key => key.startsWith("binance:"));
        const selected = activeBooks.includes("binance:" + imbalanceSymbol) ? imbalanceSymbol : (activeBooks[0]?.split(":")[1] || "");
        if (selected) {
          void refreshImbalance(selected);
          void refreshLiquidity(selected);
        }
      }
      const failed = [...results.map((result,index) => result.status === "rejected" ? endpointNames[index] + ": " + (result.reason?.message || "request failed") : null).filter(Boolean), dashboardMetricsError].filter(Boolean);
      setEvidenceLastUpdated(new Date());
      setEvidenceRefreshSummary({ ok: failed.length === 0, message: failed.length === 0 ? "Refresh completed successfully. All 13 evidence requests and durable dashboard metrics returned data." : "Refresh completed with " + failed.length + " failed request(s). Successful sections were updated.", errors: failed });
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

  async function checkMarketSuitability() {
    if (!base || marketAlertBusy) return;
    setMarketAlertBusy(true); setMarketAlertError("");
    try {
      const result = await api("/api/market-alerts/check");
      setMarketAlert(result);
      if (result.notify && typeof window !== "undefined" && "Notification" in window && Notification.permission === "granted") {
        new Notification("ORDERFLOW SCALPER — SCALPING SUITABLE", {
          body: "Market Suitability Score: " + result.score + "/100 · " + result.regime.replaceAll("_", " "),
          tag: "orderflow-scalping-suitability-" + result.scanned_at_ms,
          renotify: true
        });
      }
    } catch (error) {
      setMarketAlertError(error?.message || "Market suitability check failed.");
    } finally { setMarketAlertBusy(false); }
  }

  async function enableMarketNotifications() {
    if (typeof window === "undefined" || !("Notification" in window)) {
      setMarketAlertError("This browser does not support desktop notifications.");
      return;
    }
    const permission = await Notification.requestPermission();
    setMarketAlertError(permission === "granted" ? "" : "Browser notification permission was not granted.");
    if (permission === "granted") setNotice("OrderFlow Scalper market notifications enabled on this device.");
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
    refreshPositions();
    const positionsTimer = setInterval(() => { void refreshPositions(); }, 2000);
    refreshScanner();
    refreshPhaseCScanner();
    const timer = setInterval(refreshAll, 10000);
    const scanTimer = setInterval(refreshScanner, 45000);
    const phaseCTimer = setInterval(refreshPhaseCScanner, 45000);
    return () => { clearInterval(timer); clearInterval(positionsTimer); clearInterval(scanTimer); clearInterval(phaseCTimer); };
  }, [apiBase, token]);

  // Read-only market suitability monitor. It runs every 30 minutes while
  // the web app is open and never interacts with trading/execution controls.
  useEffect(() => {
    if (!base || !token) return;
    void checkMarketSuitability();
    const alertTimer = setInterval(() => { void checkMarketSuitability(); }, 30 * 60 * 1000);
    return () => clearInterval(alertTimer);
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
  useEffect(() => {
    const symbol=String(manualDemo.symbol||"").trim().toUpperCase();
    const amount=Number(manualDemo.amount_usdt), leverage=Number(manualDemo.leverage);
    const requestId=++manualContractRequestId.current;
    if (!base || !token || controlAuthStatus!=="VALID" || !symbol || !Number.isFinite(amount) || amount<0 || !Number.isInteger(leverage) || leverage<1 || leverage>20) {
      setManualContractLoading(false);
      setManualContractError("");
      return;
    }
    const timer=setTimeout(async()=>{
      setManualContractLoading(true);
      setManualContractError("");
      try {
        const result=await api("/api/demo/contract-rules?symbol="+encodeURIComponent(symbol)+"&amount_usdt="+encodeURIComponent(amount)+"&leverage="+encodeURIComponent(leverage));
        if(requestId===manualContractRequestId.current) setManualContractRules({...result,_preview_key:symbol+"|"+amount+"|"+leverage,_previewed_at:Date.now()});
      } catch(error) {
        if(requestId===manualContractRequestId.current) setManualContractError(error?.message||"Binance contract rules refresh failed; the last successful preview is retained for reference only.");
      } finally {
        if(requestId===manualContractRequestId.current) setManualContractLoading(false);
      }
    },650);
    return ()=>clearTimeout(timer);
  },[manualDemo.symbol,manualDemo.amount_usdt,manualDemo.leverage,base,token,controlAuthStatus]);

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
        enforce_single_position_notional:manualDemo.enforce_single_position_notional === true,
        enforce_total_exposure:manualDemo.enforce_total_exposure === true
      };
      const result = await api("/api/demo/manual-execution",{method:"POST",body:JSON.stringify(payload)});
      setManualDemoResult(result);
      setNotice(result.protection_verified ? "Manual Demo position opened and both Binance Algo protections independently verified." : "Execution response received, but protection verification is not confirmed.");
      await refreshAll();
    } catch (error) {
      setManualDemoResult({status:"FAILED_OR_BLOCKED",error:error?.message||"Manual Demo request failed"});
      setNotice(error?.message||"Manual Demo request failed");
      await refreshAll();
    } finally { setManualDemoBusy(false); }
  }

  async function assessManualMomentum() {
    setMomentumAssessmentBusy(true);
    setMomentumAssessmentError("");
    setMomentumAssessment(null);
    try {
      const result = await api("/api/momentum-survival/assess", {
        method: "POST",
        body: JSON.stringify({
          symbol: String(manualDemo.symbol || "").trim().toUpperCase(),
          side: String(manualDemo.side || "").toUpperCase(),
          take_profit_pct: Number(manualDemo.take_profit_pct),
          stop_loss_pct: Number(manualDemo.stop_loss_pct)
        })
      });
      setMomentumAssessment(result);
      if (result?.status === "WORKER_NOT_CONFIGURED" || result?.status === "WORKER_UNAVAILABLE") {
        setMomentumAssessmentError(result.reason || "Separate Momentum Survival worker is not currently available.");
      }
    } catch (error) {
      setMomentumAssessmentError(error?.message || "Momentum Survival assessment request failed.");
    } finally {
      setMomentumAssessmentBusy(false);
    }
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

  async function saveConfig() {
    setBusy(true); setNotice("");
    try {
      const result = await api("/api/control/config", { method:"PUT", body:JSON.stringify({config:configDraft}) });
      setNotice(result.message || "Configuration response received.");
      setControl((prev) => ({...prev, config:result.config}));
      setConfigDraft(result.config || configDraft);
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

  const openPositions = demoAccount?.positions || [];
  const totalPnl = openPositions.reduce((sum, p) => { const amount=Number(p.positionAmt||0), entry=Number(p.entryPrice||0), mark=Number(positionPrices[p.symbol]?.price ?? p.markPrice ?? 0); const pnl=Number.isFinite(amount)&&Number.isFinite(entry)&&Number.isFinite(mark)?(mark-entry)*amount:Number(p.unRealizedProfit||0); return sum+(Number.isFinite(pnl)?pnl:0); }, 0);
  const engineLabel = control?.engine_state || "UNKNOWN";
  const demoStreamRows = Object.values(marketObs?.primary_binance_demo_stream?.symbol_status || {});
  const isLiveFeed = demoStreamRows.some(x=>x.connected && x.synchronized && !x.stale && x.book_valid);
  const opportunities = scanner?.markets || scanner?.coins || scanner?.results || scanner?.data || [];
  const displayEvents = useMemo(()=>events.slice(0,60),[events]);

  useEffect(() => {
    const symbols = [...new Set(openPositions.map(p => String(p.symbol || "").toLowerCase()).filter(Boolean))];
    if (!symbols.length) { setPositionPrices({}); return; }
    const streams = symbols.flatMap(s => [s + "@markPrice@1s", s + "@aggTrade"]).join("/");
    const socket = new WebSocket("wss://demo-fstream.binance.com/stream?streams=" + streams);
    socket.onmessage = event => {
      try {
        const packet=JSON.parse(event.data); const data=packet?.data||packet;
        const symbol=String(data?.s||"").toUpperCase(); const price=Number(data?.p);
        if(!symbol||!Number.isFinite(price)||price<=0)return;
        const stamp=Number(data.E||Date.now());
        if(String(packet?.stream||"").includes("@markPrice") || data.e==="markPriceUpdate") setPositionPrices(prev=>({...prev,[symbol]:{price,eventTime:stamp,receivedAt:Date.now()}}));
        else setPositionTape(prev=>({...prev,[symbol]:[...(prev[symbol]||[]),{price,time:stamp}].slice(-90)}));
      } catch { /* Ignore malformed market-data messages. */ }
    };
    return () => socket.close();
  }, [openPositions.map(p => p.symbol).sort().join(",")]);

  async function closePosition(symbol) {
    const normalized=String(symbol||"").toUpperCase();
    if(!normalized||closingSymbols[normalized]) return;
    setClosingSymbols(prev=>({...prev,[normalized]:true})); setPositionCloseError("");
    try {
      const result=await api("/api/phase6-demo/manual-close",{method:"POST",body:JSON.stringify({symbol:normalized})});
      if(result?.status!=="CLOSED"&&result?.status!=="ALREADY_FLAT") throw new Error(result?.message||"Binance has not confirmed full closure.");
      await refreshPositions();
      const fill=Number(result?.exit_fill_price);
      const latency=Number(result?.close_ack_latency_ms);
      setNotice(normalized+": Binance confirmed closure"+(Number.isFinite(fill)&&fill>0?" · actual exit fill "+fill:"")+(Number.isFinite(latency)?" · acknowledgement "+latency+" ms":"")+". The chart must use this exchange fill, not subsequent mark prices.");
    } catch(error) { setPositionCloseError(normalized+": "+(error?.message||"Close request failed")); }
    finally { setClosingSymbols(prev=>({...prev,[normalized]:false})); }
  }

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
    const ready=readiness.book_ticker==="CONNECTED" && readiness.account==="CONNECTED"
      && readiness.exchange_filters==="VALID" && ledger.status==="VERIFIED";
    return <>
      {header("Binance Demo Test Center","Verify the actual Binance Futures Demo connection, account, market evidence and protected execution readiness")}
      <div className="status-strip"><span className="status-chip">BINANCE FUTURES DEMO ONLY</span><span className={"status-chip "+(ready?"good":"negative")}>{ready?"DEMO CONNECTION CHECKS PASSED":"DEMO CONNECTION NOT READY"}</span><span className="subtle">Live trading is disabled.</span></div>
      <div className="stats-grid">
        {stat("Demo Credentials",demoStatus?.demo_credentials_configured?"CONFIGURED":"MISSING","Binance Demo API credentials")}
        {stat("Demo Market Read",readiness.book_ticker||"NOT CHECKED","Demo REST market endpoint")}
        {stat("Demo Account",readiness.account||"NOT CHECKED","Authenticated Demo account")}
        {stat("Symbol Filters",readiness.exchange_filters||"NOT CHECKED","Demo exchange filters")}
      </div>
      <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Connection</h2><button className="btn small secondary" onClick={refreshAll} disabled={busy||refreshingEvidence}>{refreshingEvidence?"Refreshing…":"Refresh Demo Checks"}</button></div>
        <div className="list-row"><b>Exchange mode</b><span>BINANCE FUTURES DEMO ONLY</span></div>
        <div className="list-row"><b>Demo API endpoint</b><span>{demoStatus?.demo_base_url||"--"}</span></div>
        <div className="list-row"><b>Demo execution feature flag</b><span>{demoStatus?.demo_execution_feature_flag?"ENABLED":"DISABLED"}</span></div>
        <div className="list-row"><b>Persistent risk ledger</b><span>{ledger.status||"UNAVAILABLE"}</span></div>
        <div className="list-row"><b>Persistent kill switch</b><span>{ledger.kill_switch_active===false?"CLEAR":"ACTIVE / UNVERIFIED"}</span></div>
        <div className="list-row"><b>Protected execution route</b><span>{demoStatus?.execution_route_enabled?"READY":"BLOCKED"}</span></div>
        <div className="notice warning">This connection monitor is read-only. Use the separate Manual Binance Demo Protection Test panel below to submit a guarded Demo test order.</div>
        <pre className="diagnostic">{JSON.stringify(demoStatus||{},null,2)}</pre>
      </div>
      <div className="panel manual-demo-panel">
        <div className="panel-title"><h2>Manual Binance Demo Protection Test</h2><span className="status-chip">DEMO ONLY</span></div>
        <p className="subtle">This independent test path bypasses the scanner and nine-layer signal engine. It requires authenticated operator access, verified PostgreSQL risk storage, Binance account checks, exchange filters, per-trade risk sizing, no active one-way position on the same symbol, and independently verified stop-loss / take-profit Algo orders. It is independent of the autonomous persistent kill switch.</p>
        <div className="notice info">Binance Demo balance: Wallet {demoAccount?.account?.total_wallet_balance != null ? Number(demoAccount.account.total_wallet_balance).toFixed(2) + " USDT" : "unavailable"} · Available {demoAccount?.account?.available_balance != null ? Number(demoAccount.account.available_balance).toFixed(2) + " USDT" : "unavailable"}. Amount is your margin budget; leverage determines approximate position notional. The server checks current available balance and may reduce size through the risk engine.</div>
        <div className="settings-grid">
          <label>Binance Futures symbol<input value={manualDemo.symbol} onChange={e=>{setManualDemo(p=>({...p,symbol:e.target.value.toUpperCase()}));setMomentumAssessment(null);setMomentumAssessmentError("");}} placeholder="ETHUSDT"/></label>
          <label>Direction<select value={manualDemo.side} onChange={e=>{setManualDemo(p=>({...p,side:e.target.value}));setMomentumAssessment(null);setMomentumAssessmentError("");}}><option value="BUY">LONG / BUY</option><option value="SELL">SHORT / SELL</option></select></label>
          <label>Amount to spend (USDT margin)<input type="number" min="0.01" step="0.01" value={manualDemo.amount_usdt} onChange={e=>setManualDemo(p=>({...p,amount_usdt:e.target.value}))} placeholder="e.g. 10.00"/></label>
          <label>Entry type<input value="MARKET" readOnly/></label>
          <label>Stop-loss (%)<input type="number" min="0.01" max="50" step="0.01" value={manualDemo.stop_loss_pct} onChange={e=>setManualDemo(p=>({...p,stop_loss_pct:e.target.value}))} placeholder="e.g. 1.00"/></label>
          <label>Take-profit (%)<input type="number" min="0.01" max="100" step="0.01" value={manualDemo.take_profit_pct} onChange={e=>setManualDemo(p=>({...p,take_profit_pct:e.target.value}))} placeholder="e.g. 2.00"/></label>
          <label>Requested leverage<input type="number" min="1" max="20" step="1" value={manualDemo.leverage} onChange={e=>setManualDemo(p=>({...p,leverage:e.target.value}))}/></label>
        </div>
        <div className="risk-option-list">
          <label className="toggle-row"><span>Apply single-position notional limit</span><input type="checkbox" checked={manualDemo.enforce_single_position_notional} onChange={e=>setManualDemo(p=>({...p,enforce_single_position_notional:e.target.checked}))}/></label>
          <label className="toggle-row"><span>Apply total account-exposure limit</span><input type="checkbox" checked={manualDemo.enforce_total_exposure} onChange={e=>setManualDemo(p=>({...p,enforce_total_exposure:e.target.checked}))}/></label>
          <p className="subtle">Unchecked means that specific notional limit is not applied to this manual entry. Per-trade loss sizing, exchange limits, available margin, leverage ceiling, and mandatory SL/TP verification remain active.</p>
        </div>
        <div className="notice info">
          <b>Live Binance contract checks</b>
          {manualContractLoading&&<p>Refreshing Binance Demo contract details…</p>}
          {!manualContractRules&&<p>Enter a symbol and authenticate Control API to load Binance Demo rules.</p>}
          {manualContractRules&&<>
            <p><b>{manualContractRules.symbol}</b> · {manualContractRules.tradable===true?"TRADABLE":manualContractRules.tradable===false?"NOT TRADABLE":"UNAVAILABLE"}</p>
            {manualContractRules.reference_price&&<p>Reference price {manualContractRules.reference_price} · rounded estimated notional {Number(manualContractRules.estimated_notional||0).toFixed(4)} USDT</p>}
            {manualContractRules.min_notional>0&&<p>Minimum notional {manualContractRules.min_notional} USDT {manualContractRules.max_notional>0?"· maximum "+manualContractRules.max_notional+" USDT":""}</p>}
            {manualContractRules.maximum_leverage&&<p>Maximum leverage for this tier: {manualContractRules.maximum_leverage}x</p>}
            {(manualContractRules.issues||[]).map((issue,index)=><p className="negative" key={issue.code||index}>{issue.message}{issue.suggested_margin_usdt?" Suggested minimum margin: "+Number(issue.suggested_margin_usdt).toFixed(4)+" USDT":""}</p>)}
            {(manualContractRules.warnings||[]).map((warning,index)=><p className="subtle" key={warning.code||index}>{warning.message}</p>)}
            {manualContractRules.valid&&<p className="positive">Public contract filters currently satisfied. Manual execution still rechecks fresh quote, account, leverage tier, risk and Binance protections.</p>}
            {manualContractError&&<p className="negative">Latest refresh failed: {manualContractError}. Displayed details are retained for reference only.</p>}
          </>}
        </div>
        <div className="notice info">
          <b>Momentum Survival research assessment</b>
          <p className="subtle">Separate research worker · advisory only · does not submit, authorize, block, or modify this manual order.</p>
          <button className="btn secondary" onClick={assessManualMomentum} disabled={momentumAssessmentBusy||!connected||controlAuthStatus!=="VALID"||!manualDemo.symbol}>
            {momentumAssessmentBusy?"Checking momentum survival…":"Assess "+String(manualDemo.symbol||"symbol").toUpperCase()+" "+manualDemo.side}
          </button>
          {momentumAssessmentError&&<p className="negative">{momentumAssessmentError}</p>}
          {momentumAssessment&&<pre className="diagnostic">{JSON.stringify(momentumAssessment,null,2)}</pre>}
        </div>
        <label className="toggle-row"><span>I confirm this order is for Binance Futures Demo only. It may open a real Demo position.</span><input type="checkbox" checked={manualDemo.confirm_demo_only} onChange={e=>setManualDemo(p=>({...p,confirm_demo_only:e.target.checked}))}/></label>
        <div className="notice warning">MARKET entry is enabled for the protection test. LIMIT entry is intentionally not offered yet because its partial-fill, expiry and cancellation lifecycle needs a separate protected implementation. Requested USDT margin budget is converted to notional using leverage; the server risk engine may reduce the resulting quantity. SL/TP trigger prices are calculated server-side from the fresh executable Demo quote using your percentages.</div>
        <button className="btn primary wide" onClick={submitManualDemo} disabled={manualDemoBusy||busy||!connected||controlAuthStatus!=="VALID"||!manualDemo.confirm_demo_only||!manualDemo.symbol||Number(manualDemo.amount_usdt)<=0||Number(manualDemo.stop_loss_pct)<=0||Number(manualDemo.take_profit_pct)<=0||manualContractLoading||manualContractRules?.valid!==true||manualContractRules?._preview_key!==String(manualDemo.symbol||"").trim().toUpperCase()+"|"+Number(manualDemo.amount_usdt)+"|"+Number(manualDemo.leverage)||!!manualContractError}>{manualDemoBusy?"Submitting & verifying protections…":"Execute Manual Demo Protection Test"}</button>
        {controlAuthStatus!=="VALID"&&<p className="subtle">A valid Control API token is required before the execute button becomes available.</p>}
        {manualDemoResult&&<><div className={"notice "+(manualDemoResult.protection_verified?"success":"warning")}>{manualDemoResult.protection_verified?"Both protective orders are confirmed by Binance Demo.":manualDemoResult.error||"Review the execution result; protection is not certified."}</div><pre className="diagnostic">{JSON.stringify(manualDemoResult,null,2)}</pre></>}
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
    const primary=payload.primary_binance_demo_stream||{};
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
        {stat("Healthy Binance Demo Feeds",healthyPrimary.length,"Connected, synchronized and fresh symbol streams")}
        {stat("Synchronized Demo Books",healthyPrimary.length,"Fresh validated Binance Demo order books")}
        {stat("Unified Books",summary.unified_book_count??0,"Book entries currently tracked")}
        {stat("Unhealthy Demo Streams",stalePrimary.length,"Disconnected, stale or unsynchronized symbols")}
        {stat("Active Order Books",bookSymbols.length,"All active Binance symbols · no 20-symbol cap")}
        {stat("Scanner Candidates",scanner?.candidate_count??"--","Full scanner result count")}
      </div>
      <div className="panel"><div className="panel-title"><h2>Safety & Runtime Boundary</h2><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
        <div className="list-row"><b>Market data mode</b><span>BINANCE FUTURES DEMO · PUBLIC MARKET DATA</span></div>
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
        <span className="status-chip">{engineLabel}</span><span className="status-chip">BINANCE FUTURES DEMO ONLY</span>
      </div>
      {!connected && <div className="notice warning">Backend is not connected. Enter the API URL under Controls & Settings. No Binance Futures Demo data or engine state is available yet.</div>}
      {diagnostics && diagnostics.status !== "ok" && <div className="notice warning">Backend reports degraded component initialization. Check Diagnostics.</div>}
      <div className="stats-grid">
        {stat("Total P&L", money(totalPnl), "Realized + unrealized from Binance Demo account", totalPnl>=0?"positive":"negative")}
        {stat("Open Positions", openPositions.length, "Binance Demo positions")}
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
          {openPositions.length===0 ? <div className="empty-state">No open Binance Demo positions returned.</div> : openPositions.slice(0,5).map(p=><div className="list-row" key={p.symbol}><div><b>{p.symbol}</b><small>{String(p.side||"").toUpperCase()} · {p.quantity}</small></div><div className="align-right"><b>{money(p.unRealizedProfit)}</b><small>Mark: {value(p.markPrice)}</small></div></div>)}
        </div>
        <div className="panel"><div className="panel-title"><h2>Backend & Feed</h2><button className="link-button" onClick={()=>setPage("controls")}>Details</button></div>
          <div className="list-row"><div><b>API Health</b><small>Last refresh {timeText(Date.now())}</small></div><span className={connected?"status-chip good":"status-chip bad"}>{connected?"OK":"OFFLINE"}</span></div>
          <div className="list-row"><div><b>Binance Demo feeds</b><small>{demoStreamRows.filter(x=>x.connected&&x.synchronized&&!x.stale&&x.book_valid).length}/{demoStreamRows.length} symbol streams healthy</small></div><span className={"status-chip "+(isLiveFeed?"good":"bad")}>{isLiveFeed?"CONNECTED":"NOT READY"}</span></div>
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
    const universeCount=stage2.universe_count??stage1.count??"--";
    const stage2Count=stage2.count??"--";
    const stage3Count=scan.order_book_readiness?.requested??scan.shortlist_count??stage2Count;
    const stage3BatchEvaluations=runtime.pipeline?.stage3_batch_evaluations??0;
    const stage3UniqueEvaluated=runtime.pipeline?.stage3_unique_symbols_evaluated??scan.decision_summary?.evaluated??runtime.decision_count??"--";
    const stage3Pending=runtime.pipeline?.stage3_pending_symbols??scan.scan_remaining??0;
    const stage3Stale=runtime.pipeline?.stage3_stale_symbols??0;
    const stage3Done=stage3UniqueEvaluated;
    const metrics=dashboardMetrics?.status==="AVAILABLE"?dashboardMetrics:null;
    const stage2StartMs=Number(metrics?.stage2_window_start_ms)||null;
    const stage2EndMs=Number(metrics?.stage2_window_end_ms)||null;
    const longOpportunityCount=Number(metrics?.buy_identified_24h??0);
    const shortOpportunityCount=Number(metrics?.sell_identified_24h??0);
    const stage3OpportunityCount=Number(metrics?.stage2_identified??0);
    const executed24=Number(metrics?.executed_24h??0);
    const rejected24=metrics?Number(metrics.stage4_rejected_24h??0):null;
    const closed24Count=metrics?Number(metrics.closed_24h??0):null;
    const executedStage2=Number(metrics?.stage2_executed??0);
    const stage2Active=Number(metrics?.stage2_active??0);
    const stage2Closed=Number(metrics?.stage2_closed??0);
    const stage2Rejected=Number(metrics?.stage2_rejected??0);
    const nowMs=Date.now();
    const isMetricsAvailable=!!metrics;
    const isRunning=["RUNNING","ACTIVE"].includes(String(runtime.state||control?.engine_state||"").toUpperCase());
    const wallet=demoAccount?.account?.total_wallet_balance??demoAccount?.account?.totalWalletBalance;
    const positionMarginInUse=openPositions.reduce((sum,p)=>sum+Math.max(0,Number(p.initialMargin??p.positionInitialMargin??0)||0),0);
    const inUse=demoAccount?.account?.total_position_initial_margin??demoAccount?.account?.totalPositionInitialMargin??demoAccount?.account?.total_initial_margin??demoAccount?.account?.totalInitialMargin??positionMarginInUse;
    const last24Realized=Number(metrics?.realized_net_pnl_24h);
    const last24Unrealized=openPositions.reduce((sum,p)=>sum+Number(p.unRealizedProfit||0),0);
    const last24Pnl=isMetricsAvailable&&Number.isFinite(last24Realized)?last24Realized+last24Unrealized:null;
    const stage2NextScheduled=stage2.next_scan_at || (stage2.last_success_at ? new Date(new Date(stage2.last_success_at).getTime()+180000).toISOString() : null);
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
        <div><small>Last 24h P&amp;L</small><b className={last24Pnl==null?"":last24Pnl>=0?"positive":"negative"}>{last24Pnl==null?"--":money(last24Pnl)}</b></div>
      </div>
      <div className="approved-performance-strip" aria-label="Last 24 hours trading performance">
        <div><b>{isMetricsAvailable?longOpportunityCount:"--"}</b><small>Buy identified · 24h</small></div>
        <div><b>{isMetricsAvailable?shortOpportunityCount:"--"}</b><small>Sell identified · 24h</small></div>
        <div><b>{isMetricsAvailable?executed24:"--"}</b><small>Executed · 24h</small></div>
        <div><b>{isMetricsAvailable?Number(metrics.active_now??openPositions.length):"--"}</b><small>Active now</small></div>
        <div><b>{isMetricsAvailable?closed24Count:"--"}</b><small>Closed · 24h</small></div>
        <div><b>{isMetricsAvailable?rejected24:"--"}</b><small>Rejected · Stage 4 · 24h</small></div>
      </div>
      <section className="approved-panel">
        <div className="approved-panel-heading"><div><span className="approved-section-icon">▤</span><h2>Trading Pipeline</h2></div><button className="approved-text-button" onClick={()=>setLivePanel("stages")}>Stage details ↗</button></div>
        {livePanel==="stages" ? <>
          <div className="approved-subview-heading"><button className="approved-back" onClick={()=>setLivePanel("overview")}>← Back</button><b>Pipeline · Stage Details</b></div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>01</span><div><b>Stage 1 · Universe</b><small>Market universe discovery</small></div><strong>{universeCount}</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Schedule</small><b>Every 3 hours</b></div><div><small>Last completed</small><b>{timeText(stage1.last_success_at)}</b></div><div><small>Next scheduled</small><b>{timeText(stage1.next_scan_at)}</b></div><div><small>Tradable pairs discovered</small><b>{universeCount}</b></div></div>
            <div className="approved-stage-result"><span className="dot green"/> Universe scan status · {stage1.error?"ERROR":"Completed / latest result available"}</div>
          </div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>02</span><div><b>Stage 2 · Eligibility</b><small>Dynamic market filtering &amp; qualification</small></div><strong>{stage2Count}</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Schedule</small><b>Every 3 minutes</b></div><div><small>Universe input</small><b>{universeCount}</b></div><div><small>Last completed</small><b>{timeText(stage2.last_success_at)}</b></div><div><small>Next scheduled</small><b>{timeText(stage2NextScheduled)}</b></div></div>
            <div className="approved-stage-result"><span className="dot green"/> Eligibility filtering · {stage2.error?"ERROR":"Latest result available"}</div>
          </div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>03</span><div><b>Stage 3 · Nine-Layer Engine</b><small>Signal evaluation and opportunity detection</small></div><strong>{stage3Done}</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Eligible pairs monitored</small><b>{stage3Count}</b></div><div><small>Unique pairs evaluated</small><b>{stage3Done}</b></div><div><small>Opportunities identified</small><b>{stage3OpportunityCount}</b></div><div><small>Long / Short signals</small><b>{longOpportunityCount} / {shortOpportunityCount}</b></div></div>
            <div className="approved-stage-result"><span className={"dot "+(isLiveFeed?"green":"red")}/> Continuous market feed · {isLiveFeed?"Connected":"Not ready"} · 5-second batches · {stage3BatchEvaluations} batch evaluations · {stage3Pending} pending · {stage3Stale} stale</div>
          </div>
          <div className="approved-stage-detail">
            <div className="approved-stage-detail-head"><span>04</span><div><b>Stage 4 · Order Lifecycle</b><small>Qualified signals handed to guarded execution</small></div><strong>Immediate</strong></div>
            <div className="approved-stage-detail-grid"><div><small>Opportunities identified · this window</small><b>{isMetricsAvailable?stage3OpportunityCount:"--"}</b></div><div><small>Positions executed · this window</small><b>{isMetricsAvailable?executedStage2:"--"}</b></div><div><small>Still active · this window</small><b>{isMetricsAvailable?stage2Active:"--"}</b></div><div><small>Closed · this window</small><b>{isMetricsAvailable?stage2Closed:"--"}</b></div></div>
            <div className="approved-stage-result">Counts come from durable PostgreSQL records for the current Stage 2 cycle ({stage2StartMs?new Date(stage2StartMs).toLocaleTimeString():"window unavailable"} → {stage2EndMs?new Date(stage2EndMs).toLocaleTimeString():"--"}). Lifetime totals are excluded. Stage 4 rejections are counted only when an execution outcome is durably audited.</div>
          </div>
        </> : <>
          {stageRow("01","Stage 1 · Universe",universeCount+" pairs","Market universe discovery", "Every 3 hours",!!stage1.last_success_at)}
          {stageRow("02","Stage 2 · Eligibility",stage2Count+" eligible","Market filtering &amp; qualification", "Every 3 minutes",!!stage2.last_success_at)}
          {stageRow("03","Stage 3 · Nine-Layer Engine",stage3Done+" evaluated",stage3OpportunityCount+" opportunities identified · "+(isLiveFeed?"Feed connected":"Feed not ready"),"5-sec batches",isLiveFeed)}
          {stageRow("04","Stage 4 · Order Lifecycle",executedStage2+" executed",stage2Active+" active · "+stage2Closed+" closed · "+stage3OpportunityCount+" identified","Immediate",true)}
        </>}
        <div className="approved-pipeline-footer"><span>Current Stage 2 window · refreshes every 3 minutes</span><b>{universeCount} pairs → {stage2Count} eligible → {stage3Done} evaluated → {stage3OpportunityCount} opportunities identified → {executedStage2} executed ({stage2Active} active · {stage2Closed} closed)</b></div>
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
        <div className="approved-layer-list">{decisionLayers.map((layer,i)=>{const d=layer.data||{};const evidence=d.data||{};const direction=String(d.direction||"N/A").toUpperCase();const gate=String(evidence.gate_status||"").toUpperCase();const trend=String(evidence.trend_direction||"").toUpperCase();const regime=String(evidence.regime||"").toUpperCase();return <div className="approved-layer-row" key={layer.key}><span className="approved-layer-index">{i+1}</span><div className="approved-layer-main"><b>{layer.label}</b><small>{layer.detail}</small><small>{(d.reasons||[]).join(" · ")||d.reason||"Layer evidence returned by backend"}</small>{gate&&<small>Gate: {gate}</small>}{(regime||trend)&&<small>Volatility: {regime||"--"} · Trend: {trend||"--"}</small>}</div><div className="approved-layer-result"><b>{gate||direction}</b><small>{d.score??"--"}</small></div></div>})}</div>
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
    return <>{header("Positions","Live Binance Futures Demo positions · WebSocket mark prices")}
      <div className="approved-position-summary"><div><small>Active Positions</small><b>{openPositions.length}</b></div><div><small>Total P&amp;L</small><b className={totalPnl>=0?"positive":"negative"}>{money(totalPnl)}</b></div><button className="btn small secondary" onClick={refreshAll}>Refresh</button></div>
      <section className="approved-panel"><div className="approved-panel-heading"><div><span className="approved-section-icon">▣</span><h2>Active Positions ({openPositions.length})</h2></div><span className="positive">{money(totalPnl)}</span></div>
        {openPositions.length===0?<div className="empty-state">No open Binance Futures Demo positions.</div>:openPositions.map(p=>{
          const amount=Number(p.positionAmt||0),mark=Number(positionPrices[p.symbol]?.price??p.markPrice??0),entry=Number(p.entryPrice||0);
          const pnl=Number.isFinite(amount)&&Number.isFinite(mark)&&Number.isFinite(entry)?(mark-entry)*amount:Number(p.unRealizedProfit||0);
          const fresh=Date.now()-(positionPrices[p.symbol]?.receivedAt||0)<5000;
          const protections=p.protective_orders||[];
          const tp=protections.find(o=>String(o.type||o.orderType||"").includes("TAKE_PROFIT"));
          const sl=protections.find(o=>String(o.type||o.orderType||"").includes("STOP")&&!String(o.type||o.orderType||"").includes("TAKE_PROFIT"));
          const tape=positionTape[p.symbol]||[];
          const values=tape.map(x=>x.price).concat([mark,entry,Number(tp?.stopPrice||tp?.triggerPrice||0),Number(sl?.stopPrice||sl?.triggerPrice||0)]).filter(x=>Number.isFinite(x)&&x>0);
          const low=values.length?Math.min(...values):entry,high=values.length?Math.max(...values):entry,span=high-low||Math.max(entry*.001,1e-8);
          const x=i=>20+(tape.length<2?0:i/(tape.length-1)*560),y=v=>104-(v-low)/span*84;
          const poly=tape.map((pt,i)=>x(i)+","+y(pt.price)).join(" ");
          return <div className="approved-position-card" key={p.position_id||p.symbol}>
            <div className="approved-position-head"><div><b>{p.symbol}</b><small>Entry {value(p.entryPrice)} · Size {value(p.positionAmt)}</small></div><span className={"side-pill "+(amount>=0?"long":"short")}>{amount>=0?"LONG":"SHORT"}</span></div>
            <div className="approved-position-metrics"><div><small>Entry</small><b>{value(p.entryPrice)}</b></div><div><small>Live mark</small><b>{positionPrices[p.symbol]?.price??value(p.markPrice)}</b><small>{fresh?"WS LIVE":"REST / STALE"}</small></div><div><small>Leverage</small><b>{value(p.leverage)}x</b></div><div><small>Unrealized P&amp;L</small><b className={pnl>=0?"positive":"negative"}>{money(pnl)}</b></div></div>
            <div className="approved-position-metrics"><div><small>Take profit</small><b className="positive">{tp?value(tp.stopPrice??tp.triggerPrice):"Not found"}</b></div><div><small>Stop loss</small><b className="negative">{sl?value(sl.stopPrice??sl.triggerPrice):"Not found"}</b></div></div>
            <div style={{marginTop:14,padding:10,border:"1px solid var(--border,#2a3b50)",borderRadius:12,background:"rgba(5,14,25,.45)"}}>
              <div className="approved-position-head"><b>Live price chart</b><small>{tape.length} trade ticks · {fresh?"Live mark connected":"Mark price stale"}</small></div>
              <svg viewBox="0 0 600 125" role="img" aria-label={p.symbol+" live price chart with entry, take profit and stop loss"} style={{display:"block",width:"100%",height:145}}>
                {[0,1,2,3].map(i=><line key={i} x1="20" x2="580" y1={20+i*28} y2={20+i*28} stroke="#60748c" opacity=".2"/>)}
                {tp&&<><line x1="20" x2="580" y1={y(Number(tp.stopPrice??tp.triggerPrice))} y2={y(Number(tp.stopPrice??tp.triggerPrice))} stroke="#36c98a" strokeDasharray="6 4"/><text x="24" y={Math.max(12,y(Number(tp.stopPrice??tp.triggerPrice))-4)} fill="#36c98a" fontSize="10">TP</text></>}
                {sl&&<><line x1="20" x2="580" y1={y(Number(sl.stopPrice??sl.triggerPrice))} y2={y(Number(sl.stopPrice??sl.triggerPrice))} stroke="#f16f7b" strokeDasharray="6 4"/><text x="24" y={Math.max(12,y(Number(sl.stopPrice??sl.triggerPrice))-4)} fill="#f16f7b" fontSize="10">SL</text></>}
                <line x1="20" x2="580" y1={y(entry)} y2={y(entry)} stroke="#78aaff" strokeDasharray="3 5"/><text x="24" y={Math.max(12,y(entry)-4)} fill="#78aaff" fontSize="10">ENTRY</text>
                {tape.length>1&&<polyline points={poly} fill="none" stroke="#8dbbff" strokeWidth="2.5" strokeLinejoin="round" strokeLinecap="round"/>}
                {Number.isFinite(mark)&&mark>0&&<><circle cx="580" cy={y(mark)} r="4" fill="#fff"/><text x="576" y={Math.max(12,y(mark)-8)} textAnchor="end" fill="#fff" fontSize="10">{mark}</text></>}
              </svg>
              <small style={{color:"var(--muted,#94a3b8)"}}>Live Binance aggregate trades · direction updates tick by tick</small>
            </div>
            <div className="approved-position-head" style={{marginTop:12}}><small>{positionPrices[p.symbol]?.eventTime?new Date(positionPrices[p.symbol].eventTime).toLocaleTimeString():"Waiting for WebSocket"}</small><button className="btn danger-outline small" onClick={()=>closePosition(p.symbol)} disabled={Boolean(closingSymbols[p.symbol])}>{closingSymbols[p.symbol]?"Closing…":"Close Position"}</button></div>
          </div>
        })}
        {positionCloseError&&<div className="notice negative">{positionCloseError}</div>}
      </section>
    </>;
  }
  function renderWatchlist() {
    const list=control?.watchlist||[];
    return <>{header("Watchlist","Symbols the operator has added to the control list")}<div className="panel"><div className="panel-title"><h2>Tracked Symbols</h2><span className="subtle">{list.length} listed</span></div><div className="add-symbol"><input placeholder="Enter symbol e.g. XRPUSDT" value={symbolInput} onChange={e=>setSymbolInput(e.target.value)} onKeyDown={e=>e.key==="Enter"&&addCoin()}/><button className="btn primary" onClick={addCoin} disabled={busy||!connected}>Add Symbol</button></div>{list.length===0?<div className="empty-state">Watchlist empty.</div>:list.map(s=><div className="list-row" key={s}><div><b>{s}</b><small>Operator watchlist · does not authorize a trade</small></div><button className="btn danger-outline small" onClick={()=>removeCoin(s)} disabled={busy||!connected}>Remove</button></div>)}</div><div className="notice">Watchlist changes currently update the backend control service's in-memory list. Scanner/strategy integration and persistence are not yet connected.</div></>;
  }
  function renderMarketAlerts() {
    const permission = typeof window !== "undefined" && "Notification" in window ? Notification.permission : "unsupported";
    return <>
      {header("Market Suitability Alerts", "Read-only Binance Futures market monitor · checks every 30 minutes while this app is open")}
      <div className="panel">
        <div className="panel-title"><h2>Scalping Conditions</h2><span className={"status-chip " + (marketAlert?.notify ? "good" : "negative")}>{marketAlert?.notify ? "ALERT THRESHOLD MET" : "WAIT / NO ALERT"}</span></div>
        {marketAlert ? <>
          <div className="stats-grid">
            {stat("Suitability Score", marketAlert.score + "/100", "Notification threshold: 60")}
            {stat("Market Regime", marketAlert.regime.replaceAll("_"," "), "15-minute market evidence")}
            {stat("Symbols Evaluated", marketAlert.sample_size, "Fresh 1-minute candle histories")}
          </div>
          <h3 className="subsection-title">Score Components</h3>
          {Object.entries(marketAlert.components || {}).map(([key,val])=><div className="list-row" key={key}><b>{key.replaceAll("_"," ")}</b><strong>{val} points</strong></div>)}
          <p className="subtle">Last checked: {new Date(marketAlert.scanned_at).toLocaleString()} · Fee assumption: {marketAlert.diagnostics?.round_trip_fee_pct_assumption}% round trip; estimated slippage: {marketAlert.diagnostics?.round_trip_slippage_pct_assumption}%.</p>
          <p className="notice warning">{marketAlert.score_note}</p>
          {marketAlert.notify && <div className="notice">SCALPING CONDITIONS SUITABLE — SCORE {marketAlert.score}/100. This is a market-condition alert, not a trade instruction.</div>}
          <h3 className="subsection-title">Most Active Symbols</h3>
          {(marketAlert.leaders || []).map(row=><div className="list-row" key={row.symbol}><b>{row.symbol}</b><span>{row.net_move_15m_pct}% move · {row.range_15m_pct}% range</span></div>)}
        </> : <div className="empty-state">No market check has completed yet.</div>}
        {marketAlertError && <p className="notice warning">{marketAlertError}</p>}
        <div className="control-buttons">
          <button className="btn primary" onClick={checkMarketSuitability} disabled={marketAlertBusy || !connected || !token}>{marketAlertBusy ? "CHECKING MARKET…" : "CHECK NOW"}</button>
          <button className="btn secondary" onClick={enableMarketNotifications}>Enable Device Notifications</button>
        </div>
        <p className="subtle">Device permission: {permission}. Checks run every 30 minutes only while this web app is open and connected. For background or closed-app push alerts, a push service worker and push subscription still need to be configured.</p>
      </div>
    </>;
  }

  async function refreshProtectionAudit() {
    try {
      const result = await api("/api/protection-audit/status");
      setProtectionAudit(result);
    } catch (error) {
      setProtectionAudit({status:"UNAVAILABLE",error:error?.message||"Audit status unavailable."});
    }
  }

  async function startProtectionAudit() {
    if (!window.confirm("Start the Binance Futures Demo bulk protection audit? It submits only reduce-only conditional probes, never market entries, and skips symbols with existing positions or orders.")) return;
    setProtectionAuditBusy(true);
    try {
      const result = await api("/api/protection-audit/start", {method:"POST"});
      setProtectionAudit(prev=>({...prev,...result}));
      setNotice("Bulk protection audit started. You can refresh its status here.");
    } catch (error) {
      setNotice(error?.message||"Could not start protection audit.");
    } finally { setProtectionAuditBusy(false); }
    refreshProtectionAudit();
  }

  async function runSingleProtectionCheck() {
    const symbol = String(protectionCheckSymbol || "").trim().toUpperCase();
    if (!/^[A-Z0-9]{2,20}USDT$/.test(symbol)) { setNotice("Enter a valid USDT perpetual symbol, for example BTCUSDT."); return; }
    if (protectionCheckBusy || protectionAudit?.status === "RUNNING") return;
    setProtectionCheckBusy(true);
    try {
      const result = await api("/api/protection-audit/check?symbol=" + encodeURIComponent(symbol), {method:"POST"});
      setProtectionCheckResult(prev=>[...prev.filter(row=>row.symbol!==symbol),{symbol,status:"RUNNING",checked_at:new Date().toISOString()}]);
      setNotice("Protection check started for " + symbol + ". Refresh status to see the result.");
      const started = Date.now();
      const poll = async () => {
        const status = await api("/api/protection-audit/status");
        if (status.status === "COMPLETED" || status.status === "FAILED") {
          const row = (status.symbols || []).find(item=>item.symbol===symbol) || status.report?.symbols?.find(item=>item.symbol===symbol) || {symbol,status:status.status,reason:status.error};
          setProtectionCheckResult(prev=>[...prev.filter(item=>item.symbol!==symbol),row]);
          setProtectionAudit(status);
          setNotice(symbol + " protection check: " + (row.status || status.status));
          return;
        }
        if (Date.now()-started < 180000) window.setTimeout(()=>void poll(),1500);
      };
      window.setTimeout(()=>void poll(),1000);
    } catch(error) { setNotice(error?.message||"Single-symbol protection check failed."); }
    finally { setProtectionCheckBusy(false); }
  }

  async function downloadProtectionAuditReport() {
    try {
      const report = await api("/api/protection-audit/report");
      const blob = new Blob([JSON.stringify(report,null,2)],{type:"application/json"});
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url; link.download = "binance_bulk_protection_audit.json"; link.click();
      URL.revokeObjectURL(url);
    } catch (error) { setNotice(error?.message||"Audit report is not available yet."); }
  }

  function renderControls() {
    const cfg=control?.config||configDraft;
    const riskHalt=control?.runtime?.risk_kill_switch||{};
    const isConsecutiveLossCooldown=riskHalt.reason==="CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED";
    return <>{header("Controls & Settings","Operator decisions sent to and validated by the backend")}
      <div className="panel connection-panel"><h2>Backend Connection</h2><label>Backend API URL<input placeholder="https://your-backend-host" value={apiBase} onChange={e=>setApiBase(e.target.value)}/></label><label>Control API token<input type="password" placeholder="Backend CONTROL_API_TOKEN" value={token} onChange={e=>{const next=e.target.value;setToken(next);localStorage.setItem("ofs_token",next);setControlAuthStatus("CHECKING");}}/></label><div className="control-buttons"><button className="btn primary" onClick={refreshAll}>Test / Refresh Connection</button></div><p className="subtle">Token is saved in this browser's local storage. Configure CONTROL_API_TOKEN on your backend before using controls.</p></div>
      <div className="panel"><div className="panel-title"><h2>Engine State</h2><span className="status-chip">{engineLabel}</span></div><p className="notice warning">Execution mode is Binance Futures Demo only. Automatic entries require server-side Demo execution enablement, verified PostgreSQL risk storage, a cleared persistent kill switch, and protected stop-loss/take-profit orders. Binance Live is not enabled.</p><div className="list-row"><b>Emergency risk halt</b><span className="status-chip">{control?.runtime?.risk_kill_switch?.active ? "ACTIVE — ENTRIES BLOCKED" : "CLEAR"}</span></div><div className="list-row"><b>Automatic Binance Demo execution</b><span className="status-chip">{control?.runtime?.automatic_exchange_order_execution ? "ENABLED" : "BLOCKED"}</span></div>{(control?.runtime?.automatic_demo_execution_blockers||[]).length>0&&<p className="subtle">Execution blockers: {(control.runtime.automatic_demo_execution_blockers||[]).join(", ")}</p>}{control?.runtime?.risk_kill_switch?.active && <button className="btn warn wide" onClick={resetEmergencyRiskHalt} disabled={busy||!connected||(!isConsecutiveLossCooldown&&control?.runtime?.state!=="STOPPED")}>{isConsecutiveLossCooldown?"Unlock Consecutive-Loss Cooldown Early":"Reset Emergency Risk Halt (runtime must be stopped)"}</button>}<div className="control-buttons"><button className="btn primary" onClick={()=>command("START")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Start</button><button className="btn warn" onClick={()=>command("PAUSE")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Pause New Entries</button><button className="btn secondary" onClick={()=>command("RESUME")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Resume</button><button className="btn danger" onClick={()=>command("STOP")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Stop</button><button className="btn danger-outline" onClick={()=>command("EMERGENCY_HALT")} disabled={busy||!connected||!control?.autonomous_engine_integrated}>Emergency Halt</button></div></div>
      <div className="panel"><div className="panel-title"><h2>Trading Preferences</h2><span className="subtle">Saved to backend configuration only</span></div><div className="settings-grid"><label>Execution Mode<input value="Binance Futures Demo only" readOnly /></label><label>Trading Direction<select value={cfg.trading_direction||"BOTH"} onChange={e=>setConfigDraft(prev=>({...prev,trading_direction:e.target.value}))}><option value="BOTH">Long & Short</option><option value="LONG">Long Only</option><option value="SHORT">Short Only</option></select></label><label>Engine Session Duration<select value={Number(cfg.run_duration_seconds||604800)} onChange={e=>setConfigDraft(prev=>({...prev,run_duration_seconds:Number(e.target.value)}))}><option value={3600}>1 hour</option><option value={7200}>2 hours</option><option value={86400}>24 hours (1 day)</option><option value={604800}>7 days</option></select></label></div><p className="subtle">The selected duration is saved to Supabase and applies to the current running session while preserving elapsed time. Render restarts or service limits can still interrupt a session; the duration does not guarantee uninterrupted hosting.</p><div className="notice warning">Only Binance Futures Demo is supported. Binance Live is not implemented or enabled.</div>{isConsecutiveLossCooldown&&<p className="notice warning">Consecutive-loss cooling lock: 2 hours. {riskHalt.cooldown_remaining_seconds!=null?Math.ceil(riskHalt.cooldown_remaining_seconds/60)+" minutes remaining. ":""}Scheduled expiry: {riskHalt.cooldown_until_ms?new Date(riskHalt.cooldown_until_ms).toLocaleString():"not available"}. You may unlock early; reservation-ledger, unresolved-order and SL/TP safety checks still apply.</p>}<div className="toggle-grid"><label className="toggle-row"><span>Persistent kill switch (checked = automatic halt triggers enabled)</span><input type="checkbox" checked={demoStatus?.persistent_risk_ledger?.kill_switch_enabled!==false} disabled={busy||!connected||demoStatus?.persistent_risk_ledger?.status!=="VERIFIED"} onChange={e=>setPersistentDemoKillSwitch(e.target.checked)}/></label></div><p className="subtle">Unchecked: automatic persistent kill-switch triggers and the two-hour consecutive-loss lock are disabled, and any existing persistent latch/cooldown is cleared. Checked: the configured automatic triggers can activate the persistent halt. This test-mode toggle does not disable per-order stop-loss/take-profit placement and verification, fill reconciliation, or emergency handling of an unprotected position.</p><div className="toggle-grid">{cfg.entry_mode==="AUTONOMOUS_DEMO"&&<label className="toggle-row"><span>Enable automatic Binance Demo orders</span><input type="checkbox" checked={Boolean(cfg.demo_auto_execution_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,demo_auto_execution_enabled:e.target.checked}))}/></label>}<label className="toggle-row"><span>Market regime filter</span><input type="checkbox" checked={Boolean(cfg.market_regime_filter_enabled)} onChange={e=>setConfigDraft(prev=>({...prev,market_regime_filter_enabled:e.target.checked}))}/></label></div><h3 className="subsection-title">Strategy Enable / Disable</h3><div className="toggle-grid">{Object.entries(cfg.strategy_enabled||{}).map(([key,on])=><label className="toggle-row" key={key}><span>{key.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(on)} onChange={e=>setConfigDraft(prev=>({...prev,strategy_enabled:{...(prev.strategy_enabled||cfg.strategy_enabled),[key]:e.target.checked}}))}/></label>)}</div><p className="subtle">These switches are persisted to Supabase when you save. An unchecked strategy remains disabled after a backend restart until you enable it and save again.</p><button className="btn primary wide" onClick={saveConfig} disabled={busy||!connected}>Save Operator Switches & Session Settings</button></div>
      <div className="panel"><div className="panel-title"><h2>Binance Demo Protection Compatibility Audit</h2><span className="status-chip">{protectionAudit?.status||"NOT RUN"}</span></div><p className="subtle">One-time full-universe test of reduce-only STOP_MARKET and TAKE_PROFIT_MARKET acceptance for both long-close and short-close directions. No market entries are submitted. Symbols with existing positions or orders are skipped without modification.</p><div className="settings-grid"><label>Currency pair for individual protection check<input value={protectionCheckSymbol} onChange={e=>setProtectionCheckSymbol(e.target.value.toUpperCase())} placeholder="BTCUSDT" maxLength={24}/></label></div><div className="control-buttons"><button className="btn primary" onClick={runSingleProtectionCheck} disabled={!connected||!token||protectionCheckBusy||protectionAudit?.status==="RUNNING"}>{protectionCheckBusy?"Starting check…":"Check this currency pair"}</button></div>{protectionCheckResult.length>0&&<details open><summary>Individual checks ({protectionCheckResult.length})</summary>{protectionCheckResult.map(row=><div className="list-row" key={row.symbol}><b>{row.symbol}</b><span>{row.status}{row.reason?" · "+row.reason:""}</span></div>)}</details>}<p className="subtle">Each individual check tests STOP_MARKET and TAKE_PROFIT_MARKET for both closing directions. It skips symbols with existing positions or orders and submits no market entry.</p><div className="list-row"><b>Audit progress</b><span>{protectionAudit?.symbols_processed??0}{protectionAudit?.universe_count!=null?" / "+protectionAudit.universe_count:""} completed · {protectionAudit?.remaining??"--"} remaining</span></div><div className="list-row"><b>Current symbol</b><span>{protectionAudit?.current_symbol||"—"}</span></div>{protectionAudit?.summary&&<pre className="diagnostic">{JSON.stringify(protectionAudit.summary,null,2)}</pre>}{(protectionAudit?.symbols||[]).length>0&&<details><summary>Symbol results ({protectionAudit.symbols.length})</summary><div className="diagnostic">{protectionAudit.symbols.map(row=><div className="list-row" key={row.symbol}><b>{row.symbol}</b><span>{row.status}</span></div>)}</div></details>}{protectionAudit?.error&&<p className="notice warning">{protectionAudit.error}</p>}<div className="control-buttons"><button className="btn primary" onClick={startProtectionAudit} disabled={!connected||!token||protectionAuditBusy||protectionAudit?.status==="RUNNING"}>{protectionAuditBusy?"Starting…":protectionAudit?.status==="RUNNING"?"Audit running":"Start full-universe audit"}</button><button className="btn secondary" onClick={refreshProtectionAudit} disabled={!connected||!token}>Refresh status</button><button className="btn secondary" onClick={downloadProtectionAuditReport} disabled={!protectionAudit?.symbols?.length}>Download checkpoint / JSON report</button></div><p className="subtle">Progress is checkpointed after each symbol. A service restart may still interrupt the running task; the next manual start resumes from the last saved checkpoint when that file remains available. Download the checkpoint periodically.</p></div>
      <div className="panel"><div className="panel-title"><h2>Binance Futures Demo Execution Readiness</h2><span className="status-chip">{demoStatus?.execution_route_enabled?"READY":"LOCKED"}</span></div>{demoStatus?<><div className="list-row"><b>Server execution feature flag</b><span className="status-chip">{demoStatus.demo_execution_feature_flag?"ENABLED":"DISABLED"}</span></div><div className="list-row"><b>Persistent PostgreSQL risk ledger</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.status||"UNKNOWN"}</span></div><div className="list-row"><b>Persistent kill switch</b><span className="status-chip">{demoStatus.persistent_risk_ledger?.kill_switch_active?"ACTIVE — BLOCKED":demoStatus.persistent_risk_ledger?.kill_switch_active===false?"CLEAR":"UNKNOWN"}</span></div><div className="list-row"><b>Demo credentials</b><span className="status-chip">{demoStatus.demo_credentials_configured?"CONFIGURED":"MISSING"}</span></div><div className="list-row"><b>Demo book ticker / account / filters</b><span className="status-chip">{[demoStatus.demo_readiness?.book_ticker,demoStatus.demo_readiness?.account,demoStatus.demo_readiness?.exchange_filters].join(" / ")}</span></div><div className="list-row"><b>Automatic order route</b><span className="status-chip">{demoStatus.execution_route_enabled?"AVAILABLE":"LOCKED"}</span></div><p className="subtle">This is a read-only readiness check. It does not place an order. Refresh to recheck Binance Demo account access and exchange filters.</p></>:<div className="empty-state">Demo readiness could not be loaded. Check backend connectivity and refresh.</div>}<button className="btn secondary wide" onClick={refreshAll} disabled={refreshingEvidence||!connected}>Refresh Demo readiness</button></div>
      <div className="panel"><div className="panel-title"><h2>Risk & Position Limits</h2><span className="subtle">Range-validated by backend</span></div><div className="settings-grid">{CONFIG_FIELDS.map(([key,label,min,max,step])=><label key={key}>{label}<input type="number" min={min} max={max} step={step} value={cfg[key]??""} onChange={e=>setConfigDraft(prev=>({...prev,[key]:Number(e.target.value)}))}/></label>)}</div><div className="toggle-grid"><label className="toggle-row"><span>Apply single-position notional limit to automatic entries</span><input type="checkbox" checked={cfg.enforce_single_position_notional===true} onChange={e=>setConfigDraft(prev=>({...prev,enforce_single_position_notional:e.target.checked}))}/></label><label className="toggle-row"><span>Apply total account-exposure limit to automatic entries</span><input type="checkbox" checked={cfg.enforce_total_exposure===true} onChange={e=>setConfigDraft(prev=>({...prev,enforce_total_exposure:e.target.checked}))}/></label></div><p className="subtle">These optional caps apply to automatic Binance Demo entries only when checked. Both default to unchecked. Per-trade loss sizing, daily loss, aggregate stop-risk, available margin, exchange filters, leverage limits and mandatory SL/TP protection remain active regardless.</p><div className="toggle-grid">{["trailing_stop_enabled","trailing_take_profit_enabled","break_even_enabled"].map(k=><label className="toggle-row" key={k}><span>{k.replaceAll("_"," ")}</span><input type="checkbox" checked={Boolean(cfg[k])} onChange={e=>setConfigDraft(prev=>({...prev,[k]:e.target.checked}))}/></label>)}</div><button className="btn primary wide" onClick={saveConfig} disabled={busy||!connected}>Save Risk & Management Settings</button><p className="subtle">Risk checks use the authenticated Binance Demo wallet, live Demo positions and durable PostgreSQL risk ledger. If Demo account or ledger data is unavailable, new entries are blocked.</p></div>
      <div className="panel"><h2>Market Data Source</h2>
        <div className="list-row"><b>Supported venue</b><span>BINANCE FUTURES DEMO ONLY</span></div>
        <div className="list-row"><b>Combined stream groups</b><span>{marketObs?.primary_binance_demo_stream?.websocket_group_count??0}</span></div>
        <div className="list-row"><b>Qualified symbols subscribed</b><span>{marketObs?.primary_binance_demo_stream?.active_symbols?.length??0}</span></div>
        <div className="list-row"><b>Healthy synchronized books</b><span>{marketObs?.summary?.healthy_feed_count??0}</span></div>
        <p className="subtle">Live Binance, Bybit and Delta market-data adapters are disabled. The operator cannot select another exchange source.</p>
      </div>
      <div className="panel"><h2>Runtime Diagnostics</h2><pre className="diagnostic">{JSON.stringify({health,diagnostics,control},null,2)}</pre></div>
    </>;
  }

  const pages={dashboard:renderDashboard,marketdata:renderMarketData,orderflow:()=> <FlowTabErrorBoundary><FlowTradingWorkspace apiBase={apiBase} controlToken={token} /></FlowTabErrorBoundary>,charts:()=> null,test:renderTestCenter,decision:()=> <DecisionHistory api={api} requestedDecisionId={decisionReturnId} onOpenTradeReplay={(decision)=>{setReplayEntryOrderId(decision.entry_order_id);setChartsMounted(true);setPage("charts");}}/>,positions:renderPositions,watchlist:renderWatchlist,alerts:renderMarketAlerts,controls:renderControls};
  return <div className="app-root"><aside className="desktop-nav"><div className="brand-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><nav>{NAV.map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>{if(n.key==="charts")setChartsMounted(true);setPage(n.key);}}><span className="nav-symbol">{n.icon}</span>{n.label}</button>)}</nav><div className="nav-foot"><span className={connected?"dot green":"dot red"}/>{connected?"API reachable":"API offline"}<small>Remote operator console</small></div></aside><main className="main"><div className="mobile-top"><div className="brand-mark small-mark">OF</div><div className="brand-text">ORDERFLOW<span>SCALPER</span></div><button className="refresh" onClick={refreshAll}>↻</button></div><div className="page-content">{pages[page]()} {chartsMounted&&<div style={{display:page==="charts"?"block":"none"}}><TradeReplay api={api} initialEntryOrderId={replayEntryOrderId} onOpenDecision={(id)=>{setDecisionReturnId(id);setPage("decision");}}/></div>}</div><footer className="footnote">OrderFlow Scalper · Demo execution · Demo + Live public market data</footer></main><nav className="mobile-nav">{NAV.filter(n=>["dashboard","marketdata","orderflow","charts","test","decision","positions","alerts","controls"].includes(n.key)).map(n=><button key={n.key} className={page===n.key?"selected":""} onClick={()=>{if(n.key==="charts")setChartsMounted(true);setPage(n.key);if(n.key==="activity")setLivePanel("overview");}}><span>{n.icon}</span><small>{n.key==="marketdata"?"Feed":n.key==="orderflow"?"Flow":n.key==="charts"?"Charts":n.key==="test"?"Test":n.key==="decision"?"Decision":n.key==="positions"?"Positions":n.key==="alerts"?"Alerts":n.key==="controls"?"Control":"Dashboard"}</small></button>)}</nav>{notice&&<div className="toast" onClick={()=>setNotice("")}>{notice}<span>×</span></div>}</div>;
}