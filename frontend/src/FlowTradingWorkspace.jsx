import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Capacitor } from "@capacitor/core";
import { Directory, Filesystem } from "@capacitor/filesystem";
import { Share } from "@capacitor/share";
import OrderFlowMonitor from "./OrderFlowMonitor.jsx";

const card = { background:"#111827", border:"1px solid #263244", borderRadius:12, padding:12, minWidth:0 };
const muted = { color:"#9ca3af", fontSize:12 };
const field = { width:"100%", minWidth:0, boxSizing:"border-box", padding:11, borderRadius:8, border:"1px solid #374151", background:"#030712", color:"#fff" };
const btn = { padding:"10px 13px", borderRadius:8, border:"1px solid #374151", background:"#1f2937", color:"#fff", fontWeight:700 };
const moneyValue = (v) => Number(v||0).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2})+" USDT";

export default function FlowTradingWorkspace({ apiBase="", controlToken="" }) {
  const base = String(apiBase||"").trim().replace(/\/$/,"");
  const [selectedEnvironment,setSelectedEnvironment] = useState("demo");
  const [liveStatus,setLiveStatus] = useState(null);
  const [liveMarket,setLiveMarket] = useState(null);
  const [liveAccount,setLiveAccount] = useState(null);
  const [liveWatchlist,setLiveWatchlist] = useState(["BTCUSDT"]);
  const [liveSymbolDraft,setLiveSymbolDraft] = useState("ETHUSDT");
  const [liveBusy,setLiveBusy] = useState(false);
  const [liveMessage,setLiveMessage] = useState("");
  const [symbols,setSymbols] = useState(["BTCUSDT"]);
  const [draft,setDraft] = useState("ETHUSDT");
  const [selected,setSelected] = useState("BTCUSDT");
  const [margin,setMargin] = useState("10");
  const [leverage,setLeverage] = useState("5");
  const [strategyId,setStrategyId] = useState("INDEPENDENT_FLOW");
  const [status,setStatus] = useState(null);
  const [independentPlugins,setIndependentPlugins] = useState({
    time:{enabled:false,duration_seconds:10},
    percentage:{enabled:false,target_progress_pct:70},
    momentum:{enabled:false},
    ledger:{enabled:false}
  });
  const [pluginMessage,setPluginMessage] = useState("");
  const [momentumSurvivalConfig,setMomentumSurvivalConfig] = useState({horizon_seconds:5,exit_threshold_pct:80,min_observations:8,consecutive_threshold_hits:2});
  const [ledgerDownloadMessage,setLedgerDownloadMessage] = useState("");
  const [recordLedgerThisRun,setRecordLedgerThisRun] = useState(false);
  const [ledgerRuns,setLedgerRuns] = useState([]);
  const [selectedLedgerRun,setSelectedLedgerRun] = useState("");

  const downloadIndependentLedger=useCallback(async(format)=>{
    if(!base||!controlToken)return;
    setLedgerDownloadMessage("Preparing "+format.toUpperCase()+" ledger…");
    try{
      const response=await fetch(base+"/api/independent-exits/ledger/export?output="+format+(selectedLedgerRun?"&run_id="+encodeURIComponent(selectedLedgerRun):""),{headers:{"X-Control-Token":controlToken}});
      if(!response.ok){const body=await response.json().catch(()=>({}));throw new Error(body.detail||"Ledger export failed ("+response.status+")");}
      const blob=await response.blob();
      if(!blob.size)throw new Error("The ledger export is empty.");
      const filename="independent_trade_ledger"+(selectedLedgerRun?"_"+selectedLedgerRun:"")+"."+format;
      if(Capacitor.isNativePlatform()){
        const base64=await new Promise((resolve,reject)=>{const reader=new FileReader();reader.onload=()=>{const value=String(reader.result||"");resolve(value.slice(value.indexOf(",")+1));};reader.onerror=()=>reject(new Error("Could not prepare ledger file."));reader.readAsDataURL(blob);});
        const saved=await Filesystem.writeFile({path:filename,data:base64,directory:Directory.Documents,recursive:true});
        await Share.share({title:"Independent trade ledger",text:"Trade research ledger",files:[saved.uri],dialogTitle:"Save or share ledger"});
      }else{
        const url=URL.createObjectURL(blob);const link=document.createElement("a");link.href=url;link.download=filename;document.body.appendChild(link);link.click();link.remove();window.setTimeout(()=>URL.revokeObjectURL(url),60000);
      }
      setLedgerDownloadMessage("Ledger export prepared: "+filename);
    }catch(e){setLedgerDownloadMessage(e.message||"Ledger export failed.");}
  },[base,controlToken,selectedLedgerRun]);
  const [error,setError] = useState("");
  const [busy,setBusy] = useState(false);
  const [marketSelection,setMarketSelection] = useState(null);
  const [marketLoading,setMarketLoading] = useState(false);
  const [marketError,setMarketError] = useState("");
  const [symbolNotice,setSymbolNotice] = useState("");
  const today = new Intl.DateTimeFormat("en-CA",{timeZone:"Asia/Kolkata"}).format(new Date());
  const [startDate,setStartDate] = useState(today);
  const [endDate,setEndDate] = useState(today);
  const [scorecardHours,setScorecardHours] = useState("1");
  const [flowControl,setFlowControl] = useState(null);
  const [schedules,setSchedules] = useState([]);
  const schedulesDirty = useRef(false);
  const controlInitialized = useRef(false);
  const [scheduleMessage,setScheduleMessage] = useState("");
  const [thresholdDraft,setThresholdDraft] = useState("20");
  const [capitalMessage,setCapitalMessage] = useState("");
  const [scorecards,setScorecards] = useState(null);
  const [scorecardsBusy,setScorecardsBusy] = useState(false);
  const [scorecardsError,setScorecardsError] = useState("");
  const scorecardRequestInFlight = useRef(false);
  const [report,setReport] = useState(null);
  const [reportBusy,setReportBusy] = useState(false);
  const [reportDownloadBusy,setReportDownloadBusy] = useState(false);
  const [reportDownloadMessage,setReportDownloadMessage] = useState("");
  const reportRequestInFlight = useRef(false);
  const headers = useMemo(()=>({"Content-Type":"application/json","X-Control-Token":controlToken}),[controlToken]);
  const request = useCallback(async(path,options={})=>{
    if(!base) throw new Error("Backend API URL is not configured.");
    const response=await fetch(base+path,{...options,headers:{...headers,...(options.headers||{})}});
    const body=await response.json().catch(()=>({}));
    if(!response.ok) throw new Error(body.detail||"Flow engine request failed ("+response.status+")");
    return body;
  },[base,headers]);

  const refreshMarketSelection=useCallback(async()=>{
    if(!base||!controlToken)return;
    setMarketLoading(true);setMarketError("");
    try{setMarketSelection(await request("/api/independent-flow/market-selection"));}
    catch(e){setMarketError(e.message||"Could not load Demo market rankings.");}
    finally{setMarketLoading(false);}
  },[base,controlToken,request]);
  const refresh=useCallback(async()=>{
    if(!base||!controlToken) return;
    try { const s=await request("/api/independent-flow/status"); setStatus(s); if(s.selected_strategy_id) setStrategyId(s.selected_strategy_id); if(Array.isArray(s.watchlist)){const restored=s.watchlist.map(x=>String(x||"").trim().toUpperCase()).filter(Boolean);setSymbols(current=>current.length===restored.length&&current.every((symbol,index)=>symbol===restored[index])?current:restored);setSelected(current=>restored.includes(current)?current:(restored[0]||""));} }
    catch(e){setError(e.message);}
  },[base,controlToken,request]);
  useEffect(()=>{void refresh();const t=setInterval(refresh,status?.running?1000:5000);return()=>clearInterval(t);},[refresh,status?.running]);
  useEffect(()=>{void refreshMarketSelection();const t=setInterval(refreshMarketSelection,60000);return()=>clearInterval(t);},[refreshMarketSelection]);
  const refreshReport=useCallback(async()=>{
    if(!base||!controlToken||!startDate||!endDate||reportRequestInFlight.current)return;
    reportRequestInFlight.current=true;
    setReportBusy(true);
    try{const q=new URLSearchParams({start_date:startDate,end_date:endDate});const data=await request("/api/independent-flow/metrics?"+q.toString());setReport(data);setError("");}
    catch(e){setError(e.message);}
    finally{reportRequestInFlight.current=false;setReportBusy(false);}
  },[base,controlToken,startDate,endDate,request]);
  const refreshScorecards=useCallback(async()=>{
    if(!base||!controlToken||scorecardRequestInFlight.current)return;
    scorecardRequestInFlight.current=true;
    setScorecardsBusy(true);setScorecardsError("");
    try{const data=await request("/api/independent-flow/scorecards?hours="+encodeURIComponent(scorecardHours));setScorecards(data);}
    catch(e){setScorecardsError(e.message||"Flow performance metrics are unavailable.");}
    finally{scorecardRequestInFlight.current=false;setScorecardsBusy(false);}
  },[base,controlToken,scorecardHours,request]);
  useEffect(()=>{
    void refreshScorecards();
    const timer=setInterval(()=>void refreshScorecards(),30000);
    return()=>clearInterval(timer);
  },[refreshScorecards]);
  const refreshFlowControl=useCallback(async()=>{
    if(!base||!controlToken)return;
    try{
      const data=await request("/api/independent-flow/control");
      setFlowControl(data);
      if(!schedulesDirty.current)setSchedules(data.schedules||[]);
      if(!controlInitialized.current){setThresholdDraft(String(data.threshold_pct??20));controlInitialized.current=true;}
    }catch(e){setScheduleMessage(e.message||"Could not load engine schedules.");}
  },[base,controlToken,request]);
  useEffect(()=>{void refreshFlowControl();const t=setInterval(refreshFlowControl,5000);return()=>clearInterval(t);},[refreshFlowControl]);
  const saveSchedules=async()=>{
    setScheduleMessage("");
    try{const data=await request("/api/independent-flow/schedules",{method:"POST",body:JSON.stringify({schedules})});setFlowControl(data);setSchedules(data.schedules||[]);schedulesDirty.current=false;setScheduleMessage("Schedules saved. Backend scheduler is active in IST.");}
    catch(e){setScheduleMessage(e.message||"Schedule save failed.");}
  };
  const saveThreshold=async()=>{
    setCapitalMessage("");
    try{const data=await request("/api/independent-flow/capital-threshold",{method:"POST",body:JSON.stringify({threshold_pct:Number(thresholdDraft)})});setFlowControl(data);setCapitalMessage("Capital halt threshold saved.");}
    catch(e){setCapitalMessage(e.message||"Could not save capital threshold.");}
  };
  const removeCapitalHalt=async()=>{
    setCapitalMessage("");
    try{const data=await request("/api/independent-flow/remove-halt",{method:"POST"});setFlowControl(data);setCapitalMessage("Halt removed. Baseline reset to current Binance Demo wallet balance.");}
    catch(e){setCapitalMessage(e.message||"Could not remove capital halt.");}
  };

  const downloadExcel=useCallback(async()=>{
    if(!base||!controlToken||!startDate||!endDate)return;
    setReportDownloadBusy(true);setError("");setReportDownloadMessage("");
    try{
      const q=new URLSearchParams({start_date:startDate,end_date:endDate,output:"xlsx"});
      const response=await fetch(base+"/api/independent-flow/report?"+q.toString(),{
        method:"GET",headers:{"X-Control-Token":controlToken}
      });
      if(!response.ok){
        const body=await response.json().catch(()=>({}));
        throw new Error(body.detail||"Excel export failed ("+response.status+")");
      }
      const blob=await response.blob();
      if(!blob.size)throw new Error("Binance returned an empty Excel report.");
      const filename="binance_demo_trades_"+startDate+"_to_"+endDate+".xlsx";
      if(Capacitor.isNativePlatform()){
        const base64=await new Promise((resolve,reject)=>{
          const reader=new FileReader();
          reader.onload=()=>{const value=String(reader.result||"");const comma=value.indexOf(",");resolve(comma>=0?value.slice(comma+1):"");};
          reader.onerror=()=>reject(new Error("Could not prepare the Excel file for Android storage."));
          reader.readAsDataURL(blob);
        });
        if(!base64)throw new Error("The Excel report could not be encoded for Android storage.");
        const saved=await Filesystem.writeFile({path:filename,data:base64,directory:Directory.Documents,recursive:true});
        try{
          await Share.share({
            title:"Binance Demo Excel report",
            text:"Binance Futures Demo trade report",
            files:[saved.uri],
            dialogTitle:"Save or share Excel report"
          });
          setReportDownloadMessage("Excel file ready to save/share: "+filename);
        }catch(shareError){
          const detail=shareError?.message||String(shareError||"Unknown Android share error");
          setReportDownloadMessage("Excel was written to the app Documents directory, but Android could not open the file share sheet. URI: "+saved.uri+" · "+detail);
          throw new Error("Excel file created, but Android sharing failed: "+detail);
        }
        return;
      }
      const url=URL.createObjectURL(blob);
      const link=document.createElement("a");
      link.href=url;link.download=filename;link.style.display="none";
      document.body.appendChild(link);link.click();link.remove();
      window.setTimeout(()=>URL.revokeObjectURL(url),60000);
      setReportDownloadMessage("Excel download started: "+filename);
    }catch(e){setError(e.message||"Excel export failed.");}
    finally{setReportDownloadBusy(false);}
  },[base,controlToken,startDate,endDate]);
  useEffect(()=>{
    void refreshReport();
    const timer=setInterval(()=>{void refreshReport();},status?.running?5000:15000);
    return ()=>clearInterval(timer);
  },[refreshReport,status?.running]);
  const setPreset=(days)=>{
    const end=today;const d=new Date(end+"T00:00:00+05:30");d.setDate(d.getDate()-(days-1));
    setStartDate(new Intl.DateTimeFormat("en-CA",{timeZone:"Asia/Kolkata"}).format(d));setEndDate(end);
  };
  useEffect(()=>{if(symbols.length&&!symbols.includes(selected))setSelected(symbols[0]);},[symbols,selected]);
  const saveSymbols=async(next)=>{
    setBusy(true);setError("");
    try{const result=await request("/api/independent-flow/watchlist",{method:"POST",body:JSON.stringify({symbols:next})});setSymbols(result.watchlist||next);await refresh();}
    catch(e){setError(e.message);}finally{setBusy(false);}
  };
  const addSymbol=()=>{
    const s=draft.trim().toUpperCase();
    if(!/^[A-Z0-9]{3,20}USDT$/.test(s)){setError("Enter a USDT perpetual pair, for example SOLUSDT.");return;}
    if(symbols.includes(s)){setSelected(s);return;}
    if(symbols.length>=30){setError("Maximum 30 pairs in this watchlist.");return;}
    void (async()=>{try{const check=await request("/api/independent-flow/symbol-check?symbol="+encodeURIComponent(s));if(!check.tradable){setSymbolNotice(s+" is not tradable on Binance Futures Demo.");return;}await saveSymbols([...symbols,s]);setSelected(s);setDraft("");setSymbolNotice(s+" added · Demo tradable.");}catch(e){setSymbolNotice(e.message||"Demo availability check failed.");}})();
  };
  const removeSymbol=(s)=>{if(status?.running){setError("Stop the engine before changing its watchlist.");return;}void saveSymbols(symbols.filter(x=>x!==s));};
  const toggle=async()=>{
    setBusy(true);setError("");
    try{
      if(status?.running) {
        await request("/api/independent-flow/stop",{method:"POST"});
        await request("/api/independent-exits/ledger/run/stop",{method:"POST"}).catch(()=>{});
        setRecordLedgerThisRun(false);
        await refreshLedgerRuns();
      } else {
        if(recordLedgerThisRun) await request("/api/independent-exits/ledger/run/start",{method:"POST"});
        try {
          await request("/api/independent-flow/start",{method:"POST",body:JSON.stringify({margin_usdt:Number(margin),leverage:Number(leverage)})});
        } catch(startError) {
          if(recordLedgerThisRun) await request("/api/independent-exits/ledger/run/stop",{method:"POST"}).catch(()=>{});
          throw startError;
        }
      }
      await refresh();
    }catch(e){setError(e.message);}finally{setBusy(false);}
  };
  const changeStrategy=async(next)=>{
    const previous=status?.selected_strategy_id||strategyId;
    setStrategyId(next);setError("");
    try{
      const updated=await request("/api/independent-flow/strategy",{method:"POST",body:JSON.stringify({strategy_id:next})});
      setStatus(updated);
    }catch(e){setStrategyId(previous);setError(e.message||"Could not change strategy.");}
  };
  const configureIndependentPlugin=useCallback(async(name,values)=>{
    try{
      const result=await request("/api/independent-exits/config/"+name,{method:"POST",body:JSON.stringify(values)});
      setIndependentPlugins(current=>({...current,[name]:{...current[name],...result}}));
      setPluginMessage(name+" configuration saved · independent module");
    }catch(e){setPluginMessage(e.message||"Could not configure independent module.");}
  },[request]);
  const configureMomentumSurvival=useCallback(async(values)=>{
    try{
      const result=await request("/api/momentum-survival-executor/configure",{method:"POST",body:JSON.stringify(values)});
      setMomentumSurvivalConfig({
        horizon_seconds:Number(result.prediction_horizon_seconds??momentumSurvivalConfig.horizon_seconds),
        exit_threshold_pct:Number(result.markov_exit_threshold_pct??momentumSurvivalConfig.exit_threshold_pct),
        min_observations:Number(result.min_observations??momentumSurvivalConfig.min_observations),
        consecutive_threshold_hits:Number(result.consecutive_threshold_hits??momentumSurvivalConfig.consecutive_threshold_hits)
      });
      setPluginMessage("Momentum Survival Markov settings saved.");
    }catch(e){setPluginMessage(e.message||"Could not save Momentum Survival settings.");}
  },[request,momentumSurvivalConfig.horizon_seconds,momentumSurvivalConfig.exit_threshold_pct]);
  useEffect(()=>{
    if(!base||!controlToken)return;
    let cancelled=false;
    request("/api/independent-exits/status").then(data=>{
      if(cancelled||!data.mechanisms)return;
      setIndependentPlugins(data.mechanisms);
    }).catch(()=>{});
    return()=>{cancelled=true;};
  },[base,controlToken,request]);
  useEffect(()=>{
    if(!base||!controlToken)return;
    let cancelled=false;
    request("/api/momentum-survival-executor/status").then(data=>{
      if(cancelled)return;
      setMomentumSurvivalConfig({
        horizon_seconds:Number(data.prediction_horizon_seconds??5),
        exit_threshold_pct:Number(data.markov_exit_threshold_pct??80),
        min_observations:Number(data.min_observations??8),
        consecutive_threshold_hits:Number(data.consecutive_threshold_hits??2)
      });
    }).catch(()=>{});
    return()=>{cancelled=true;};
  },[base,controlToken,request]);
  const symbolStates=status?.symbols||[];
  const activePositions=status?.open_positions||[];
  const selectedState=symbolStates.find(x=>x.symbol===selected);
  const refreshLive=useCallback(async()=>{
    if(!base||!controlToken)return;
    try{
      const [status,market]=await Promise.all([
        request("/api/live/status"),
        request("/api/live/market-selection")
      ]);
      setLiveStatus(status);setLiveMarket(market);
      if(Array.isArray(status?.flow?.watchlist))setLiveWatchlist(status.flow.watchlist);
    }catch(e){setLiveMessage(e.message||"Live status unavailable.");}
  },[base,controlToken,request]);
  useEffect(()=>{
    if(selectedEnvironment!=="live")return;
    void refreshLive();
    const timer=setInterval(()=>void refreshLive(),5000);
    return()=>clearInterval(timer);
  },[selectedEnvironment,refreshLive]);
  const liveAction=async(path,options={})=>{
    setLiveBusy(true);setLiveMessage("");
    try{const result=await request(path,options);setLiveMessage("Live request completed.");await refreshLive();return result;}
    catch(e){setLiveMessage(e.message||"Live request failed.");return null;}
    finally{setLiveBusy(false);}
  };
  const saveLiveWatchlist=()=>liveAction("/api/live/flow/watchlist",{method:"POST",body:JSON.stringify({symbols:liveWatchlist})});
  const startLive=()=>liveAction("/api/live/flow/start",{method:"POST",body:JSON.stringify({margin_usdt:Number(margin),leverage:Number(leverage)})});
  const stopLive=()=>liveAction("/api/live/flow/stop",{method:"POST"});
  const loadLiveAccount=async()=>{
    setLiveBusy(true);setLiveMessage("");
    try{setLiveAccount(await request("/api/live/account"));setLiveMessage("Live account snapshot refreshed.");}
    catch(e){setLiveMessage(e.message||"Live account snapshot unavailable.");}
    finally{setLiveBusy(false);}
  };
  if(selectedEnvironment==="live")return <div style={{display:"grid",gap:12,color:"#f3f4f6"}}>
    <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:10,flexWrap:"wrap"}}>
      <div><h1 style={{margin:"0 0 4px"}}>Order Flow · Trading Environment</h1><p style={muted}>Live controls are isolated from the Demo workspace.</p></div>
      <div style={{display:"flex",gap:6}}>
        <button type="button" style={{...btn,background:"#172554",borderColor:"#1d4ed8"}} onClick={()=>setSelectedEnvironment("demo")}>Demo</button>
        <button type="button" style={{...btn,background:"#7f1d1d",borderColor:"#ef4444"}} aria-pressed="true">Live</button>
      </div>
    </div>
    <section style={{...card,border:"1px solid #b45309",background:"#271b0b"}}>
      <b style={{color:"#fbbf24"}}>Live execution remains fail-closed</b>
      <p style={{...muted,color:"#fcd34d",lineHeight:1.5}}>This view calls only /api/live/* endpoints. It never falls back to Demo endpoints. Order submission stays blocked until the server-side Live execution and risk-reservation certification gates are enabled and the Live risk store is healthy.</p>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <b>Live runtime status</b>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <div><small style={muted}>Server execution gate</small><div><b>{liveStatus?.execution_enabled_by_server?"ENABLED":"DISABLED"}</b></div></div>
        <div><small style={muted}>Risk lifecycle gate</small><div><b>{liveStatus?.risk_reservations_certified?"CERTIFIED":"NOT CERTIFIED"}</b></div></div>
        <div><small style={muted}>Credentials</small><div><b>{liveStatus?.credentials_configured?"CONFIGURED":"MISSING"}</b></div></div>
        <div><small style={muted}>Risk storage</small><div><b>{liveStatus?.risk_storage_ready?"AVAILABLE":"UNAVAILABLE"}</b></div></div>
        <div><small style={muted}>Flow engine</small><div><b>{liveStatus?.flow?.running?"RUNNING":"STOPPED"}</b></div></div>
        <div><small style={muted}>Live order gate</small><div><b style={{color:liveStatus?.live_order_submission_enabled?"#4ade80":"#f87171"}}>{liveStatus?.live_order_submission_enabled?"OPEN":"BLOCKED"}</b></div></div>
      </div>
      <small style={muted}>Risk kill switch: {liveStatus?.risk_kill_switch?.active===false?"CLEARED":"ACTIVE / UNKNOWN"} · Store: {liveStatus?.risk_storage_provider||"checking"}</small>
      <button type="button" style={btn} disabled={liveBusy} onClick={()=>void refreshLive()}>Refresh Live status</button>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <b>Live market selection</b>
      <small style={muted}>{liveMarket?.tradable_symbol_count??"--"} tradable USDT perpetuals · {liveMarket?.source||"Awaiting exchange data"}</small>
      <div style={{display:"grid",gridTemplateColumns:"1fr 1fr",gap:10}}>
        <div><b>Top gainers</b>{(liveMarket?.gainers||[]).slice(0,8).map(x=><div key={x.symbol} style={{display:"flex",justifyContent:"space-between",padding:"5px 0",borderBottom:"1px solid #263244"}}><span>{x.symbol}</span><span style={{color:"#4ade80"}}>{Number(x.change_pct).toFixed(2)}%</span></div>)}</div>
        <div><b>Top losers</b>{(liveMarket?.losers||[]).slice(0,8).map(x=><div key={x.symbol} style={{display:"flex",justifyContent:"space-between",padding:"5px 0",borderBottom:"1px solid #263244"}}><span>{x.symbol}</span><span style={{color:"#f87171"}}>{Number(x.change_pct).toFixed(2)}%</span></div>)}</div>
      </div>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <b>Live watchlist</b>
      <div style={{display:"flex",gap:8}}>
        <input aria-label="Live symbol" value={liveSymbolDraft} onChange={e=>setLiveSymbolDraft(e.target.value.toUpperCase())} style={field}/>
        <button type="button" style={btn} disabled={liveWatchlist.length>=30||!liveSymbolDraft.trim()} onClick={()=>{const symbol=liveSymbolDraft.trim().toUpperCase();if(/^[A-Z0-9]{3,20}USDT$/.test(symbol)&&!liveWatchlist.includes(symbol)){setLiveWatchlist(v=>[...v,symbol]);setLiveSymbolDraft("");}}}>Add</button>
      </div>
      <div style={{display:"flex",gap:6,flexWrap:"wrap"}}>{liveWatchlist.map(symbol=><button key={symbol} type="button" style={{...btn,padding:"6px 9px"}} onClick={()=>setLiveWatchlist(v=>v.filter(x=>x!==symbol))}>{symbol} ×</button>)}</div>
      <button type="button" style={btn} disabled={liveBusy} onClick={()=>void saveLiveWatchlist()}>Save Live watchlist</button>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <b>Live Flow controls</b>
      <div style={{display:"grid",gridTemplateColumns:"1fr 1fr",gap:8}}>
        <label style={muted}>Margin (USDT)<input value={margin} onChange={e=>setMargin(e.target.value)} type="number" min="1" style={{...field,marginTop:5}}/></label>
        <label style={muted}>Leverage<input value={leverage} onChange={e=>setLeverage(e.target.value)} type="number" min="1" max="20" style={{...field,marginTop:5}}/></label>
      </div>
      <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
        <button type="button" style={{...btn,background:"#14532d"}} disabled={liveBusy||!!liveStatus?.flow?.running} onClick={()=>void startLive()}>Start Live Flow</button>
        <button type="button" style={{...btn,background:"#7f1d1d"}} disabled={liveBusy||!liveStatus?.flow?.running} onClick={()=>void stopLive()}>Stop Live Flow</button>
        <button type="button" style={btn} disabled={liveBusy} onClick={()=>void loadLiveAccount()}>Reconcile Live account</button>
      </div>
      {liveAccount&&<div style={{padding:10,background:"#030712",borderRadius:8}}><b>Last account snapshot</b><div style={muted}>Positions: {liveAccount.active_position_count} · Standard orders: {liveAccount.open_order_count} · Algo orders: {liveAccount.open_algo_order_count} · Observed: {new Date(liveAccount.observed_at_ms).toLocaleString()}</div></div>}
      {liveMessage&&<div role="status" style={{...muted,color:"#fbbf24"}}>{liveMessage}</div>}
    </section>
    <section style={{...card,display:"grid",gap:6}}>
      <b>Live feature boundaries</b>
      <small style={muted}>Live status, market selection, watchlist, Flow start/stop, account snapshot, percentage exit, Momentum Survival and timer controls are exposed by the current Live API. Live reports, Excel exports, schedule/capital controls and independent-exit ledger exports remain unavailable here and are intentionally not redirected to Demo.</small>
    </section>
  </div>;
  return <div style={{display:"grid",gap:12,color:"#f3f4f6"}}>
    <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:10,flexWrap:"wrap"}}>
      <div>
        <h1 style={{margin:"0 0 4px"}}>Order Flow & Auto Execution</h1>
        <p style={muted}>Independent V1 Demo engine · separate from the nine-layer decision engine.</p>
      </div>
      <div style={{display:"flex",gap:6}}>
        <button type="button" style={{...btn,background:"#172554",borderColor:"#1d4ed8"}} aria-pressed="true">Demo</button>
        <button type="button" style={{...btn,background:"#7f1d1d",borderColor:"#ef4444"}} onClick={()=>{setSelectedEnvironment("live");setLiveMessage("");}}>Live</button>
      </div>
    </div>
    <section style={{...card,display:"grid",gap:10}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:10,flexWrap:"wrap"}}>
        <div><b>Flow performance</b><div style={muted}>Rolling Binance Demo results · last {scorecardHours} hour{Number(scorecardHours)===1?"":"s"}</div></div>
        <label style={{display:"flex",alignItems:"center",gap:7,...muted}}>Lookback (hours)
          <input aria-label="Flow performance lookback hours" type="number" min="1" max="720" step="1" value={scorecardHours} onChange={e=>setScorecardHours(e.target.value)} onBlur={()=>{if(!/^\d+$/.test(scorecardHours)||Number(scorecardHours)<1||Number(scorecardHours)>720)setScorecardHours("1");}} style={{...field,width:86,padding:8}}/>
        </label>
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(auto-fit,minmax(96px,1fr))",gap:8}}>
        {[
          ["Executed positions",scorecards?.executed_positions??"--","#e5e7eb"],
          ["Profit exits",scorecards?.profit_exits??"--","#4ade80"],
          ["Loss exits",scorecards?.loss_exits??"--","#f87171"],
          ["Profit trade turnover",scorecards?moneyValue(scorecards.profit_turnover):"--","#4ade80"],
          ["Loss trade turnover",scorecards?moneyValue(scorecards.loss_turnover):"--","#f87171"],
          ["Gross P&L",scorecards?moneyValue(scorecards.gross_pnl):"--",Number(scorecards?.gross_pnl||0)>=0?"#4ade80":"#f87171"],
          ["Commission",scorecards?moneyValue(scorecards.commission):"--","#fbbf24"],
          ["Net P&L",scorecards?moneyValue(scorecards.net_pnl):"--",Number(scorecards?.net_pnl||0)>=0?"#4ade80":"#f87171"]
        ].map(([label,value,color])=><div key={label} style={{background:"#0b1220",border:"1px solid #263244",borderRadius:9,padding:10,minWidth:0}}>
          <div style={{...muted,minHeight:30}}>{label}</div><b style={{fontSize:18,color,overflowWrap:"anywhere"}}>{value}</b>
        </div>)}
      </div>
      <div style={muted}>{scorecardsBusy?"Updating Flow scorecards…":scorecardsError|| (scorecards?"Updated "+new Date(scorecards.window_end).toLocaleTimeString("en-IN",{timeZone:"Asia/Kolkata"})+" · "+scorecards.data_source.replaceAll("_"," ").toLowerCase():"Waiting for scorecard data.")}</div>
    </section>
    <section style={{...card,display:"grid",gap:12,border:"1px solid #334155"}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <div><b>Engine schedule</b><div style={muted}>Daily operating windows · Asia/Kolkata (IST)</div></div>
        <span style={{...muted,color:flowControl?.active_schedule?"#4ade80":"#9ca3af"}}>{flowControl?.active_schedule?"ACTIVE WINDOW":"SCHEDULE "+(schedules.filter(x=>x.enabled).length?"CONFIGURED":"NOT CONFIGURED")}</span>
      </div>
      <div style={{display:"flex",gap:6,borderBottom:"1px solid #263244",paddingBottom:8}}>
        <span style={{padding:"7px 11px",borderRadius:8,background:"#1d4ed8",fontSize:12,fontWeight:800}}>Schedules</span>
        <span style={{padding:"7px 11px",borderRadius:8,background:"#0b1220",fontSize:12,color:"#9ca3af"}}>Daily · IST</span>
      </div>
      <div style={{display:"grid",gap:8}}>
        {schedules.map((item,index)=><div key={item.id||index} style={{display:"grid",gridTemplateColumns:"minmax(0,1fr) minmax(0,1fr) auto",gap:8,alignItems:"end",padding:10,background:"#0b1220",border:"1px solid #263244",borderRadius:10}}>
          <label style={{fontSize:11,color:"#9ca3af"}}>Schedule {index+1} · FROM<input type="time" value={item.from} onChange={e=>{schedulesDirty.current=true;setSchedules(current=>current.map((x,i)=>i===index?{...x,from:e.target.value}:x));}} style={{...field,marginTop:5,padding:9}}/></label>
          <label style={{fontSize:11,color:"#9ca3af"}}>TO<input type="time" value={item.to} onChange={e=>{schedulesDirty.current=true;setSchedules(current=>current.map((x,i)=>i===index?{...x,to:e.target.value}:x));}} style={{...field,marginTop:5,padding:9}}/></label>
          <button type="button" title="Remove schedule" style={{...btn,color:"#fca5a5",padding:"9px 11px"}} onClick={()=>{schedulesDirty.current=true;setSchedules(current=>current.filter((_,i)=>i!==index));}}>✕</button>
        </div>)}
      </div>
      <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
        <button type="button" style={{...btn,background:"#172554",borderColor:"#1d4ed8"}} onClick={()=>{schedulesDirty.current=true;setSchedules(current=>[...current,{id:"schedule-"+Date.now(),from:"09:00",to:"17:00",enabled:true}]);}} disabled={schedules.length>=24}>＋ Add schedule</button>
        <button type="button" style={{...btn,background:"#166534",borderColor:"#15803d"}} onClick={saveSchedules}>Save schedules</button>
      </div>
      <div style={muted}>Schedules cannot overlap. Each window starts Flow at its From time and stops it at its To time. With no enabled schedules, manual engine control remains available.</div>
      {scheduleMessage&&<div role="status" style={{fontSize:12,color:scheduleMessage.toLowerCase().includes("overlap")||scheduleMessage.toLowerCase().includes("failed")?"#fca5a5":"#86efac"}}>{scheduleMessage}</div>}
      <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap",fontSize:12}}>
        <span>Engine: <b style={{color:flowControl?.running?"#4ade80":"#9ca3af"}}>{flowControl?.running?"RUNNING":"STOPPED"}</b></span>
        <span>Active window: <b>{flowControl?.active_schedule||"None"}</b></span>
      </div>
    </section>
    <section style={{...card,display:"grid",gap:12,border:flowControl?.halted?"1px solid #b91c1c":"1px solid #334155"}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <div><b>Capital protection</b><div style={muted}>Binance Futures Demo wallet · automatic engine halt</div></div>
        {flowControl?.halted&&<span style={{background:"#7f1d1d",color:"#fecaca",padding:"5px 9px",borderRadius:20,fontSize:11,fontWeight:800}}>HALTED</span>}
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <div style={{background:"#0b1220",border:"1px solid #263244",borderRadius:9,padding:11}}><div style={muted}>Current balance</div><b style={{fontSize:19}}>{flowControl?.current_balance==null?"--":moneyValue(flowControl.current_balance)}</b></div>
        <div style={{background:"#0b1220",border:"1px solid #263244",borderRadius:9,padding:11}}><div style={muted}>Baseline capital</div><b style={{fontSize:19}}>{flowControl?.baseline_balance==null?"--":moneyValue(flowControl.baseline_balance)}</b></div>
      </div>
      <label style={{fontSize:12,color:"#9ca3af"}}>Halt when capital falls by (%)
        <div style={{display:"flex",gap:8,marginTop:6}}>
          <input type="number" min="1" max="90" step="1" value={thresholdDraft} onChange={e=>setThresholdDraft(e.target.value)} style={{...field,maxWidth:120}}/>
          <button type="button" style={btn} onClick={saveThreshold}>Save threshold</button>
        </div>
      </label>
      <div style={muted}>Halt level: {flowControl?.halt_balance==null?"Set after first wallet check":moneyValue(flowControl.halt_balance)} · Default threshold: 20%. When triggered, scheduled and manual starts are blocked until you remove the halt.</div>
      {flowControl?.halted&&<div role="alert" style={{padding:11,borderRadius:9,background:"#450a0a",color:"#fecaca",fontWeight:800}}>Engine halt due to capital threshold drop. All schedules are suspended.</div>}
      <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
        <button type="button" style={{...btn,background:"#991b1b",borderColor:"#b91c1c"}} onClick={removeCapitalHalt} disabled={!flowControl?.halted}>Remove halt</button>
        {capitalMessage&&<span role="status" style={{...muted,alignSelf:"center"}}>{capitalMessage}</span>}
      </div>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <b>Currency-pair watchlist</b><span style={muted}>{symbols.length}/30 pairs · monitoring all added pairs</span>
      </div>
      <div style={{display:"flex",gap:7}}>
        <input value={draft} onChange={e=>setDraft(e.target.value.toUpperCase())} onKeyDown={e=>{if(e.key==="Enter")addSymbol();}} placeholder="Add pair e.g. SOLUSDT" aria-label="Add currency pair" style={{...field,flex:1}} disabled={status?.running}/>
        <button style={{...btn,background:"#2563eb",border:0}} onClick={addSymbol} disabled={busy||status?.running||symbols.length>=30}>ADD</button>
      </div>
      {symbolNotice&&<div style={{fontSize:12,color:symbolNotice.includes("not tradable")?"#fca5a5":"#86efac"}}>{symbolNotice}</div>}
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        {[["Top 20 Gainers · 24h",marketSelection?.gainers||[]],["Top 20 Losers · 24h",marketSelection?.losers||[]]].map(([title,items])=><details key={title} style={{border:"1px solid #374151",borderRadius:8,padding:8,minWidth:0}}>
          <summary style={{cursor:"pointer",fontSize:12,fontWeight:800}}>{title}</summary>
          <div style={{display:"grid",gap:7,marginTop:8,maxHeight:300,overflowY:"auto"}}>
            {marketLoading&&<span style={muted}>Refreshing Demo rankings…</span>}
            {!marketLoading&&items.length===0&&<span style={muted}>No ranking data available.</span>}
            {items.map(item=><label key={item.symbol} style={{display:"grid",gridTemplateColumns:"auto minmax(0,1fr)",gap:6,alignItems:"center",fontSize:12,opacity:item.tradable?1:0.65}}>
              <input type="checkbox" checked={symbols.includes(item.symbol)} disabled={status?.running||busy||!item.tradable||(!symbols.includes(item.symbol)&&symbols.length>=30)} onChange={e=>{const next=e.target.checked?[...symbols,item.symbol]:symbols.filter(s=>s!==item.symbol);void saveSymbols(next);setSymbolNotice(e.target.checked?item.symbol+" added.":item.symbol+" removed.");}}/>
              <span style={{minWidth:0}}><b>{item.symbol}</b><small style={{display:"block",color:item.tradable?"#86efac":"#fca5a5"}}>{item.tradable?"Tradable":"Not tradable"} · {Number(item.change_pct||0).toFixed(2)}%</small></span>
            </label>)}
          </div>
        </details>)}
      </div>
      {marketError&&<div style={{fontSize:12,color:"#fca5a5"}}>{marketError}</div>}
      <div style={muted}>Rankings and Demo contract availability refresh automatically every minute. Unavailable pairs cannot be selected.</div>
      <div style={{display:"flex",gap:7,flexWrap:"wrap"}}>
        {symbols.map(s=><div key={s} style={{display:"flex",alignItems:"center",gap:5,border:"1px solid "+(selected===s?"#3b82f6":"#374151"),background:selected===s?"#172c49":"#0b1220",borderRadius:8,padding:"6px 8px"}}>
          <button onClick={()=>setSelected(s)} style={{background:"transparent",border:0,color:"#fff",fontWeight:800,padding:2}}>{s}</button>
          {!status?.running&&<button aria-label={"Remove "+s} onClick={()=>removeSymbol(s)} style={{background:"transparent",border:0,color:"#f87171",fontWeight:900}}>×</button>}
        </div>)}
      </div>
      <div style={{display:"grid",gap:9,border:"1px solid #374151",borderRadius:10,padding:11,background:"#0b1220"}}>
        <b>Independent plug-in mechanisms</b>
        <span style={muted}>These controls configure separate modules. They do not alter Flow or PyTorch decision logic. All are disabled by default.</span>
        <label style={{display:"grid",gridTemplateColumns:"auto 1fr",gap:8,alignItems:"center"}}>
          <input type="checkbox" checked={!!independentPlugins.time?.enabled} onChange={e=>void configureIndependentPlugin("time",{enabled:e.target.checked})}/>
          <b>Time-based closing</b>
        </label>
        <label style={{...muted,display:"grid",gridTemplateColumns:"1fr 100px",alignItems:"center"}}>Maximum position duration (seconds)
          <input type="number" min="0.1" max="86400" step="0.1" value={independentPlugins.time?.duration_seconds??10} onChange={e=>setIndependentPlugins(v=>({...v,time:{...v.time,duration_seconds:Number(e.target.value)}}))} onBlur={()=>void configureIndependentPlugin("time",{duration_seconds:Number(independentPlugins.time?.duration_seconds??10)})} style={field}/>
        </label>
        <label style={{display:"grid",gridTemplateColumns:"auto 1fr",gap:8,alignItems:"center"}}>
          <input type="checkbox" checked={!!independentPlugins.percentage?.enabled} onChange={e=>void configureIndependentPlugin("percentage",{enabled:e.target.checked})}/>
          <b>Percentage-based closing</b>
        </label>
        <label style={{...muted,display:"grid",gridTemplateColumns:"1fr 100px",alignItems:"center"}}>Progress toward original TP (%)
          <input type="number" min="1" max="100" step="1" value={independentPlugins.percentage?.target_progress_pct??70} onChange={e=>setIndependentPlugins(v=>({...v,percentage:{...v.percentage,target_progress_pct:Number(e.target.value)}}))} onBlur={()=>void configureIndependentPlugin("percentage",{target_progress_pct:Number(independentPlugins.percentage?.target_progress_pct??70)})} style={field}/>
        </label>
        <label style={{display:"grid",gridTemplateColumns:"auto 1fr",gap:8,alignItems:"center"}}>
          <input type="checkbox" checked={!!independentPlugins.momentum?.enabled} onChange={e=>void configureIndependentPlugin("momentum",{enabled:e.target.checked})}/>
          <b>Mathematical momentum survival / invalidation</b>
        </label>
        <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8,paddingLeft:26}}>
          <label style={{...muted,display:"grid",gap:5}}>Prediction horizon (seconds)
            <input type="number" min="1" max="60" step="1" value={momentumSurvivalConfig.horizon_seconds} onChange={e=>setMomentumSurvivalConfig(v=>({...v,horizon_seconds:e.target.value}))} onBlur={()=>void configureMomentumSurvival({prediction_horizon_seconds:Number(momentumSurvivalConfig.horizon_seconds)})} style={field}/>
          </label>
          <label style={{...muted,display:"grid",gap:5}}>Markov exit threshold (%)
            <input type="number" min="1" max="90" step="1" value={momentumSurvivalConfig.exit_threshold_pct} onChange={e=>setMomentumSurvivalConfig(v=>({...v,exit_threshold_pct:e.target.value}))} onBlur={()=>void configureMomentumSurvival({markov_exit_threshold_pct:Number(momentumSurvivalConfig.exit_threshold_pct)})} style={field}/>
          </label>
        </div>
        <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8,paddingLeft:26}}>
          <label style={{...muted,display:"grid",gap:5}}>Number of observations
            <input type="number" min="1" max="80" step="1" value={momentumSurvivalConfig.min_observations} onChange={e=>setMomentumSurvivalConfig(v=>({...v,min_observations:e.target.value}))} onBlur={()=>void configureMomentumSurvival({min_observations:Number(momentumSurvivalConfig.min_observations)})} style={field}/>
          </label>
          <label style={{...muted,display:"grid",gap:5}}>Consecutive threshold hits
            <input type="number" min="1" max="80" step="1" value={momentumSurvivalConfig.consecutive_threshold_hits} onChange={e=>setMomentumSurvivalConfig(v=>({...v,consecutive_threshold_hits:e.target.value}))} onBlur={()=>void configureMomentumSurvival({consecutive_threshold_hits:Number(momentumSurvivalConfig.consecutive_threshold_hits)})} style={field}/>
          </label>
        </div>
        <span style={{...muted,paddingLeft:26}}>Markov evaluation starts after the selected minimum observations are collected. Normal exit requires the selected number of consecutive fresh observations at or above the threshold. Hazardous Entry remains immediate and unchanged; critical Markov exit remains at 90%.</span>
        {pluginMessage&&<span style={{fontSize:12,color:"#93c5fd"}}>{pluginMessage}</span>}
        <span style={{fontSize:11,color:"#fbbf24"}}>The three exit modules are independently configurable. Live exchange execution and market-data integration must pass separate validation before enabling them.</span>
        <div style={{display:"grid",gap:7,borderTop:"1px solid #374151",paddingTop:10}}>
          <b>Trade research ledger</b>
          <label style={{display:"flex",gap:8,alignItems:"center",fontSize:13}}>
            <input type="checkbox" checked={recordLedgerThisRun} disabled={!!status?.running||busy} onChange={e=>setRecordLedgerThisRun(e.target.checked)}/>
            <b>Record ledger for this run</b>
          </label>
          <span style={muted}>Tick this before START to record only that run. It resets automatically after STOP and is off by default for the next run.</span>
          <button style={btn} onClick={()=>void refreshLedgerRuns()}>REFRESH RECORDED RUNS</button>
          <select value={selectedLedgerRun} onChange={e=>setSelectedLedgerRun(e.target.value)} style={field}>
            <option value="">Latest / all available records</option>
            {ledgerRuns.map(run=><option key={run.run_id} value={run.run_id}>{new Date(run.started_at_ms).toLocaleString()} · {run.status}</option>)}
          </select>
          <span style={muted}>Download captured tick-by-tick observations and trade-close records. The ledger is observational only and never closes a position.</span>
          <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
            <button style={{...btn,background:"#166534",border:"1px solid #15803d"}} onClick={()=>void downloadIndependentLedger("csv")}>DOWNLOAD CSV</button>
            <button style={{...btn,background:"#1d4ed8",border:"1px solid #2563eb"}} onClick={()=>void downloadIndependentLedger("xlsx")}>DOWNLOAD EXCEL</button>
          </div>
          {ledgerDownloadMessage&&<span style={{fontSize:12,color:"#86efac"}}>{ledgerDownloadMessage}</span>}
        </div>
      </div>
      <div style={{display:"grid",gap:8,border:"1px solid #374151",borderRadius:10,padding:11,background:"#0b1220"}}>
        <b>Execution engine selector</b>
        <span style={muted}>Select one engine. The selection controls new entries; open positions keep their existing exchange-side protection and exit management.</span>
        <label style={{display:"flex",alignItems:"center",gap:9,padding:9,borderRadius:8,border:"1px solid "+(strategyId==="FIVE_EQUATION"?"#2563eb":"#374151"),background:strategyId==="FIVE_EQUATION"?"#172c49":"transparent",cursor:"pointer"}}>
          <input type="checkbox" checked={strategyId==="FIVE_EQUATION"} disabled={busy||!base||!controlToken} onChange={()=>void changeStrategy("FIVE_EQUATION")} />
          <span><b>PyTorch Engine (Five-Equation)</b><small style={{display:"block",...muted}}>Five-Equation directional decision engine</small></span>
        </label>
        <label style={{display:"flex",alignItems:"center",gap:9,padding:9,borderRadius:8,border:"1px solid "+(strategyId==="INDEPENDENT_FLOW"?"#2563eb":"#374151"),background:strategyId==="INDEPENDENT_FLOW"?"#172c49":"transparent",cursor:"pointer"}}>
          <input type="checkbox" checked={strategyId==="INDEPENDENT_FLOW"} disabled={busy||!base||!controlToken} onChange={()=>void changeStrategy("INDEPENDENT_FLOW")} />
          <span><b>Independent Flow Engine</b><small style={{display:"block",...muted}}>Order-flow direction and execution strategy</small></span>
        </label>
        <div style={{fontSize:12,color:"#93c5fd"}}>Selected: {strategyId==="FIVE_EQUATION"?"PyTorch Engine (Five-Equation)":"Independent Flow Engine"} · Changes apply to new entries only.</div>
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:9}}>
        <label style={{...muted,display:"grid",gap:5}}>Margin per trade (USDT)
          <input type="number" min="1" step="1" value={margin} onChange={e=>setMargin(e.target.value)} style={field} disabled={status?.running}/>
        </label>
        <label style={{...muted,display:"grid",gap:5}}>Leverage
          <select value={leverage} onChange={e=>setLeverage(e.target.value)} style={field} disabled={status?.running}>{[1,2,3,5,10,15,20].map(n=><option key={n} value={n}>{n}×</option>)}</select>
        </label>
      </div>
      <div style={{...muted,display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}>
        <span>Notional per entry</span><b style={{color:"#e5e7eb"}}>{(Number(margin||0)*Number(leverage||0)).toLocaleString(undefined,{maximumFractionDigits:2})} USDT</b>
      </div>
      <button onClick={toggle} disabled={busy||!base||!controlToken||(!status?.running&&symbols.length===0)||(!status?.running&&flowControl?.halted)} style={{padding:15,borderRadius:10,border:0,background:status?.running?"#991b1b":"#15803d",color:"#fff",fontWeight:900,fontSize:16}}>
        {busy?"PLEASE WAIT…":status?.running?"STOP ENGINE":"START ENGINE"}
      </button>
      <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}>
        <span style={{fontWeight:800,color:status?.running?"#4ade80":"#fbbf24"}}>{status?.running?"ENGINE RUNNING":"ENGINE STOPPED"}</span>
        <span style={muted}>BINANCE FUTURES DEMO · ONE-WAY MODE</span>
      </div>
      {error&&<div style={{color:"#fca5a5",fontSize:13}}>{error}</div>}
      {status?.last_error&&<div style={{color:"#fbbf24",fontSize:12}}>Engine issue: {status.last_error}</div>}
      <div style={muted}>Momentum exits are automatic: adaptive target extension, reversal exit and trailing-profit exit. A verified exchange-side emergency stop protects each position. One open position per pair; other pairs may trade simultaneously.</div>
    </section>
    <section style={{...card,display:"grid",gap:9}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <b>Flow engine metrics</b><span style={muted}>Persisted events · India time</span>
      </div>
      <div style={{display:"flex",gap:7,flexWrap:"wrap"}}>
        {[[ "Today",1 ],[ "7 days",7 ],[ "30 days",30 ]].map(([label,n])=><button key={label} style={btn} onClick={()=>setPreset(n)}>{label}</button>)}
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <label style={muted}>From<input type="date" value={startDate} max={endDate} onChange={e=>setStartDate(e.target.value)} style={field}/></label>
        <label style={muted}>To<input type="date" value={endDate} min={startDate} max={today} onChange={e=>setEndDate(e.target.value)} style={field}/></label>
      </div>
      <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
        <button style={{...btn,background:"#166534",border:"1px solid #15803d",flex:1}} onClick={downloadExcel} disabled={reportDownloadBusy||!base||!controlToken||!startDate||!endDate||endDate<startDate}>
          {reportDownloadBusy?"PREPARING EXCEL…":"DOWNLOAD BINANCE DEMO EXCEL"}
        </button>
        <button style={btn} onClick={refreshReport} disabled={reportBusy}>REFRESH</button>
      </div>
      {reportDownloadMessage&&<div style={{color:"#86efac",fontSize:13}}>{reportDownloadMessage}</div>}
      <div style={muted}>Excel includes account-wide Binance Futures Demo fills (manual and Flow), orders, fees, funding and P&L for the selected India-time date range.</div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Identified opportunities</div><b style={{fontSize:22}}>{report?.identified??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Engine entries filled</div><b style={{fontSize:22}}>{report?.taken??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Confirmed closes</div><b style={{fontSize:22}}>{report?.closed??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Active now</div><b style={{fontSize:22}}>{report?.active??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Skipped · reason recorded</div><b style={{fontSize:22}}>{report?.skipped??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Rejected · reason recorded</div><b style={{fontSize:22}}>{report?.rejected??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Missing execution-event links</div><b style={{fontSize:22,color:Number(report?.execution_event_gaps||0)>0?"#fca5a5":"#86efac"}}>{report?.execution_event_gaps??"--"}</b></div>
      </div>
      <div style={muted}>{reportBusy?"Refreshing selected date range…":report?.persistence_status==="AVAILABLE"?"Entries and closes counted from the position ledger; opportunity outcomes counted from persisted events.":"Metrics unavailable; values are not being replaced with zero."}</div>
      <div style={muted}>Identified, skipped, and rejected counts come from opportunity events. Filled entries and confirmed closes come from the durable position ledger. Missing execution-event links highlights positions whose legacy EXECUTED event is absent; it does not remove those fills from the entry count. Active now counts Flow-owned open positions; manual Binance positions are excluded.</div>
      {Array.isArray(report?.exit_reason_breakdown)&&<div style={{display:"grid",gap:7}}>
        <b style={{fontSize:13}}>Closed-position exit reasons</b>
        {report.exit_reason_breakdown.length===0?<span style={muted}>No closed Flow positions in this date range.</span>:report.exit_reason_breakdown.map(item=><div key={item.exit_reason} style={{display:"flex",justifyContent:"space-between",gap:8,background:"#0b1220",padding:9,borderRadius:8}}>
          <span style={{fontSize:13}}>{item.exit_reason}</span>
          <b style={{fontSize:13}}>{item.count} · {Number(item.percentage||0).toFixed(1)}%</b>
        </div>)}
      </div>}
      {Array.isArray(report?.outcomes)&&report.outcomes.length>0&&<div style={{display:"grid",gap:6}}>
        <b style={{fontSize:13}}>Recent skipped / rejected opportunities</b>
        {report.outcomes.slice(0,10).map(item=><div key={item.event_id} style={{background:"#0b1220",padding:9,borderRadius:8,display:"grid",gap:3}}>
          <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}>
            <b style={{fontSize:13}}>{item.symbol} · {item.side}</b>
            <b style={{fontSize:12,color:item.event_type==="REJECTED"?"#fca5a5":"#fbbf24"}}>{item.event_type}</b>
          </div>
          <span style={{...muted,color:"#d1d5db"}}>{item.metadata?.outcome_reason||"Reason not recorded"}</span>
          <span style={muted}>{item.occurred_at?new Date(item.occurred_at).toLocaleString("en-IN",{timeZone:"Asia/Kolkata"}):""}</span>
        </div>)}
      </div>}
      {error&&<div style={{color:"#fca5a5",fontSize:13}}>{error}</div>}
    </section>
    <section style={{...card,display:"grid",gap:9}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8}}>
        <b>Market watch</b><select value={selected} onChange={e=>setSelected(e.target.value)} style={{...field,width:"auto",maxWidth:"55%"}}>{symbols.map(s=><option key={s} value={s}>{s}</option>)}</select>
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Signal</div><b style={{fontSize:18,color:selectedState?.signal==="BUY"?"#4ade80":selectedState?.signal==="SELL"?"#f87171":"#fbbf24"}}>{selectedState?.signal||"WAITING"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Feed</div><b style={{fontSize:16,color:selectedState?.feed_status==="CONNECTED"?"#4ade80":"#fbbf24"}}>{selectedState?.feed_status||"STARTING"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Aggressive delta</div><b>{Number(selectedState?.delta_usdt||0).toFixed(2)} USDT</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Top 10 imbalance</div><b>{selectedState?.top10_imbalance_pct==null?"--":Number(selectedState.top10_imbalance_pct).toFixed(2)+"%"}</b></div>
      </div>
      <div style={muted}>{selectedState?.reason||"Waiting for synchronized market data."}</div>
      {selectedState?.exit_status && <div style={{...muted,display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8,marginTop:4}}>
        <span>Exit manager: <b style={{color:"#4ade80"}}>{selectedState.exit_status}</b></span>
        <span>Momentum: <b>{selectedState.momentum_strength==null?"--":(Number(selectedState.momentum_strength)*100).toFixed(0)+"%"}</b></span>
        <span>Dynamic target: <b>{selectedState.dynamic_target_price==null?"Extending / calculating":Number(selectedState.dynamic_target_price).toPrecision(7)}</b></span>
        <span>Trailing: <b>{selectedState.trailing_armed?"ARMED":"WAITING"}</b></span>
        <span>Exchange stop: <b style={{color:selectedState.protective_stop_verified?"#4ade80":"#fbbf24"}}>{selectedState.protective_stop_verified?"VERIFIED":"VERIFYING"}</b></span>
        <span>Protection state: <b>{selectedState.protection_status||"CHECKING"}</b></span>
        <span>Stop trigger: <b>{selectedState.protective_stop_price==null?"--":Number(selectedState.protective_stop_price).toPrecision(7)}</b></span>
      </div>}
    </section>
    <section style={{...card,display:"grid",gap:8}}>
      <b>All watched pairs</b>
      {symbols.map(s=>{const x=symbolStates.find(v=>v.symbol===s)||{};const open=activePositions.find(p=>p.symbol===s);return <button key={s} onClick={()=>setSelected(s)} style={{textAlign:"left",display:"grid",gridTemplateColumns:"1fr auto",gap:6,alignItems:"center",padding:9,borderRadius:8,border:"1px solid #263244",background:selected===s?"#172c49":"#0b1220",color:"#fff"}}>
        <span><b>{s}</b><small style={{display:"block",...muted}}>{x.reason||x.feed_status||"Starting feed"}</small></span>
        <span style={{textAlign:"right"}}><b style={{color:x.signal==="BUY"?"#4ade80":x.signal==="SELL"?"#f87171":"#fbbf24"}}>{open?open.side+" OPEN":x.signal||"WAIT"}</b><small style={{display:"block",...muted}}>{x.feed_status||"STARTING"}</small></span>
      </button>;})}
    </section>
    <section style={{...card,display:"grid",gap:8}}>
      <div style={{display:"flex",justifyContent:"space-between"}}><b>Open Demo positions</b><b>{activePositions.length}</b></div>
      {activePositions.length===0?<span style={muted}>No open positions detected on watched pairs.</span>:activePositions.map(p=><div key={p.symbol} style={{display:"flex",justifyContent:"space-between",padding:"8px 0",borderTop:"1px solid #263244"}}><b>{p.symbol}</b><span style={{color:p.side==="BUY"?"#4ade80":"#f87171"}}>{p.side} · {p.quantity}</span></div>)}
    </section>
    <OrderFlowMonitor apiBase={apiBase} symbolOverride={selected}/>
  </div>;
}
