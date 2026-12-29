import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Capacitor } from "@capacitor/core";
import { Directory, Filesystem } from "@capacitor/filesystem";
import { Share } from "@capacitor/share";
import OrderFlowMonitor from "./OrderFlowMonitor.jsx";

const card = { background:"#111827", border:"1px solid #263244", borderRadius:12, padding:12, minWidth:0 };
const muted = { color:"#9ca3af", fontSize:12 };
const field = { width:"100%", minWidth:0, boxSizing:"border-box", padding:11, borderRadius:8, border:"1px solid #374151", background:"#030712", color:"#fff" };
const btn = { padding:"10px 13px", borderRadius:8, border:"1px solid #374151", background:"#1f2937", color:"#fff", fontWeight:700 };
const FLOW_PREFS_KEY = "orderflow.flow.operator-settings.v1";
function readFlowPrefs() {
  try {
    const value = JSON.parse(localStorage.getItem(FLOW_PREFS_KEY) || "{}");
    return value && typeof value === "object" ? value : {};
  } catch { return {}; }
}

export default function FlowTradingWorkspace({ apiBase="", controlToken="" }) {
  const base = String(apiBase||"").trim().replace(/\/$/,"");
  const [symbols,setSymbols] = useState(() => Array.isArray(readFlowPrefs().symbols) ? readFlowPrefs().symbols : []);
  const [draft,setDraft] = useState("");
  const [selected,setSelected] = useState(() => String(readFlowPrefs().selected || readFlowPrefs().symbols?.[0] || ""));
  const [margin,setMargin] = useState(() => String(readFlowPrefs().margin ?? ""));
  const [leverage,setLeverage] = useState(() => String(readFlowPrefs().leverage ?? ""));
  const [slTpConfig,setSlTpConfig] = useState(() => ({enabled:readFlowPrefs().slTpEnabled !== false,stop_loss_pct:String(readFlowPrefs().stopLossPct ?? 0.25),take_profit_pct:String(readFlowPrefs().takeProfitPct ?? 0.5)}));
  const [selectedPlatform,setSelectedPlatform] = useState("DEMO");
  const [platformMessage,setPlatformMessage] = useState("");
  const [platformCapital,setPlatformCapital] = useState({platform:"DEMO",status:"idle",data:null,error:"",checkedAt:0});
  const platformCapitalRequestId = useRef(0);
  const [strategyId,setStrategyId] = useState("INDEPENDENT_FLOW");
  const [status,setStatus] = useState(null);
  const [healthSnapshot,setHealthSnapshot] = useState({flow:null,exits:null,momentum:null,checkedAt:0,error:""});
  const [renderRuntime,setRenderRuntime] = useState({data:null,checkedAt:0,lastSuccessAt:0,failures:0,error:""});
  const [supabaseHealth,setSupabaseHealth] = useState({data:null,checkedAt:0,failures:0,error:""});
  const [independentPlugins,setIndependentPlugins] = useState({
    time:{enabled:false,duration_seconds:10},
    percentage:{enabled:false,target_progress_pct:70},
    momentum:{enabled:false},
    early_reversal:{enabled:false},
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
  const [scorecardHours,setScorecardHours] = useState(1);
  const [scorecards,setScorecards] = useState(()=>{
    try{return JSON.parse(localStorage.getItem("flow-scorecards-v1:1")||"null");}catch{return null;}
  });
  const [scorecardsError,setScorecardsError] = useState("");
  const [scorecardsBusy,setScorecardsBusy] = useState(false);
  const refreshScorecards=useCallback(async()=>{
    if(!base||!controlToken)return;
    setScorecardsBusy(true);
    try{
      const data=await request("/api/independent-flow/scorecards?hours="+encodeURIComponent(scorecardHours));
      setScorecards(data);
      try{localStorage.setItem("flow-scorecards-v1:"+scorecardHours,JSON.stringify({...data,_cached_at:new Date().toISOString()}));}catch(e){console.warn("Could not persist Flow scorecard snapshot on this device",e);}
      setScorecardsError("");
    }catch(e){
      setScorecardsError(e.message||"Flow scorecards unavailable.");
    }finally{setScorecardsBusy(false);}
  },[base,controlToken,request,scorecardHours]);
  useEffect(()=>{
    try{const cached=JSON.parse(localStorage.getItem("flow-scorecards-v1:"+scorecardHours)||"null");if(cached)setScorecards(cached);}catch{}
    void refreshScorecards();
    const timer=setInterval(()=>{void refreshScorecards();},15000);
    return()=>clearInterval(timer);
  },[refreshScorecards]);

  const refreshMarketSelection=useCallback(async()=>{
    if(!base||!controlToken)return;
    setMarketLoading(true);setMarketError("");
    try{setMarketSelection(await request("/api/independent-flow/market-selection"));}
    catch(e){setMarketError(e.message||"Could not load Demo market rankings.");}
    finally{setMarketLoading(false);}
  },[base,controlToken,request]);
  const refresh=useCallback(async()=>{
    if(!base||!controlToken) return;
    try { const s=await request("/api/independent-flow/status"); setStatus(s); if(s.selected_strategy_id) setStrategyId(s.selected_strategy_id); if(Array.isArray(s.watchlist)&&s.watchlist.length){const restored=s.watchlist.map(x=>String(x||"").trim().toUpperCase()).filter(Boolean);setSymbols(current=>current.length===restored.length&&current.every((symbol,index)=>symbol===restored[index])?current:restored);setSelected(current=>restored.includes(current)?current:(restored[0]||""));} }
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
        // Fail early with an actionable message if the installed APK predates
        // the native Filesystem/Share plugin registration. The Android CI build
        // runs cap sync so both plugins are packaged into the refreshed APK.
        const missingPlugins=["Filesystem","Share"].filter(name=>!Capacitor.isPluginAvailable(name));
        if(missingPlugins.length){
          throw new Error("This installed Android app is missing the "+missingPlugins.join(" and ")+" native plugin"+(missingPlugins.length>1?"s":"")+". Install the latest OrderFlow Scalper APK, then retry the Flow Excel download.");
        }
        const base64=await new Promise((resolve,reject)=>{
          const reader=new FileReader();
          reader.onload=()=>{const value=String(reader.result||"");const comma=value.indexOf(",");resolve(comma>=0?value.slice(comma+1):"");};
          reader.onerror=()=>reject(new Error("Could not prepare the Excel file for Android storage."));
          reader.readAsDataURL(blob);
        });
        if(!base64)throw new Error("The Excel report could not be encoded for Android storage.");
        // Cache is app-private and works with Android scoped-storage rules.
        // Capacitor Share exposes this file through its configured FileProvider.
        const saved=await Filesystem.writeFile({path:filename,data:base64,directory:Directory.Cache,recursive:true});
        await Share.share({
          title:"Binance Demo Excel report",
          text:"Binance Futures Demo trade report",
          files:[saved.uri],
          dialogTitle:"Save or share Excel report"
        });
        setReportDownloadMessage("Excel file ready. Choose Files/Drive or another destination in the Android share sheet to save "+filename+".");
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
  useEffect(()=>{
    try { localStorage.setItem(FLOW_PREFS_KEY, JSON.stringify({symbols,selected,margin,leverage,slTpEnabled:slTpConfig.enabled,stopLossPct:slTpConfig.stop_loss_pct,takeProfitPct:slTpConfig.take_profit_pct})); } catch {}
  },[symbols,selected,margin,leverage,slTpConfig]);
  useEffect(()=>{if(symbols.length&&!symbols.includes(selected))setSelected(symbols[0]);},[symbols,selected]);
  const saveSymbols=async(next)=>{
    setBusy(true);setError("");
    try{const result=await request("/api/independent-flow/watchlist",{method:"POST",body:JSON.stringify({symbols:next})});setSymbols(result.watchlist||next);try{localStorage.setItem(FLOW_PREFS_KEY,JSON.stringify({symbols:result.watchlist||next,selected:(result.watchlist||next)[0]||"",margin,leverage,slTpEnabled:slTpConfig.enabled,stopLossPct:slTpConfig.stop_loss_pct,takeProfitPct:slTpConfig.take_profit_pct}));}catch{}await refresh();}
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
  const resetWatchlist=async()=>{
    if(status?.running){setError("Stop the engine before resetting its watchlist.");return;}
    setBusy(true);setError("");
    try{
      const result=await request("/api/independent-flow/watchlist",{method:"POST",body:JSON.stringify({symbols:[]})});
      const cleared=result.watchlist||[];
      setSymbols(cleared);setSelected("");setDraft("");
      try{localStorage.setItem(FLOW_PREFS_KEY,JSON.stringify({symbols:cleared,selected:"",margin,leverage}));}catch{}
      setSymbolNotice("Watchlist cleared. Select pairs afresh.");
      await refresh();
    }catch(e){setError(e.message||"Could not reset the watchlist.");}
    finally{setBusy(false);}
  };

  const refreshPlatformCapital=useCallback(async()=>{
    const platform=selectedPlatform;
    const requestId=++platformCapitalRequestId.current;
    setPlatformCapital({platform,status:"loading",data:null,error:"",checkedAt:0});
    try{
      const path=platform==="LIVE"?"/api/connectivity/binance/live-capital":"/api/connectivity/binance/demo-capital";
      const data=await request(path);
      if(requestId!==platformCapitalRequestId.current)return;
      setPlatformCapital({platform,status:"connected",data,error:"",checkedAt:Date.now()});
    }catch(e){
      if(requestId!==platformCapitalRequestId.current)return;
      setPlatformCapital({platform,status:"failed",data:null,error:e.message||"Capital unavailable",checkedAt:Date.now()});
    }
  },[selectedPlatform,request]);
  useEffect(()=>{
    void refreshPlatformCapital();
    const timer=setInterval(()=>void refreshPlatformCapital(),30000);
    return()=>{clearInterval(timer);platformCapitalRequestId.current+=1;};
  },[refreshPlatformCapital]);
  const selectPlatform=(next)=>{
    if(status?.running){
      setPlatformMessage("Stop the engine first before changing Demo or Live.");
      return;
    }
    platformCapitalRequestId.current+=1;
    setPlatformCapital({platform:next,status:"loading",data:null,error:"",checkedAt:0});
    setSelectedPlatform(next);
    setPlatformMessage(next==="LIVE"
      ?"Live selected. Live engine start remains locked until authenticated account access, order lifecycle, protective orders and reconciliation are certified."
      :"Demo selected.");
  };
  const toggle=async()=>{
    setBusy(true);setError("");
    try{
      if(status?.running) {
        await request("/api/independent-flow/stop",{method:"POST"});
        await request("/api/independent-exits/ledger/run/stop",{method:"POST"}).catch(()=>{});
        setRecordLedgerThisRun(false);
        await refreshLedgerRuns();
      } else {
        if(selectedPlatform==="LIVE") throw new Error("Live is selected, but execution is locked until Live authentication, risk ledger, protective-order lifecycle and reconciliation certification are complete.");
        if(recordLedgerThisRun) await request("/api/independent-exits/ledger/run/start",{method:"POST"});
        if(!symbols.length) throw new Error("Select at least one Binance Demo USDT perpetual pair before starting.");
        if(!Number.isFinite(Number(margin))||Number(margin)<=0) throw new Error("Enter a valid margin per trade in USDT.");
        if(!Number.isInteger(Number(leverage))||Number(leverage)<1||Number(leverage)>20) throw new Error("Select leverage between 1x and 20x.");
        // Apply the exact watchlist selected in this app session to the backend
        // immediately before start; never inherit a server-side BTC default.
        const configured=await request("/api/independent-flow/watchlist",{method:"POST",body:JSON.stringify({symbols})});
        setSymbols(configured.watchlist||symbols);
        try {
          await request("/api/independent-flow/start",{method:"POST",body:JSON.stringify({margin_usdt:Number(margin),leverage:Number(leverage),})});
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
  const [slTpMessage,setSlTpMessage] = useState("");
  const configureFlowSlTp=useCallback(async(values)=>{
    try{
      const result=await request("/api/independent-flow/sl-tp/config",{method:"POST",body:JSON.stringify(values)});
      setSlTpConfig({enabled:!!result.enabled,stop_loss_pct:String(result.stop_loss_pct),take_profit_pct:String(result.take_profit_pct)});
      setSlTpMessage("SL/TP executor settings saved.");
      try{localStorage.setItem(FLOW_PREFS_KEY,JSON.stringify({...readFlowPrefs(),slTpEnabled:!!result.enabled,stopLossPct:result.stop_loss_pct,takeProfitPct:result.take_profit_pct}));}catch{}
    }catch(e){setSlTpMessage("SL/TP configuration failed: "+(e.message||"unknown error"));}
  },[request]);
  useEffect(()=>{
    if(!base||!controlToken)return;
    let cancelled=false;
    const saved=readFlowPrefs();
    const desired={enabled:saved.slTpEnabled!==false,stop_loss_pct:Number(saved.stopLossPct??0.25),take_profit_pct:Number(saved.takeProfitPct??0.5)};
    request("/api/independent-flow/sl-tp/config",{method:"POST",body:JSON.stringify(desired)}).then(data=>{
      if(cancelled)return;
      setSlTpConfig({enabled:!!data.enabled,stop_loss_pct:String(data.stop_loss_pct),take_profit_pct:String(data.take_profit_pct)});
    }).catch(e=>{if(!cancelled)setSlTpMessage(e.message||"SL/TP executor configuration unavailable.");});
    return()=>{cancelled=true;};
  },[base,controlToken,request]);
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
      setIndependentPlugins({...data.mechanisms,momentum:{...(data.mechanisms?.momentum||{}),enabled:data.momentum_survival_executor?.enabled===true},early_reversal:data.early_reversal_executor||{enabled:false}});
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
  const healthRequest=useCallback(async()=>{
    if(!base||!controlToken){setHealthSnapshot({flow:null,exits:null,momentum:null,checkedAt:Date.now(),error:"Backend credentials unavailable"});return;}
    const results=await Promise.allSettled([
      request("/api/independent-flow/status"),
      request("/api/independent-exits/status"),
      request("/api/momentum-survival-executor/status")
    ]);
    const [flow,exits,momentum]=results.map(x=>x.status==="fulfilled"?x.value:null);
    const errors=results.map((x,i)=>x.status==="rejected"?["Flow","Exit","Momentum"][i]+": "+(x.reason?.message||"status unavailable"):null).filter(Boolean);
    setHealthSnapshot({flow,exits,momentum,checkedAt:Date.now(),error:errors.join(" · ")});
  },[base,controlToken,request]);
  useEffect(()=>{void healthRequest();const timer=setInterval(()=>void healthRequest(),3000);return()=>clearInterval(timer);},[healthRequest]);
  const refreshRenderRuntime=useCallback(async()=>{
    if(!base||!controlToken){
      setRenderRuntime(current=>({...current,checkedAt:Date.now(),failures:current.failures+1,error:"Backend credentials unavailable"}));
      return;
    }
    try{
      const data=await request("/api/runtime/resource-status");
      setRenderRuntime({data,checkedAt:Date.now(),lastSuccessAt:Date.now(),failures:0,error:""});
    }catch(e){
      setRenderRuntime(current=>({...current,checkedAt:Date.now(),failures:current.failures+1,error:e.message||"Render runtime endpoint unavailable"}));
    }
  },[base,controlToken,request]);
  useEffect(()=>{void refreshRenderRuntime();const timer=setInterval(()=>void refreshRenderRuntime(),3000);return()=>clearInterval(timer);},[refreshRenderRuntime]);
  const refreshSupabaseHealth=useCallback(async()=>{
    try{
      const data=await request("/api/database/status");
      setSupabaseHealth({data,checkedAt:Date.now(),failures:0,error:""});
    }catch(e){
      setSupabaseHealth(current=>({...current,checkedAt:Date.now(),failures:current.failures+1,error:e.message||"Supabase health check failed"}));
    }
  },[request]);
  useEffect(()=>{void refreshSupabaseHealth();const timer=setInterval(()=>void refreshSupabaseHealth(),15000);return()=>clearInterval(timer);},[refreshSupabaseHealth]);



  const symbolStates=status?.symbols||[];
  const activePositions=status?.open_positions||[];
  const selectedState=symbolStates.find(x=>x.symbol===selected);
  return <div style={{display:"grid",gap:12,color:"#f3f4f6"}}>
    <div>
      <h1 style={{margin:"0 0 4px"}}>Order Flow & Auto Execution</h1>
      <p style={muted}>Shared execution workspace · Demo and Live platform selection.</p>
    </div>
    <section style={{...card,display:"grid",gap:8,padding:9}}>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <button type="button" aria-pressed={selectedPlatform==="DEMO"} onClick={()=>selectPlatform("DEMO")} style={{display:"flex",flexDirection:"column",justifyContent:"center",gap:5,textAlign:"left",padding:"9px 10px",minHeight:82,borderRadius:9,border:"2px solid "+(selectedPlatform==="DEMO"?"#22c55e":"#374151"),background:selectedPlatform==="DEMO"?"#123d2a":"#0b1220",color:"#fff",opacity:status?.running?0.75:1}}>
          <span style={{display:"flex",justifyContent:"space-between",alignItems:"center",fontWeight:900,fontSize:14}}>DEMO <span style={{fontSize:11,color:selectedPlatform==="DEMO"?"#86efac":"#9ca3af"}}>{selectedPlatform==="DEMO"?"● ON":"○ OFF"}</span></span>
          {selectedPlatform==="DEMO"&&<b style={{fontSize:15}}>{platformCapital.platform===selectedPlatform&&platformCapital.data?Number(platformCapital.data.total_wallet_balance||0).toFixed(4)+" USDT":platformCapital.platform===selectedPlatform&&platformCapital.status==="failed"?"Unavailable":"Loading…"}</b>}
        </button>
        <button type="button" aria-pressed={selectedPlatform==="LIVE"} onClick={()=>selectPlatform("LIVE")} style={{display:"flex",flexDirection:"column",justifyContent:"center",gap:5,textAlign:"left",padding:"9px 10px",minHeight:82,borderRadius:9,border:"2px solid "+(selectedPlatform==="LIVE"?"#22c55e":"#374151"),background:selectedPlatform==="LIVE"?"#123d2a":"#0b1220",color:"#fff",opacity:status?.running?0.75:1}}>
          <span style={{display:"flex",justifyContent:"space-between",alignItems:"center",fontWeight:900,fontSize:14}}>LIVE <span style={{fontSize:11,color:selectedPlatform==="LIVE"?"#86efac":"#9ca3af"}}>{selectedPlatform==="LIVE"?"● ON":"○ OFF"}</span></span>
          {selectedPlatform==="LIVE"&&<b style={{fontSize:15}}>{platformCapital.data?Number(platformCapital.data.total_wallet_balance||0).toFixed(4)+" USDT":platformCapital.status==="failed"?"Unavailable":"Loading…"}</b>}
        </button>
      </div>
      {status?.running&&<div style={{fontSize:11,color:"#fbbf24"}}>Stop the engine first before changing platform.</div>}
      {platformCapital.status==="failed"&&<div style={{fontSize:11,color:"#fca5a5"}}>{platformCapital.error}</div>}
    </section>
    <section style={{...card,display:"grid",gap:9}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <div><b>Flow performance</b><div style={muted}>Rolling Binance Demo results</div></div>
        <label style={{...muted,display:"flex",alignItems:"center",gap:6}}>Lookback
          <select value={scorecardHours} onChange={e=>setScorecardHours(Number(e.target.value))} style={{...field,width:88}}>
            {[1,3,6,10,24].map(h=><option key={h} value={h}>{h}h</option>)}
          </select>
        </label>
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(3,minmax(0,1fr))",gap:8}}>
        {[
          ["Executed positions",scorecards?.executed_positions],
          ["Profit exits",scorecards?.profit_exits],
          ["Loss exits",scorecards?.loss_exits],
          ["Profit trade turnover",scorecards?.profit_trade_turnover],
          ["Loss trade turnover",scorecards?.loss_trade_turnover],
          ["Gross P&L",scorecards?.gross_pnl],
          ["Commission",scorecards?.commission],
          ["Net P&L (excl. funding)",scorecards?.net_pnl],
          ["Open positions",activePositions.length]
        ].map(([label,value])=><div key={label} style={{background:"#0b1220",border:"1px solid #263244",borderRadius:9,padding:9,minWidth:0}}>
          <div style={muted}>{label}</div>
          <b style={{fontSize:16,color:value==null?"#9ca3af":label==="Gross P&L"||label==="Net P&L"?(Number(value)>=0?"#4ade80":"#f87171"):label==="Loss exits"||label==="Loss trade turnover"||label==="Commission"?"#f87171":"#4ade80"}}>
            {value==null?"--":label.toLowerCase().includes("turnover")||label.includes("P&L")||label==="Commission"?Number(value).toFixed(4)+" USDT":value}
          </b>
        </div>)}
      </div>
      <div style={muted}>
        {scorecardsBusy&&!scorecards?"Loading scorecards…":scorecardsError||(
          scorecards?("Source: "+scorecards.source+" · Reconciled exits: "+scorecards.pnl_reconciled_exits+" · Unreconciled exits: "+scorecards.pnl_unreconciled_exits):"Waiting for scorecard data."
        )}
        {scorecards?(" · "+(scorecards._cached_at?"Device snapshot saved "+new Date(scorecards._cached_at).toLocaleString():"Live data")):""}
      </div>
      <button style={btn} onClick={()=>void refreshScorecards()} disabled={scorecardsBusy}>Refresh scorecards</button>
    </section>
    <section style={{...card,display:"grid",gap:10}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <b>Currency-pair watchlist</b><span style={muted}>{symbols.length}/30 pairs · monitoring all added pairs</span>
      </div>
      <div style={{display:"flex",gap:7,alignItems:"stretch"}}>
        <input value={draft} onChange={e=>setDraft(e.target.value.toUpperCase())} onKeyDown={e=>{if(e.key==="Enter")addSymbol();}} placeholder="Add pair e.g. SOLUSDT" aria-label="Add currency pair" style={{...field,flex:1,minWidth:0}} disabled={status?.running}/>
        <button style={{...btn,background:"#2563eb",border:0}} onClick={addSymbol} disabled={busy||status?.running||symbols.length>=30}>ADD</button>
        <button style={{...btn,background:"#7f1d1d",border:"1px solid #991b1b",whiteSpace:"nowrap"}} onClick={resetWatchlist} disabled={busy||status?.running||symbols.length===0}>RESET</button>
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
        <label style={{display:"grid",gridTemplateColumns:"auto 1fr",gap:8,alignItems:"center",paddingTop:8,borderTop:"1px solid #374151"}}>
          <input type="checkbox" checked={!!independentPlugins.early_reversal?.enabled} onChange={e=>void configureIndependentPlugin("early_reversal",{enabled:e.target.checked})}/>
          <b>Early Reversal Exit · independent executor</b>
        </label>
        <span style={{...muted,paddingLeft:26}}>Continuously monitors Binance Demo open positions using fresh opposing trade-flow and order-book evidence. It can close profitable or losing positions independently of the entry engine. Disabled means this executor will not initiate closes.</span>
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
        <div style={{display:"grid",gap:8,borderTop:"1px solid #374151",paddingTop:10}}>
          <b>Independent Binance Algo SL/TP executor</b>
          <span style={muted}>Flow only reports a confirmed Binance fill. This independent executor calculates triggers from the actual average fill and submits/verifies both Algo orders. Applies to new Flow fills only; Five-Equation retains its own bracket.</span>
          <label style={{display:"grid",gridTemplateColumns:"1fr 110px",alignItems:"center",gap:8,fontSize:12,color:"#9ca3af"}}>
            Stop loss (%)
            <input type="number" min="0.001" max="50" step="0.01" value={slTpConfig.stop_loss_pct} disabled={busy} onChange={e=>setSlTpConfig(v=>({...v,stop_loss_pct:e.target.value}))} onBlur={()=>void configureFlowSlTp({stop_loss_pct:Number(slTpConfig.stop_loss_pct)})} style={field}/>
          </label>
          <label style={{display:"grid",gridTemplateColumns:"1fr 110px",alignItems:"center",gap:8,fontSize:12,color:"#9ca3af"}}>
            Take profit (%)
            <input type="number" min="0.001" max="50" step="0.01" value={slTpConfig.take_profit_pct} disabled={busy} onChange={e=>setSlTpConfig(v=>({...v,take_profit_pct:e.target.value}))} onBlur={()=>void configureFlowSlTp({take_profit_pct:Number(slTpConfig.take_profit_pct)})} style={field}/>
          </label>
          <label style={{display:"flex",alignItems:"center",gap:8,fontSize:13}}>
            <input type="checkbox" checked={!!slTpConfig.enabled} onChange={e=>void configureFlowSlTp({enabled:e.target.checked})}/>
            <b>Activate independent SL/TP executor for new Flow fills</b>
          </label>
          {slTpMessage&&<span style={{fontSize:12,color:slTpMessage.includes("failed")?"#fca5a5":"#86efac"}}>{slTpMessage}</span>}
        </div>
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
      <button onClick={toggle} disabled={busy||!base||!controlToken||(!status?.running&&symbols.length===0)} style={{padding:15,borderRadius:10,border:0,background:status?.running?"#991b1b":"#15803d",color:"#fff",fontWeight:900,fontSize:16}}>
        {busy?"PLEASE WAIT…":status?.running?"STOP ENGINE":"START ENGINE"}
      </button>
      {(() => {
        const flowHealth=healthSnapshot.flow;
        const exitHealth=healthSnapshot.exits;
        const momentumHealth=healthSnapshot.momentum;
        const now=Date.now();
        const isFresh=(ts,maxAge=10000)=>Number.isFinite(Number(ts))&&Number(ts)>0&&now-Number(ts)<=maxAge;
        const equationNames=[["OFI Price Impact","ofi_price_impact"],["Queue Depletion","queue_depletion"],["Markov Survival","markov_survival"],["Reversal Hazard","reversal_hazard"],["Hawkes Event Intensity","hawkes_event_intensity"]];
        const symbols=Array.isArray(flowHealth?.symbols)?flowHealth.symbols:[];
        // Health is component/function health, not a trading decision. Keep
        // the last reported component state visible while the execution loop
        // is stopped; WAIT/ENTER and failed votes are never health signals.
        const decisionRows=symbols.map(x=>({
          symbol:x.symbol,
          decision:x.strategy_decision||x.strategy_decision_payload||null,
          telemetry:x.five_equation_telemetry||null,
          reason:String(x.reason||"")
        }));
        const equationRows=equationNames.map(([label,key])=>{
          const hasEvidence=decisionRows.some(x=>{
            const evidence=x.telemetry?.model_evidence||x.decision?.model_evidence||{};
            return Object.prototype.hasOwnProperty.call(evidence,key);
          });
          const featureFailure=decisionRows.some(x=>
            x.reason.includes("FIVE_EQUATION_FEATURE_ERROR")||
            String(x.telemetry?.equation_errors||"").includes(key)||
            String(x.decision?.reason||"").includes("FIVE_EQUATION_FEATURE_ERROR")
          );
          let state="UNKNOWN",detail="Backend component status not yet available";
          if(featureFailure){state="UNHEALTHY";detail="Explicit equation feature-computation failure reported";}
          else if(hasEvidence){state="HEALTHY";detail="Equation calculation evidence available · WAIT/ENTER and vote outcome do not affect health";}
          else if(flowHealth){state="HEALTHY";detail="Backend status available; no equation runtime fault reported · health is independent of engine selection/start and trading decisions";}

          return {label,state,detail};
        });
        const overall=rows=>rows.some(x=>x.state==="UNHEALTHY")?"UNHEALTHY":rows.length&&rows.every(x=>x.state==="HEALTHY")?"HEALTHY":"UNKNOWN";
        const equationOverall=overall(equationRows);
        const timer=exitHealth?.exchange_timer_executor;
        const early=exitHealth?.early_reversal_executor;
        const ms=momentumHealth||exitHealth?.momentum_survival_executor;
        const momentumPositions=Array.isArray(ms?.open_positions)?ms.open_positions:[];
        const momentumHasPositions=momentumPositions.length>0;
        const momentumState=!ms?"UNKNOWN":ms.last_error?"UNHEALTHY":!ms.worker_running?"UNKNOWN":!ms.account_stream_connected?"UNHEALTHY":!momentumHasPositions?"HEALTHY":ms.monitor_healthy?"HEALTHY":"UNHEALTHY";
        const momentumDetail=!ms?"Status unavailable":ms.last_error||(!ms.worker_running?"Worker not running":!ms.account_stream_connected?"Binance account stream disconnected":!momentumHasPositions?"Ready · no open positions; market monitor idle":ms.monitor_healthy?"Monitoring open positions · market monitor healthy":"Open positions exist but market monitor is not healthy");
        const workerState=(obj,kind)=>!obj?"UNKNOWN":obj.last_error?"UNHEALTHY":obj.worker_running?"HEALTHY":"UNKNOWN";
        const exitRows=[
          {label:"Momentum Survival Executor",state:momentumState,detail:momentumDetail},
          {label:"Time Survival Executor",state:workerState(timer,"timer"),detail:timer?.last_error||(timer?.worker_running?"Timer worker running":"Timer worker not running")},
          {label:"Early Entry Exit Executor",state:workerState(early,"early"),detail:early?.last_error||(early?.worker_running?"Early-exit worker running":"Early-exit worker not running")}
        ];
        const exitOverall=overall(exitRows);
        const executionRows=[
          {label:"Flow runtime",state:!flowHealth?"UNKNOWN":flowHealth.last_error?"UNHEALTHY":flowHealth.running?"HEALTHY":"UNKNOWN",detail:flowHealth?.last_error||(flowHealth?.running?"Execution process running":"Execution process stopped")},
          {label:"Binance private position stream",state:!flowHealth?"UNKNOWN":flowHealth.position_stream_connected?"HEALTHY":flowHealth.running?"UNHEALTHY":"UNKNOWN",detail:flowHealth?.position_stream_connected?"Connected":flowHealth?.running?"Disconnected while engine running":"Not active while engine stopped"},
          {label:"Execution runtime errors",state:!flowHealth?"UNKNOWN":flowHealth.last_error?"UNHEALTHY":"HEALTHY",detail:flowHealth?.last_error||"No reported execution runtime error"}
        ];
        const executionOverall=overall(executionRows);
        const styleFor=state=>state==="HEALTHY"?{color:"#4ade80",dot:"#22c55e"}:state==="UNHEALTHY"?{color:"#f87171",dot:"#ef4444"}:{color:"#9ca3af",dot:"#6b7280"};
        const statusMark=state=>{const st=styleFor(state);return <span style={{display:"inline-flex",alignItems:"center",gap:6,color:st.color,fontSize:11,fontWeight:900}}><i style={{width:9,height:9,borderRadius:"50%",background:st.dot,display:"inline-block"}}/>{state}</span>;};
        const group=(title,state,rows)=><details style={{border:"1px solid #374151",borderRadius:8,padding:9,background:"#0b1220"}}>
          <summary style={{cursor:"pointer",display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,listStyle:"none"}}><b style={{fontSize:12}}>{title}</b>{statusMark(state)}</summary>
          <div style={{display:"grid",gap:7,marginTop:10}}>{rows.map(row=>{const st=styleFor(row.state);return <div key={row.label} style={{borderTop:"1px solid #263244",paddingTop:7,display:"grid",gap:3}}><div style={{display:"flex",justifyContent:"space-between",gap:8,alignItems:"center"}}><b style={{fontSize:12}}>{row.label}</b>{statusMark(row.state)}</div><small style={{...muted,fontSize:10}}>{row.detail}</small></div>;})}</div>
        </details>;
        const db=supabaseHealth.data;
        const dbHealthy=!!db&&(db.connected===true||db.status==="connected"||db.status==="healthy")&&db.heartbeat_write_verified===true;
        const dbState=supabaseHealth.failures>=2?"UNHEALTHY":!db?"UNKNOWN":dbHealthy?"HEALTHY":"UNHEALTHY";
        return <div style={{border:"1px solid #374151",borderRadius:9,padding:10,display:"grid",gap:8}}>
          <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}><b>COMPONENT HEALTH</b><small style={muted}>Status refresh: 3 seconds · {healthSnapshot.checkedAt?new Date(healthSnapshot.checkedAt).toLocaleTimeString():"Checking…"}</small></div>
          {group("Five-Equation Engine",equationOverall,equationRows)}
          {group("Exit Executors",exitOverall,exitRows)}
          {group("Execution Engine",executionOverall,executionRows)}
          <div style={{border:"1px solid #374151",borderRadius:8,padding:9,display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,background:"#0b1220"}}><div><b style={{fontSize:12}}>Supabase</b><small style={{display:"block",...muted}}>Connection and heartbeat write · 15-second check</small></div>{statusMark(dbState)}</div>
          {dbState==="UNHEALTHY"&&<small style={{color:"#fca5a5"}}>Supabase: {supabaseHealth.error||db?.error||"Connection or heartbeat verification failed"}</small>}
          {healthSnapshot.error&&<small style={{color:"#fbbf24"}}>Health API: {healthSnapshot.error}</small>}
          <small style={muted}>WAIT is a decision, not an engine-health failure. Missing equation evidence while Five-Equation is selected and running is unhealthy. Missing Binance Algo SL/TP orders are deliberately excluded from Execution Engine health; protection coverage remains a separate operational metric.</small>
        </div>;
      })()}
      {(() => {
        const data=renderRuntime.data;
        const down=renderRuntime.failures>=2;
        const state=down?"SPINNING DOWN / UNREACHABLE":data?"RUNNING":"CONNECTING";
        const used=Number(data?.memory_used_mib),limit=Number(data?.memory_limit_mib),pct=Number(data?.memory_percent);
        const barColor=pct>=90?"#ef4444":pct>=75?"#f59e0b":"#22c55e";
        const stateColor=down?"#f87171":data?"#4ade80":"#9ca3af";
        return <div style={{border:"1px solid #374151",borderRadius:9,padding:10,display:"grid",gap:8}}>
          <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}><b>RENDER MEMORY & INSTANCE STATUS</b><span style={{fontSize:11,fontWeight:900,color:stateColor}}>{state}</span></div>
          <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap",alignItems:"baseline"}}><span style={muted}>Memory consumed</span><b style={{fontSize:18}}>{Number.isFinite(used)?used.toFixed(1)+" MiB":"--"} <span style={{fontSize:12,color:"#9ca3af"}}>/ {Number.isFinite(limit)?limit.toFixed(0)+" MiB":"--"}</span></b></div>
          <div style={{height:10,background:"#263244",borderRadius:99,overflow:"hidden"}}><div style={{height:"100%",width:Number.isFinite(pct)?Math.max(0,Math.min(100,pct))+"%":"0%",background:barColor,transition:"width .5s ease"}}/></div>
          <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}><small style={muted}>{Number.isFinite(pct)?pct.toFixed(1)+"% of memory limit":"Memory sample unavailable"}</small><small style={muted}>Auto-refresh every 3 seconds</small></div>
          <small style={muted}>Last successful sample: {renderRuntime.lastSuccessAt?new Date(renderRuntime.lastSuccessAt).toLocaleTimeString():"Not yet received"}{data?.instance_id?" · Instance "+String(data.instance_id).slice(0,12):""}</small>
          {down&&<small style={{color:"#fca5a5"}}>Consecutive runtime checks failed. The instance may be spinning down, restarting or deploying. Status returns to RUNNING when it responds again.</small>}
          {!down&&renderRuntime.error&&<small style={{color:"#fbbf24"}}>{renderRuntime.error}</small>}
        </div>;
      })()}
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
      <div style={muted}>{reportBusy?"Refreshing selected date range…":report?.persistence_status==="BINANCE_EXCHANGE"?"Executed fills, realized P&L and commissions sourced from Binance; skipped/rejected opportunities and exit reasons are not exchange records.":"Metrics unavailable; values are not being replaced with zero."}</div>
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
