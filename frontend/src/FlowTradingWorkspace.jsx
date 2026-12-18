import { useCallback, useEffect, useMemo, useState } from "react";
import OrderFlowMonitor from "./OrderFlowMonitor.jsx";

const card = { background:"#111827", border:"1px solid #263244", borderRadius:12, padding:12, minWidth:0 };
const muted = { color:"#9ca3af", fontSize:12 };
const field = { width:"100%", minWidth:0, boxSizing:"border-box", padding:11, borderRadius:8, border:"1px solid #374151", background:"#030712", color:"#fff" };
const btn = { padding:"10px 13px", borderRadius:8, border:"1px solid #374151", background:"#1f2937", color:"#fff", fontWeight:700 };

export default function FlowTradingWorkspace({ apiBase="", controlToken="" }) {
  const base = String(apiBase||"").trim().replace(/\/$/,"");
  const [symbols,setSymbols] = useState(["BTCUSDT"]);
  const [draft,setDraft] = useState("ETHUSDT");
  const [selected,setSelected] = useState("BTCUSDT");
  const [margin,setMargin] = useState("10");
  const [leverage,setLeverage] = useState("5");
  const [status,setStatus] = useState(null);
  const [error,setError] = useState("");
  const [busy,setBusy] = useState(false);
  const today = new Intl.DateTimeFormat("en-CA",{timeZone:"Asia/Kolkata"}).format(new Date());
  const [startDate,setStartDate] = useState(today);
  const [endDate,setEndDate] = useState(today);
  const [report,setReport] = useState(null);
  const [reportBusy,setReportBusy] = useState(false);
  const headers = useMemo(()=>({"Content-Type":"application/json","X-Control-Token":controlToken}),[controlToken]);
  const request = useCallback(async(path,options={})=>{
    if(!base) throw new Error("Backend API URL is not configured.");
    const response=await fetch(base+path,{...options,headers:{...headers,...(options.headers||{})}});
    const body=await response.json().catch(()=>({}));
    if(!response.ok) throw new Error(body.detail||"Flow engine request failed ("+response.status+")");
    return body;
  },[base,headers]);
  const refresh=useCallback(async()=>{
    if(!base||!controlToken) return;
    try { const s=await request("/api/independent-flow/status"); setStatus(s); }
    catch(e){setError(e.message);}
  },[base,controlToken,request]);
  useEffect(()=>{void refresh();const t=setInterval(refresh,status?.running?1000:5000);return()=>clearInterval(t);},[refresh,status?.running]);
  const refreshReport=useCallback(async()=>{
    if(!base||!controlToken||!startDate||!endDate)return;
    setReportBusy(true);
    try{const q=new URLSearchParams({start_date:startDate,end_date:endDate,output:"json"});const data=await request("/api/independent-flow/report?"+q.toString());setReport(data);}
    catch(e){setError(e.message);}
    finally{setReportBusy(false);}
  },[base,controlToken,startDate,endDate,request]);
  useEffect(()=>{void refreshReport();},[refreshReport]);
  const downloadReport=async()=>{
    if(!base||!controlToken)return;
    setReportBusy(true);setError("");
    try{
      const q=new URLSearchParams({start_date:startDate,end_date:endDate,output:"xlsx"});
      const response=await fetch(base+"/api/independent-flow/report?"+q.toString(),{headers:{"X-Control-Token":controlToken}});
      if(!response.ok){const body=await response.json().catch(()=>({}));throw new Error(body.detail||"Report download failed.");}
      const blob=await response.blob();const url=URL.createObjectURL(blob);const a=document.createElement("a");a.href=url;a.download="binance_demo_trades_"+startDate+"_to_"+endDate+".xlsx";document.body.appendChild(a);a.click();a.remove();URL.revokeObjectURL(url);
    }catch(e){setError(e.message);}finally{setReportBusy(false);}
  };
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
    if(symbols.length>=10){setError("Maximum 10 pairs in this watchlist.");return;}
    void saveSymbols([...symbols,s]);setSelected(s);setDraft("");
  };
  const removeSymbol=(s)=>{if(status?.running){setError("Stop the engine before changing its watchlist.");return;}void saveSymbols(symbols.filter(x=>x!==s));};
  const toggle=async()=>{
    setBusy(true);setError("");
    try{
      if(status?.running) await request("/api/independent-flow/stop",{method:"POST"});
      else await request("/api/independent-flow/start",{method:"POST",body:JSON.stringify({margin_usdt:Number(margin),leverage:Number(leverage)})});
      await refresh();
    }catch(e){setError(e.message);}finally{setBusy(false);}
  };
  const symbolStates=status?.symbols||[];
  const activePositions=status?.open_positions||[];
  const selectedState=symbolStates.find(x=>x.symbol===selected);
  return <div style={{display:"grid",gap:12,color:"#f3f4f6"}}>
    <div>
      <h1 style={{margin:"0 0 4px"}}>Order Flow & Auto Execution</h1>
      <p style={muted}>Independent V1 Demo engine · separate from the nine-layer decision engine.</p>
    </div>
    <section style={{...card,display:"grid",gap:10}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}>
        <b>Currency-pair watchlist</b><span style={muted}>{symbols.length}/10 pairs · monitoring all added pairs</span>
      </div>
      <div style={{display:"flex",gap:7}}>
        <input value={draft} onChange={e=>setDraft(e.target.value.toUpperCase())} onKeyDown={e=>{if(e.key==="Enter")addSymbol();}} placeholder="Add pair e.g. SOLUSDT" aria-label="Add currency pair" style={{...field,flex:1}} disabled={status?.running}/>
        <button style={{...btn,background:"#2563eb",border:0}} onClick={addSymbol} disabled={busy||status?.running||symbols.length>=10}>ADD</button>
      </div>
      <div style={{display:"flex",gap:7,flexWrap:"wrap"}}>
        {symbols.map(s=><div key={s} style={{display:"flex",alignItems:"center",gap:5,border:"1px solid "+(selected===s?"#3b82f6":"#374151"),background:selected===s?"#172c49":"#0b1220",borderRadius:8,padding:"6px 8px"}}>
          <button onClick={()=>setSelected(s)} style={{background:"transparent",border:0,color:"#fff",fontWeight:800,padding:2}}>{s}</button>
          {!status?.running&&<button aria-label={"Remove "+s} onClick={()=>removeSymbol(s)} style={{background:"transparent",border:0,color:"#f87171",fontWeight:900}}>×</button>}
        </div>)}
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
      <div style={{display:"flex",justifyContent:"space-between",gap:8,flexWrap:"wrap"}}>
        <span style={{fontWeight:800,color:status?.running?"#4ade80":"#fbbf24"}}>{status?.running?"ENGINE RUNNING":"ENGINE STOPPED"}</span>
        <span style={muted}>BINANCE FUTURES DEMO · ONE-WAY MODE</span>
      </div>
      {error&&<div style={{color:"#fca5a5",fontSize:13}}>{error}</div>}
      {status?.last_error&&<div style={{color:"#fbbf24",fontSize:12}}>Engine issue: {status.last_error}</div>}
      <div style={muted}>Momentum exits are automatic: adaptive target extension, reversal exit and trailing-profit exit. A verified exchange-side emergency stop protects each position. One open position per pair; other pairs may trade simultaneously.</div>
    </section>
    <section style={{...card,display:"grid",gap:9}}>
      <div style={{display:"flex",justifyContent:"space-between",alignItems:"center",gap:8,flexWrap:"wrap"}}><b>Trade activity & report</b><span style={muted}>Binance Futures Demo · IST</span></div>
      <div style={{display:"flex",gap:7,flexWrap:"wrap"}}>
        {[["Today",1],["7 days",7],["30 days",30]].map(([label,n])=><button key={label} style={btn} onClick={()=>setPreset(n)}>{label}</button>)}
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <label style={muted}>From<input type="date" value={startDate} max={endDate} onChange={e=>setStartDate(e.target.value)} style={field}/></label>
        <label style={muted}>To<input type="date" value={endDate} min={startDate} max={today} onChange={e=>setEndDate(e.target.value)} style={field}/></label>
      </div>
      <div style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:8}}>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Executed fills</div><b style={{fontSize:22}}>{report?.summary?.executions??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Open positions now</div><b style={{fontSize:22}}>{report?.summary?.open_positions??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Profitable realised fills</div><b style={{fontSize:22}}>{report?.summary?.profitable_closing_fills??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Losing realised fills</div><b style={{fontSize:22}}>{report?.summary?.losing_closing_fills??"--"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Gross realised P&L</div><b style={{fontSize:18}}>{report?.summary?.gross_realized_pnl==null?"--":Number(report.summary.gross_realized_pnl).toFixed(4)+" USDT"}</b></div>
        <div style={{background:"#0b1220",padding:10,borderRadius:8}}><div style={muted}>Net after fees/funding</div><b style={{fontSize:18,color:Number(report?.summary?.net_after_costs)>=0?"#4ade80":"#f87171"}}>{report?.summary?.net_after_costs==null?"--":Number(report.summary.net_after_costs).toFixed(4)+" USDT"}</b></div>
      </div>
      <button onClick={downloadReport} disabled={reportBusy||!startDate||!endDate} style={{...btn,background:"#2563eb",border:0,padding:13}}>{reportBusy?"PREPARING…":"⬇ DOWNLOAD EXCEL REPORT"}</button>
      <div style={muted}>Report includes Flow and manual orders with a Trade Source column. Symbols queried: {(report?.summary?.symbols_queried||[]).join(", ")||"waiting for report"}.</div>
      <div style={muted}>Execution rows are individual fills, not completed position counts. Profit/loss counts reflect fills with realised P&L. Historical opportunities identified but not executed remain dependent on event persistence.</div>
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
