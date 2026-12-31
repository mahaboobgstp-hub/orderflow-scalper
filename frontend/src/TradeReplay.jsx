import { useEffect, useMemo, useRef, useState } from "react";
import { Capacitor } from "@capacitor/core";
import { Directory, Filesystem } from "@capacitor/filesystem";
import { Share } from "@capacitor/share";
import * as XLSX from "xlsx";

const fmt = (v, d=6) => v !== null && v !== undefined && Number.isFinite(Number(v)) ? Number(v).toFixed(d) : "--";
const stamp = v => v ? new Date(v).toLocaleString() : "--";
const pct = v => v !== null && v !== undefined && Number.isFinite(Number(v)) ? Number(v).toFixed(3)+"%" : "--";
const volatilitySnapshotRows = points => {
  const windows = [0.25, 0.5, 1, 3, 5, 10, 15];
  const sorted = (points || []).filter(p => Number.isFinite(Number(p.time)) && Number.isFinite(Number(p.price)))
    .map(p => ({ time: Number(p.time), price: Number(p.price) })).sort((a,b) => a.time-b.time);
  const rows = [["Window (s)","Window End Time (ms)","Window Start Time (ms)","Observed Duration (s)","First Price","Last Price","Low","High","Range (%)","Net Move (%)","Direction","Samples"]];
  for (let i=0; i<sorted.length; i++) {
    const end=sorted[i];
    for (const seconds of windows) {
      const startMs=end.time-seconds*1000;
      const slice=sorted.filter(p=>p.time>=startMs && p.time<=end.time);
      if (slice.length<2) continue;
      const first=slice[0], last=slice[slice.length-1];
      const low=Math.min(...slice.map(p=>p.price)), high=Math.max(...slice.map(p=>p.price));
      const rangePct=first.price ? (high-low)/first.price*100 : null;
      const netPct=first.price ? (last.price-first.price)/first.price*100 : null;
      const direction=netPct>0 ? "UP" : netPct<0 ? "DOWN" : "FLAT";
      rows.push([seconds,end.time,first.time,(last.time-first.time)/1000,first.price,last.price,low,high,rangePct,netPct,direction,slice.length]);
    }
  }
  return rows;
};
const makeUniqueExcelFilename = requested => {
  const base=String(requested||"orderflow-export").replace(/\\.xls(x)?$/i,"").replace(/[^a-zA-Z0-9_-]+/g,"-");
  const d=new Date();
  const pad=n=>String(n).padStart(2,"0");
  const stamp=d.getFullYear()+pad(d.getMonth()+1)+pad(d.getDate())+"-"+pad(d.getHours())+pad(d.getMinutes())+pad(d.getSeconds())+"-"+String(d.getMilliseconds()).padStart(3,"0");
  return base+"-"+stamp+".xlsx";
};
const downloadExcelXlsx = async (requestedFilename, sheets) => {
  try {
    const workbook=XLSX.utils.book_new();
    for(const sheet of sheets||[]){
      const worksheet=XLSX.utils.aoa_to_sheet(sheet.rows||[]);
      XLSX.utils.book_append_sheet(workbook,worksheet,String(sheet.name||"Sheet").slice(0,31));
    }
    const bytes=XLSX.write(workbook,{bookType:"xlsx",type:"array",compression:true});
    const blob=new Blob([bytes],{type:"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"});
    if(!blob.size) throw new Error("The Excel export is empty.");
    const filename=makeUniqueExcelFilename(requestedFilename);
    if(Capacitor.isNativePlatform()){
      const missingPlugins=["Filesystem","Share"].filter(name=>!Capacitor.isPluginAvailable(name));
      if(missingPlugins.length) throw new Error("This Android app is missing the "+missingPlugins.join(" and ")+" native download plugin. The updated RemoteShell APK must include these plugins.");
      const base64=await new Promise((resolve,reject)=>{
        const reader=new FileReader();
        reader.onload=()=>{const value=String(reader.result||"");const comma=value.indexOf(",");resolve(comma>=0?value.slice(comma+1):"");};
        reader.onerror=()=>reject(new Error("Could not prepare the Excel file for Android storage."));
        reader.readAsDataURL(blob);
      });
      if(!base64) throw new Error("The Excel file could not be encoded for Android storage.");
      const saved=await Filesystem.writeFile({path:filename,data:base64,directory:Directory.Cache,recursive:true});
      await Share.share({title:"OrderFlow Excel export",text:"Trade research Excel workbook",files:[saved.uri],dialogTitle:"Save or share Excel workbook"});
      return;
    }
    const url=URL.createObjectURL(blob),link=document.createElement("a");
    link.href=url;link.download=filename;link.style.display="none";
    document.body.appendChild(link);link.click();link.remove();
    window.setTimeout(()=>URL.revokeObjectURL(url),60000);
  } catch(error) {
    console.error("Trade Replay Excel download failed",error);
    window.alert(error?.message||"Excel download failed.");
  }
};


export default function TradeReplay({api, initialEntryOrderId, onOpenDecision}) {
  const [trades,setTrades]=useState([]);
  const [activeTrade,setActiveTrade]=useState(null);
  const [chart,setChart]=useState(null);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const [windowHours,setWindowHours]=useState(initialEntryOrderId?"72":"24");
  const [symbol,setSymbol]=useState("");
  const [zoom,setZoom]=useState(1);
  const [landscape,setLandscape]=useState(false);
  const [extended,setExtended]=useState(false);
  const [pan,setPan]=useState({x:0,y:0});
  const gesture=useRef({distance:0,panX:0,panY:0});
  const chartViewport=useRef(null);
  const openedInitialEntry=useRef(null);

  const tradesRequestInFlight = useRef(false);
  const loadedQueryKey = useRef("");
  const tradeKey = t => String(t?.id || [t?.symbol,t?.entry_order_id,t?.exit_order_id,t?.exit_time].join(":"));
  async function loadTrades({silent=false}={}) {
    const queryKey=String(windowHours)+"|"+String(symbol||"").trim().toUpperCase();
    if(tradesRequestInFlight.current) return;
    // Background updates only poll the currently loaded filter. Changing a
    // filter never silently replaces the user's visible history.
    if(silent && loadedQueryKey.current!==queryKey) return;
    tradesRequestInFlight.current=true;
    if(!silent){setBusy(true);setError("");}
    try {
      const end=Date.now(), start=end-Number(windowHours)*3600000;
      const q=new URLSearchParams({start_ms:String(start),end_ms:String(end)});
      if(symbol.trim()) q.set("symbol",symbol.trim().toUpperCase());
      const data=await api("/api/trade-replay/trades?"+q.toString());
      const incoming=(data.trades||[]).map(t=>({...t,_rowKey:tradeKey(t)}));
      if(silent){
        setTrades(previous=>{
          const byKey=new Map();
          for(const trade of incoming) byKey.set(tradeKey(trade),{...trade,_rowKey:tradeKey(trade)});
          for(const trade of previous) if(!byKey.has(tradeKey(trade))) byKey.set(tradeKey(trade),trade);
          return [...byKey.values()].sort((a,b)=>Number(b.exit_time||0)-Number(a.exit_time||0));
        });
      } else {
        setTrades(incoming);
      }
      loadedQueryKey.current=queryKey;
    } catch(e) {
      if(!silent) setError(e?.message||"Trade history unavailable");
    } finally {
      tradesRequestInFlight.current=false;
      if(!silent) setBusy(false);
    }
  }
  async function openReplay(t) {
    setActiveTrade(t); setChart(null); setError(""); setZoom(1); setPan({x:0,y:0}); setLandscape(false); setBusy(true);
    try {
      const q=new URLSearchParams({symbol:t.symbol,exit_time:String(t.exit_time),
        exit_price:String(t.exit_price),side:t.side});
      if(t.entry_time) q.set("entry_time",String(t.entry_time));
      if(t.entry_price) q.set("entry_price",String(t.entry_price));
      if(t.entry_order_id) q.set("entry_order_id",String(t.entry_order_id));
      if(t.exit_order_id) q.set("exit_order_id",String(t.exit_order_id));
      q.set("extended",String(extended));
      setChart(await api("/api/trade-replay/chart?"+q.toString()));
    } catch(e) {setError(e?.message||"Price replay unavailable");}
    finally {setBusy(false);}
  }
  function closeReplay(){setActiveTrade(null);setChart(null);setError("");}
  useEffect(()=>{void loadTrades();},[]);\n  useEffect(()=>{const timer=window.setInterval(()=>{void loadTrades({silent:true});},30000);return()=>window.clearInterval(timer);},[windowHours,symbol]);
  useEffect(()=>{
    if(!initialEntryOrderId || !trades.length || openedInitialEntry.current===initialEntryOrderId)return;
    const match=trades.find(t=>String(t.entry_order_id||"")===String(initialEntryOrderId));
    openedInitialEntry.current=initialEntryOrderId;
    if(match)void openReplay(match);
    else setError("The exact Binance entry order was not found in the currently loaded Trade Replay window. Refresh or widen the history window; no approximate trade was selected.");
  },[trades,initialEntryOrderId]);
  useEffect(()=>{
    if(!activeTrade)return;
    const onKey=e=>{if(e.key==="Escape")closeReplay();};
    window.addEventListener("keydown",onKey);
    return ()=>window.removeEventListener("keydown",onKey);
  },[activeTrade]);
  useEffect(()=>{if(!activeTrade)return;const q=new URLSearchParams({symbol:activeTrade.symbol,exit_time:String(activeTrade.exit_time),exit_price:String(activeTrade.exit_price),side:activeTrade.side,extended:String(extended)});if(activeTrade.entry_time)q.set('entry_time',String(activeTrade.entry_time));if(activeTrade.entry_price)q.set('entry_price',String(activeTrade.entry_price));if(activeTrade.entry_order_id)q.set('entry_order_id',String(activeTrade.entry_order_id));if(activeTrade.exit_order_id)q.set('exit_order_id',String(activeTrade.exit_order_id));let cancelled=false;setBusy(true);api('/api/trade-replay/chart?'+q.toString()).then(data=>{if(!cancelled)setChart(data)}).catch(e=>{if(!cancelled)setError(e?.message||'Price replay unavailable')}).finally(()=>{if(!cancelled)setBusy(false)});return()=>{cancelled=true};},[extended]);
  async function toggleFullscreen(){const el=chartViewport.current;if(!el)return;try{if(!document.fullscreenElement){await el.requestFullscreen?.();await screen.orientation?.lock?.('landscape');setLandscape(true)}else{await document.exitFullscreen?.();screen.orientation?.unlock?.();setLandscape(false)}}catch{setLandscape(v=>!v)}}
  function handleTouchStart(e){if(e.touches.length===2){const a=e.touches[0],b=e.touches[1];gesture.current.distance=Math.hypot(a.clientX-b.clientX,a.clientY-b.clientY);gesture.current.panX=pan.x;gesture.current.panY=pan.y;gesture.current.midX=(a.clientX+b.clientX)/2;gesture.current.midY=(a.clientY+b.clientY)/2;}}
  function handleTouchMove(e){if(e.touches.length===2){e.preventDefault();const a=e.touches[0],b=e.touches[1],d=Math.hypot(a.clientX-b.clientX,a.clientY-b.clientY),mx=(a.clientX+b.clientX)/2,my=(a.clientY+b.clientY)/2;if(gesture.current.distance>0)setZoom(z=>Math.max(.75,Math.min(4,z*d/gesture.current.distance)));setPan({x:gesture.current.panX+mx-gesture.current.midX,y:gesture.current.panY+my-gesture.current.midY});gesture.current.distance=d;gesture.current.midX=mx;gesture.current.midY=my;}}
  const plot=useMemo(()=>{
    if(!chart?.points?.length)return null;
    const entryTime=Number(chart.entry_time)||null;
    const exitTime=Number(chart.exit_time)||null;
    const points=chart.points.filter(p=>Number.isFinite(Number(p.price))&&Number.isFinite(Number(p.time))
      &&(!entryTime||Number(p.time)>=entryTime)&&(!exitTime||Number(p.time)<=exitTime));
    if(!points.length)return null;
    const prices=points.map(p=>Number(p.price));
    if(chart.entry_price)prices.push(Number(chart.entry_price));
    if(chart.exit_price)prices.push(Number(chart.exit_price));
    (chart.protective_orders||[]).forEach(o=>{if(Number(o.price)>0)prices.push(Number(o.price));});
    const lo=Math.min(...prices),hi=Math.max(...prices),pad=Math.max((hi-lo)*.12,hi*.00015);
    const min=lo-pad,max=hi+pad,range=max-min||1;
    const first=chart.extended?Number(points[0].time):(entryTime||Number(points[0].time)),last=chart.extended?Number(points[points.length-1].time):(exitTime||Number(points[points.length-1].time));
    const duration=Math.max(1,last-first);
    const x=t=>92+((Number(t)-first)/duration)*770;
    const y=p=>24+(max-Number(p))/range*250;
    const yTicks=Array.from({length:5},(_,i)=>max-(range*i/4));
    const xTicks=Array.from({length:5},(_,i)=>first+(duration*i/4));
    const tp=(chart.protective_orders||[]).filter(o=>String(o.type).includes("TAKE_PROFIT")&&Number(o.price)>0);
    const sl=(chart.protective_orders||[]).filter(o=>String(o.type).includes("STOP")&&!String(o.type).includes("TAKE_PROFIT")&&Number(o.price)>0);
    const triggers=(chart.protective_orders||[]).filter(o=>Number(o.trigger_time)>0&&Number(o.price)>0);
    const reason=String(chart.exit_reason||"");
    const exitColor=reason==="TAKE_PROFIT"?"#36c98a":reason==="STOP_LOSS"?"#f16f7b":reason==="MOMENTUM_SURVIVAL_MARKET_EXIT"?"#f2c94c":reason==="PROTECTION_FAILURE_FALLBACK"?"#f6a04d":"#eab96d";
    return {poly:points.map(p=>x(p.time)+","+y(p.price)).join(" "),x,y,yTicks,xTicks,first,last,duration,
      entryY:chart.entry_price?y(chart.entry_price):null,exitY:y(chart.exit_price),exitColor,tp,sl,triggers};
  },[chart]);
  const markPlot=useMemo(()=>{
    const candles=chart?.mark_price_candles||[];
    if(!candles.length)return null;
    const lo=Math.min(...candles.map(k=>Number(k.low)));
    const hi=Math.max(...candles.map(k=>Number(k.high)));
    const pad=Math.max((hi-lo)*.12,hi*.0001);
    const min=lo-pad,max=hi+pad,range=max-min||1;
    const y=p=>18+(max-Number(p))/range*112;
    const x=i=>70+i*(740/Math.max(1,candles.length-1));
    return {candles,min,max,y,x};
  },[chart]);
  const elapsedMs=plot?Math.max(0,plot.last-(Number(chart.entry_time)||plot.first)):0;
  const formatElapsed=ms=>ms>=1000?(ms/1000).toFixed(2)+"s":Math.round(ms)+"ms";
  const formatClock=ms=>new Date(ms).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit",second:"2-digit"});
  const adverseEpisodes=useMemo(()=>{
    if(!chart?.points?.length||!chart.entry_price)return null;
    let count=0,adverse=false;
    for(const p of (chart.trade_points||chart.points)){const now=chart.side==="LONG"?p.price<chart.entry_price:p.price>chart.entry_price;
      if(now&&!adverse)count++; adverse=now;}
    return count;
  },[chart]);
  return <div className="page trade-replay-page">
    <div className="page-heading"><div><div className="eyebrow">BINANCE FUTURES DEMO · READ-ONLY ANALYSIS</div><h1>Trade Replay &amp; Charts</h1><p className="subtitle">Reconstruct closed trades from Binance fills and inspect price behaviour around entry and exit.</p></div><span className="status-chip paper">NO EXECUTION ACCESS</span></div>
    <section className="panel">
      <div className="panel-title"><h2>Trade history</h2><button className="btn primary" disabled={busy} onClick={loadTrades}>{busy?"Loading…":"Refresh history"}</button><button className="btn" disabled={!trades.length} onClick={()=>downloadExcelXlsx("orderflow-trade-history.xlsx",[{name:"Trade History",rows:[["Symbol","Side","Entry Price","Exit Price","Entry Time (ms)","Exit Time (ms)","Quantity","Realized PnL (USDT)","Entry Order ID","Exit Order ID","Entry Missing"],...trades.map(t=>[t.symbol,t.side,t.entry_price,t.exit_price,t.entry_time,t.exit_time,t.quantity,t.realized_pnl,t.entry_order_id,t.exit_order_id,t.entry_missing?"YES":"NO"])]}])}>Download history Excel</button></div>
      <div className="settings-grid">
        <label>History window<select value={windowHours} onChange={e=>setWindowHours(e.target.value)}><option value="6">Last 6 hours</option><option value="24">Last 24 hours</option><option value="72">Last 3 days</option><option value="168">Last 7 days</option></select></label>
        <label>Pair filter (optional)<input value={symbol} placeholder="e.g. BTCUSDT" onChange={e=>setSymbol(e.target.value.toUpperCase())}/></label>
      </div>
      {error&&!activeTrade&&<div className="notice warning">{error}</div>}
      <div className="table-wrap replay-table-wrap"><table className="data-table replay-table"><thead><tr><th>Pair</th><th>Side</th><th>Entry</th><th>Exit</th><th>Realized P&amp;L</th><th>Exit time</th><th>Replay</th><th>Decision</th></tr></thead><tbody>
      {trades.map(t=><tr key={t._rowKey}><td><b>{t.symbol}</b></td><td className={t.side==="LONG"?"positive":"negative"}>{t.side}</td><td>{t.entry_price?fmt(t.entry_price):"Entry unavailable"}</td><td>{fmt(t.exit_price)}</td><td className={Number(t.realized_pnl)>=0?"positive":"negative"}>{fmt(t.realized_pnl,4)} USDT</td><td>{stamp(t.exit_time)}</td><td><button className="link-button" onClick={()=>void openReplay(t)}>View chart</button></td><td>{t.decision_id?<button className="link-button" onClick={()=>onOpenDecision?.(t.decision_id)}>View decision</button>:<span className="subtle" title="No exact retained entry-order match">Not linked</span>}</td></tr>)}
      {!trades.length&&<tr><td colSpan="8">{busy?"Loading Binance fills…":"No realized closing fills found in this window."}</td></tr>}
      </tbody></table></div>
      <p className="subtle">Trade list is rebuilt from Binance user-trade history. No Supabase, database or persistent disk is used.</p>
    </section>
    {activeTrade&&<div className="replay-modal-backdrop" role="presentation" onMouseDown={e=>{if(e.target===e.currentTarget)closeReplay();}}>
      <section className={"replay-modal"+(landscape?" replay-modal-landscape":"")} role="dialog" aria-modal="true" aria-label="Trade price replay">
        <header className="replay-modal-header">
          <div><div className="eyebrow">BINANCE FUTURES DEMO · READ ONLY</div><h2>{activeTrade.symbol} · {activeTrade.side} replay</h2><p className="subtle">Exit {stamp(activeTrade.exit_time)} · P&amp;L {fmt(activeTrade.realized_pnl,4)} USDT</p></div>
          <div className="replay-modal-actions">
            <button className="btn" onClick={()=>setZoom(z=>Math.max(.75,Math.round((z-.25)*100)/100))} aria-label="Zoom out">−</button>
            <span className="replay-zoom-label">{Math.round(zoom*100)}%</span>
            <button className="btn" onClick={()=>setZoom(z=>Math.min(3,Math.round((z+.25)*100)/100))} aria-label="Zoom in">+</button>
            <label className="replay-extended-toggle"><input type="checkbox" checked={extended} onChange={e=>setExtended(e.target.checked)}/> Extended graph (±5 seconds)</label><button className="btn replay-fullscreen-btn" onClick={toggleFullscreen} aria-label="Full screen chart">⛶ Full screen</button><button className="btn" disabled={!chart} onClick={()=>downloadExcelXlsx(activeTrade.symbol+"-"+activeTrade.side+"-replay.xlsx",[{name:"Trade Summary",rows:[["Field","Value"],["Symbol",activeTrade.symbol],["Side",activeTrade.side],["Entry Price",chart?.entry_price],["Exit Price",chart?.exit_price],["Entry Time (ms)",chart?.entry_time],["Exit Time (ms)",chart?.exit_time],["Quantity",activeTrade.quantity],["Realized PnL (USDT)",activeTrade.realized_pnl],["Max Adverse (%)",chart?.max_adverse_pct],["Max Favourable (%)",chart?.max_favorable_pct],["Aggregate Trade Samples",chart?.sample_count],["Replay Truncated",chart?.truncated?"YES":"NO"],["Sample Source",chart?.sample_source],["Exit Reason",chart?.exit_reason_label],["Exit Reason Detail",chart?.exit_reason_detail],["Exit Reason Verified",chart?.exit_reason_verified?"YES":"NO"]]},{name:"Price Observations",rows:[["Time (ms)","Price","Quantity"],...(chart?.trade_points||chart?.points||[]).map(p=>[p.time,p.price,p.quantity])]},{name:"Mark Price 1m",rows:[["Open Time (ms)","Open","High","Low","Close","Close Time (ms)"],...(chart?.mark_price_candles||[]).map(k=>[k.open_time,k.open,k.high,k.low,k.close,k.close_time])]},{name:"Contract 1m",rows:[["Open Time (ms)","Open","High","Low","Close","Close Time (ms)"],...(chart?.contract_price_candles||[]).map(k=>[k.open_time,k.open,k.high,k.low,k.close,k.close_time])]},{name:"Protective Orders",rows:[["Type","Price","Trigger Time (ms)","Status","Client Algo ID"],...(chart?.protective_orders||[]).map(o=>[o.type,o.price,o.trigger_time,o.status,o.clientAlgoId||o.client_algo_id])]},{name:"Volatility Snapshots",rows:volatilitySnapshotRows(chart?.trade_points||chart?.points||[])}])}>Download replay Excel</button>
            {activeTrade.decision_id&&<button className="btn" onClick={()=>onOpenDecision?.(activeTrade.decision_id)}>Open decision snapshot</button>}<button className="btn primary" onClick={closeReplay}>Close ✕</button>
          </div>
        </header>
        {error?<div className="notice warning">{error}</div>:busy||!chart?<div className="empty-state">Loading Binance price observations…</div>:!plot?<div className="empty-state">No exchange price observations were returned for this trade.</div>:<>
          <div className="replay-legend"><span className="entry">CONTRACT / AGG TRADE</span><span className="exit">EXIT FILL</span><span className="tp">TAKE PROFIT</span><span className="sl">STOP LOSS</span><span className="mark">MARK PRICE TRIGGER EVENT</span></div>
          {!chart.entry_available&&<div className="notice warning">Entry fill could not be reconstructed. Excursion metrics are unavailable.</div>}
          <div className="notice info">The blue line is Binance aggregate-trade (contract) price. Mark Price is supplied separately as 1-minute OHLC context; it is not interpolated into a synthetic tick-by-tick line.</div>
          <div className="replay-price-levels" style={{display:"grid",gridTemplateColumns:"repeat(2,minmax(0,1fr))",gap:"10px",margin:"12px 0"}}>
            <div className="stat-card"><small>Entry price</small><strong>{fmt(chart.entry_price)}</strong></div>
            <div className="stat-card"><small>Take profit price</small><strong className="positive">{fmt(plot.tp[0]?.price)}</strong></div>
            <div className="stat-card"><small>Stop loss price</small><strong className="negative">{fmt(plot.sl[0]?.price)}</strong></div>
            <div className="stat-card"><small>Exit price</small><strong style={{color:plot.exitColor}}>{fmt(chart.exit_price)}</strong></div>
          </div>
          <div className="replay-chart-viewport replay-main-viewport" ref={chartViewport} onTouchStart={handleTouchStart} onTouchMove={handleTouchMove} onTouchEnd={()=>{gesture.current.distance=0;}}><div className="replay-chart-zoom" style={{transform:"translate("+pan.x+"px,"+pan.y+"px) scale("+zoom+")",transformOrigin:"center center"}}>
            <svg viewBox="0 0 900 360" role="img" aria-label="Trade price replay with time and price axes, entry, exit, take profit and stop loss levels" preserveAspectRatio="none">
              {plot.yTicks.map((v,i)=><g key={"yt"+i}><line x1="88" x2="870" y1={plot.y(v)} y2={plot.y(v)} stroke="#52647c" opacity=".28"/><text x="80" y={plot.y(v)+4} textAnchor="end" fill="#9aabc1" fontSize="11">{fmt(v,6)}</text></g>)}
              <line x1="88" x2="88" y1="20" y2="282" stroke="#71839b" opacity=".65"/><line x1="88" x2="870" y1="282" y2="282" stroke="#71839b" opacity=".65"/>
              {plot.xTicks.map((v,i)=><g key={"xt"+i}><line x1={plot.x(v)} x2={plot.x(v)} y1="20" y2="282" stroke="#52647c" opacity=".16"/><text x={plot.x(v)} y="302" textAnchor="middle" fill="#9aabc1" fontSize="11">{formatElapsed(v-(Number(chart.entry_time)||plot.first))}</text></g>)}
              {plot.tp.map((o,i)=><g key={"tp"+i}><line x1="88" x2="870" y1={plot.y(o.price)} y2={plot.y(o.price)} stroke="#36c98a" strokeWidth="1.7" strokeDasharray="7 5"/><text x="96" y={Math.max(13,plot.y(o.price)-6)} fill="#36c98a" fontSize="11">TP {fmt(o.price)}</text></g>)}
              {plot.sl.map((o,i)=><g key={"sl"+i}><line x1="88" x2="870" y1={plot.y(o.price)} y2={plot.y(o.price)} stroke="#f16f7b" strokeWidth="1.7" strokeDasharray="7 5"/><text x="96" y={Math.max(13,plot.y(o.price)-6)} fill="#f16f7b" fontSize="11">SL {fmt(o.price)}</text></g>)}
              {plot.triggers.map((o,i)=><g key={"trigger"+i}><line x1={plot.x(o.trigger_time)} x2={plot.x(o.trigger_time)} y1="20" y2="282" stroke="#f6a04d" strokeWidth="1.8" strokeDasharray="4 4"/><circle cx={plot.x(o.trigger_time)} cy={plot.y(o.price)} r="5" fill="#f6a04d" stroke="#fff" strokeWidth="1"/><text x={Math.min(860,Math.max(100,plot.x(o.trigger_time)+5))} y={Math.max(14,plot.y(o.price)-9)} fill="#f6a04d" fontSize="10">{o.type} TRIGGER</text></g>)}
              {plot.entryY!==null&&<><line x1="88" x2="870" y1={plot.entryY} y2={plot.entryY} stroke="#78aaff" strokeDasharray="3 5" opacity=".8"/><text x="96" y={Math.max(13,plot.entryY-6)} fill="#78aaff" fontSize="11">ENTRY {fmt(chart.entry_price)}</text><circle cx={plot.x(chart.entry_time||plot.first)} cy={plot.entryY} r="6" fill="#318bff" stroke="#fff" strokeWidth="1.5"/></>}
              <polyline points={plot.poly} fill="none" stroke="#8dbbff" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round"/>
              <line x1="88" x2="870" y1={plot.exitY} y2={plot.exitY} stroke={plot.exitColor} strokeWidth="2.4" strokeDasharray="8 4"/>
              <circle cx={plot.x(chart.exit_time||plot.last)} cy={plot.exitY} r="6" fill="#f2c94c" stroke="#fff" strokeWidth="1.5"/>
              <text x="868" y="344" textAnchor="end" fill={plot.exitColor} fontSize="11">EXIT {fmt(chart.exit_price)} · {formatClock(plot.last)}</text>
              <text x="480" y="332" textAnchor="middle" fill="#9aabc1" fontSize="11">ELAPSED TIME FROM ENTRY (milliseconds / seconds)</text><text x="18" y="15" fill="#9aabc1" fontSize="10">PRICE</text>
            </svg></div></div>
          {markPlot&&<section className="replay-mark-context">
            <div className="subtle"><b>Binance Mark Price · 1-minute OHLC context</b> — separate from the contract-price trace above; candle ranges may extend beyond this trade's exact duration.</div>
            <div className="replay-chart-viewport">
              <svg viewBox="0 0 900 170" role="img" aria-label="Historical Binance Mark Price one-minute OHLC candles">
                {[0,1,2,3].map(i=>{const value=markPlot.max-(markPlot.max-markPlot.min)*i/3;return <g key={"my"+i}><line x1="62" x2="850" y1={markPlot.y(value)} y2={markPlot.y(value)} stroke="#52647c" opacity=".2"/><text x="55" y={markPlot.y(value)+4} textAnchor="end" fill="#9aabc1" fontSize="10">{fmt(value,6)}</text></g>;})}
                {markPlot.candles.map((k,i)=>{const x=markPlot.x(i),up=Number(k.close)>=Number(k.open);return <g key={"mc"+i}><line x1={x} x2={x} y1={markPlot.y(k.high)} y2={markPlot.y(k.low)} stroke="#42c99a" strokeWidth="2"/><line x1={x-7} x2={x} y1={markPlot.y(k.open)} y2={markPlot.y(k.open)} stroke={up?"#42c99a":"#f16f7b"} strokeWidth="3"/><line x1={x} x2={x+7} y1={markPlot.y(k.close)} y2={markPlot.y(k.close)} stroke={up?"#42c99a":"#f16f7b"} strokeWidth="3"/><text x={x} y="157" textAnchor="middle" fill="#9aabc1" fontSize="9">{formatClock(k.open_time)}</text></g>;})}
              </svg>
            </div>
          </section>}
          <div className="replay-stats">
            <div className="stat-card"><small>Maximum adverse excursion</small><strong className="negative">{pct(chart.max_adverse_pct)}</strong></div>
            <div className="stat-card"><small>Maximum favourable excursion</small><strong className="positive">{pct(chart.max_favorable_pct)}</strong></div>
            <div className="stat-card"><small>Adverse episodes</small><strong>{adverseEpisodes??"--"}</strong></div>
            <div className="stat-card"><small>Recorded observations</small><strong>{chart.sample_count}</strong></div>
            <div className="stat-card"><small>Elapsed time from entry</small><strong>{chart.entry_time?formatElapsed(elapsedMs):"Entry unavailable"}</strong></div>
            <div className={"stat-card exit-reason-card "+(chart.exit_reason_verified?"exit-reason-verified":"exit-reason-unverified")}><small>Exit reason</small><strong>{chart.exit_reason_label||"Exit reason unavailable"}</strong><span>{chart.exit_reason_detail||"Binance order evidence is insufficient to classify this exit."}</span></div>
          </div>
          <p className="subtle">Contract-price source: Binance aggregate trades. Excursion calculations use post-entry observations only. {chart.truncated?"The exchange response reached its 1,000-record limit; this chart may be truncated.":"Aggregate trades are not every exchange tick."}</p>
          <div className="list-row"><div><b>Mark Price context (1-minute OHLC)</b><small>{chart.mark_price_candles?.length?chart.mark_price_candles.map(k=>formatClock(k.open_time)+" · O "+fmt(k.open)+" H "+fmt(k.high)+" L "+fmt(k.low)+" C "+fmt(k.close)).join(" | "):"Historical Mark Price candles unavailable for this replay."} These minute ranges can include prices outside the exact trade duration; they are context, not an exact intratrade path.</small></div></div>
          <div className="list-row"><div><b>Protective orders</b><small>{chart.protection_scope==="UNAVAILABLE_ENTRY_ID"?"Entry order identity unavailable; protective levels are intentionally hidden to prevent cross-entry contamination.":chart.protective_orders?.length?chart.protective_orders.map(x=>x.type+" @ "+fmt(x.price)).join(" · "):"No protective orders matched this entry's exact Binance clientAlgoIds."}</small></div></div>
        </>}
      </section>
    </div>}
  </div>;
}
