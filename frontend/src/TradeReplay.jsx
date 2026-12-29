import { useEffect, useMemo, useState } from "react";

const fmt = (v, d=6) => v !== null && v !== undefined && Number.isFinite(Number(v)) ? Number(v).toFixed(d) : "--";
const stamp = v => v ? new Date(v).toLocaleString() : "--";
const pct = v => v !== null && v !== undefined && Number.isFinite(Number(v)) ? Number(v).toFixed(3)+"%" : "--";

export default function TradeReplay({api}) {
  const [trades,setTrades]=useState([]);
  const [activeTrade,setActiveTrade]=useState(null);
  const [chart,setChart]=useState(null);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const [windowHours,setWindowHours]=useState("24");
  const [symbol,setSymbol]=useState("");
  const [zoom,setZoom]=useState(1);
  const [landscape,setLandscape]=useState(false);

  async function loadTrades() {
    setBusy(true); setError(""); setChart(null);
    try {
      const end=Date.now(), start=end-Number(windowHours)*3600000;
      const q=new URLSearchParams({start_ms:String(start),end_ms:String(end)});
      if(symbol.trim()) q.set("symbol",symbol.trim().toUpperCase());
      const data=await api("/api/trade-replay/trades?"+q.toString());
      setTrades((data.trades||[]).map((t,i)=>({...t,_rowKey:t.id+":"+i})));
    } catch(e) {setError(e?.message||"Trade history unavailable");setTrades([]);}
    finally {setBusy(false);}
  }
  async function openReplay(t) {
    setActiveTrade(t); setChart(null); setError(""); setZoom(1); setLandscape(false); setBusy(true);
    try {
      const q=new URLSearchParams({symbol:t.symbol,exit_time:String(t.exit_time),
        exit_price:String(t.exit_price),side:t.side});
      if(t.entry_time) q.set("entry_time",String(t.entry_time));
      if(t.entry_price) q.set("entry_price",String(t.entry_price));
      setChart(await api("/api/trade-replay/chart?"+q.toString()));
    } catch(e) {setError(e?.message||"Price replay unavailable");}
    finally {setBusy(false);}
  }
  function closeReplay(){setActiveTrade(null);setChart(null);setError("");}
  useEffect(()=>{void loadTrades();},[]);
  useEffect(()=>{
    if(!activeTrade)return;
    const onKey=e=>{if(e.key==="Escape")closeReplay();};
    window.addEventListener("keydown",onKey);
    return ()=>window.removeEventListener("keydown",onKey);
  },[activeTrade]);
  const plot=useMemo(()=>{
    if(!chart?.points?.length)return null;
    const prices=chart.points.map(p=>p.price).filter(Number.isFinite);
    if(chart.entry_price)prices.push(Number(chart.entry_price));
    if(chart.exit_price)prices.push(Number(chart.exit_price));
    (chart.protective_orders||[]).forEach(x=>{if(Number(x.price)>0)prices.push(Number(x.price));});
    const lo=Math.min(...prices),hi=Math.max(...prices),pad=Math.max((hi-lo)*.12,hi*.00015);
    const min=lo-pad,max=hi+pad,range=max-min||1;
    const x=i=>28+(i/Math.max(1,chart.points.length-1))*744;
    const y=p=>18+(max-p)/range*240;
    return {poly:chart.points.map((p,i)=>x(i)+","+y(p.price)).join(" "),y,
      entryY:chart.entry_price?y(Number(chart.entry_price)):null,
      exitY:y(Number(chart.exit_price)),
      tp:(chart.protective_orders||[]).filter(a=>a.type.includes("TAKE_PROFIT")&&a.price>0),
      sl:(chart.protective_orders||[]).filter(a=>a.type.includes("STOP")&&!a.type.includes("TAKE_PROFIT")&&a.price>0)};
  },[chart]);
  const adverseEpisodes=useMemo(()=>{
    if(!chart?.points?.length||!chart.entry_price)return null;
    let count=0,adverse=false;
    for(const p of chart.points){const now=chart.side==="LONG"?p.price<chart.entry_price:p.price>chart.entry_price;
      if(now&&!adverse)count++; adverse=now;}
    return count;
  },[chart]);
  return <div className="page trade-replay-page">
    <div className="page-heading"><div><div className="eyebrow">BINANCE FUTURES DEMO · READ-ONLY ANALYSIS</div><h1>Trade Replay &amp; Charts</h1><p className="subtitle">Reconstruct closed trades from Binance fills and inspect price behaviour around entry and exit.</p></div><span className="status-chip paper">NO EXECUTION ACCESS</span></div>
    <section className="panel">
      <div className="panel-title"><h2>Trade history</h2><button className="btn primary" disabled={busy} onClick={loadTrades}>{busy?"Loading…":"Refresh history"}</button></div>
      <div className="settings-grid">
        <label>History window<select value={windowHours} onChange={e=>setWindowHours(e.target.value)}><option value="6">Last 6 hours</option><option value="24">Last 24 hours</option><option value="72">Last 3 days</option><option value="168">Last 7 days</option></select></label>
        <label>Pair filter (optional)<input value={symbol} placeholder="e.g. BTCUSDT" onChange={e=>setSymbol(e.target.value.toUpperCase())}/></label>
      </div>
      {error&&!activeTrade&&<div className="notice warning">{error}</div>}
      <div className="table-wrap replay-table-wrap"><table className="data-table replay-table"><thead><tr><th>Pair</th><th>Side</th><th>Entry</th><th>Exit</th><th>Realized P&amp;L</th><th>Exit time</th><th>Replay</th></tr></thead><tbody>
      {trades.map(t=><tr key={t._rowKey}><td><b>{t.symbol}</b></td><td className={t.side==="LONG"?"positive":"negative"}>{t.side}</td><td>{t.entry_price?fmt(t.entry_price):"Entry unavailable"}</td><td>{fmt(t.exit_price)}</td><td className={Number(t.realized_pnl)>=0?"positive":"negative"}>{fmt(t.realized_pnl,4)} USDT</td><td>{stamp(t.exit_time)}</td><td><button className="link-button" onClick={()=>void openReplay(t)}>View chart</button></td></tr>)}
      {!trades.length&&<tr><td colSpan="7">{busy?"Loading Binance fills…":"No realized closing fills found in this window."}</td></tr>}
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
            <button className="btn" onClick={()=>setLandscape(v=>!v)}>{landscape?"Portrait view":"Landscape view"}</button>
            <button className="btn primary" onClick={closeReplay}>Close ✕</button>
          </div>
        </header>
        {error?<div className="notice warning">{error}</div>:busy||!chart?<div className="empty-state">Loading Binance price observations…</div>:!plot?<div className="empty-state">No exchange price observations were returned for this trade.</div>:<>
          <div className="replay-legend"><span className="entry">ENTRY</span><span className="exit">EXIT</span><span className="tp">TAKE PROFIT</span><span className="sl">STOP LOSS</span></div>
          {!chart.entry_available&&<div className="notice warning">Entry fill could not be reconstructed. This replay shows available market prices before the exit; entry-based excursion metrics are unavailable.</div>}
          <div className="replay-chart-viewport"><div className="replay-chart-zoom" style={{transform:"scale("+zoom+")"}}>
            <svg viewBox="0 0 800 300" role="img" aria-label="Trade price replay chart with entry, exit, take profit and stop loss levels" preserveAspectRatio="none">
              {[0,1,2,3,4].map(i=><line key={i} x1="18" x2="782" y1={18+i*60} y2={18+i*60} stroke="#52647c" opacity=".24"/> )}
              {plot.tp.map((a,i)=><g key={"tp"+i}><line x1="18" x2="782" y1={plot.y(a.price)} y2={plot.y(a.price)} stroke="#36c98a" strokeWidth="1.5" strokeDasharray="7 5"/><text x="22" y={Math.max(10,plot.y(a.price)-5)} fill="#36c98a" fontSize="10">TP {fmt(a.price)}</text></g>)}
              {plot.sl.map((a,i)=><g key={"sl"+i}><line x1="18" x2="782" y1={plot.y(a.price)} y2={plot.y(a.price)} stroke="#f16f7b" strokeWidth="1.5" strokeDasharray="7 5"/><text x="22" y={Math.max(10,plot.y(a.price)-5)} fill="#f16f7b" fontSize="10">SL {fmt(a.price)}</text></g>)}
              {plot.entryY!==null&&<><line x1="18" x2="782" y1={plot.entryY} y2={plot.entryY} stroke="#78aaff" strokeDasharray="3 5" opacity=".8"/><text x="22" y={Math.max(10,plot.entryY-6)} fill="#78aaff" fontSize="10">ENTRY {fmt(chart.entry_price)}</text></>}
              <polyline points={plot.poly} fill="none" stroke="#8dbbff" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round"/>
              <circle cx="782" cy={plot.exitY} r="5" fill="#eab96d"/>
              <text x="778" y="292" textAnchor="end" fill="#eab96d" fontSize="10">EXIT · {fmt(chart.exit_price)}</text>
            </svg></div></div>
          <div className="replay-stats">
            <div className="stat-card"><small>Maximum adverse excursion</small><strong className="negative">{pct(chart.max_adverse_pct)}</strong></div>
            <div className="stat-card"><small>Maximum favourable excursion</small><strong className="positive">{pct(chart.max_favorable_pct)}</strong></div>
            <div className="stat-card"><small>Adverse episodes</small><strong>{adverseEpisodes??"--"}</strong></div>
            <div className="stat-card"><small>Recorded observations</small><strong>{chart.sample_count}</strong></div>
          </div>
          <p className="subtle">Price source: Binance aggregate trades. {chart.truncated?"The exchange response reached its 1,000-record limit; this chart may be truncated.":"The returned sample set is not guaranteed to contain every tick."} TP/SL levels are shown only when matching order history is available.</p>
          <div className="list-row"><div><b>Protective orders</b><small>{chart.protective_orders?.length?chart.protective_orders.map(x=>x.type+" @ "+fmt(x.price)).join(" · "):"No matching protective order found in retained order history."}</small></div></div>
        </>}
      </section>
    </div>}
  </div>;
}
