import { useEffect, useMemo, useState } from "react";

const fmt = (v, d=6) => Number.isFinite(Number(v)) ? Number(v).toFixed(d) : "--";
const stamp = v => v ? new Date(v).toLocaleString() : "--";
const pct = v => Number.isFinite(Number(v)) ? Number(v).toFixed(3)+"%" : "--";

export default function TradeReplay({api}) {
  const [trades,setTrades]=useState([]);
  const [selected,setSelected]=useState("");
  const [chart,setChart]=useState(null);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const [windowHours,setWindowHours]=useState("24");
  const [symbol,setSymbol]=useState("");
  const chosen=trades.find(t=>t.id===selected)||null;

  async function loadTrades() {
    setBusy(true); setError(""); setChart(null);
    try {
      const end=Date.now(), start=end-Number(windowHours)*3600000;
      const q=new URLSearchParams({start_ms:String(start),end_ms:String(end)});
      if(symbol.trim()) q.set("symbol",symbol.trim().toUpperCase());
      const data=await api("/api/trade-replay/trades?"+q.toString());
      setTrades(data.trades||[]);
      setSelected(data.trades?.[0]?.id||"");
    } catch(e) {setError(e?.message||"Trade history unavailable");setTrades([]);}
    finally {setBusy(false);}
  }
  async function loadChart(t) {
    if(!t||!t.entry_time) {setChart(null);return;}
    setBusy(true);setError("");
    try {
      const q=new URLSearchParams({symbol:t.symbol,entry_time:String(t.entry_time),exit_time:String(t.exit_time),
        entry_price:String(t.entry_price),exit_price:String(t.exit_price),side:t.side});
      setChart(await api("/api/trade-replay/chart?"+q.toString()));
    } catch(e) {setError(e?.message||"Price replay unavailable");setChart(null);}
    finally {setBusy(false);}
  }
  useEffect(()=>{void loadTrades();},[]);
  useEffect(()=>{if(chosen)void loadChart(chosen);else setChart(null);},[selected]);
  const plot=useMemo(()=>{
    if(!chart?.points?.length)return null;
    const prices=chart.points.map(p=>p.price).concat([chart.entry_price,chart.exit_price]);
    const lines=chart.protective_orders||[];
    lines.forEach(x=>{if(x.price>0)prices.push(x.price);});
    const lo=Math.min(...prices),hi=Math.max(...prices),pad=Math.max((hi-lo)*.12,hi*.00015);
    const min=lo-pad,max=hi+pad,range=max-min||1;
    const x=i=>18+(i/Math.max(1,chart.points.length-1))*764;
    const y=p=>12+(max-p)/range*260;
    return {poly:chart.points.map((p,i)=>x(i)+","+y(p.price)).join(" "),y,
      entryY:y(chart.entry_price),exitY:y(chart.exit_price),tp:lines.filter(a=>a.type.includes("TAKE_PROFIT")&&a.price>0),
      sl:lines.filter(a=>a.type.includes("STOP")&&!a.type.includes("TAKE_PROFIT")&&a.price>0),
      min,max};
  },[chart]);
  const adverseEpisodes=useMemo(()=>{
    if(!chart?.points?.length)return 0;
    let count=0,adverse=false;
    for(const p of chart.points){const now=chart.side==="LONG"?p.price<chart.entry_price:p.price>chart.entry_price;
      if(now&&!adverse)count++; adverse=now;}
    return count;
  },[chart]);
  return <div className="page">
    <div className="page-heading"><div><div className="eyebrow">BINANCE FUTURES DEMO · READ-ONLY ANALYSIS</div><h1>Trade Replay &amp; Charts</h1><p className="subtitle">Reconstruct closed trades from Binance fills and inspect price behaviour around entry and exit.</p></div><span className="status-chip paper">NO EXECUTION ACCESS</span></div>
    <section className="panel">
      <div className="panel-title"><h2>Trade history</h2><button className="btn primary" disabled={busy} onClick={loadTrades}>{busy?"Loading…":"Refresh history"}</button></div>
      <div className="settings-grid">
        <label>History window<select value={windowHours} onChange={e=>setWindowHours(e.target.value)}><option value="6">Last 6 hours</option><option value="24">Last 24 hours</option><option value="72">Last 3 days</option><option value="168">Last 7 days</option></select></label>
        <label>Pair filter (optional)<input value={symbol} placeholder="e.g. BTCUSDT" onChange={e=>setSymbol(e.target.value.toUpperCase())}/></label>
      </div>
      <div className="table-wrap"><table className="data-table"><thead><tr><th>Pair</th><th>Side</th><th>Entry</th><th>Exit</th><th>Realized P&amp;L</th><th>Exit time</th><th>Replay</th></tr></thead><tbody>
      {trades.map(t=><tr key={t.id}><td><b>{t.symbol}</b></td><td className={t.side==="LONG"?"positive":"negative"}>{t.side}</td><td>{t.entry_price?fmt(t.entry_price):"Entry not reconstructed"}</td><td>{fmt(t.exit_price)}</td><td className={Number(t.realized_pnl)>=0?"positive":"negative"}>{fmt(t.realized_pnl,4)} USDT</td><td>{stamp(t.exit_time)}</td><td><button className="link-button" onClick={()=>setSelected(t.id)}>View chart</button></td></tr>)}
      {!trades.length&&<tr><td colSpan="7">{busy?"Loading Binance fills…":"No realized closing fills found in this window."}</td></tr>}
      </tbody></table></div>
      <p className="subtle">Trade list is rebuilt from Binance user-trade history. Pair discovery uses Binance income history. No Supabase, database or persistent disk is used.</p>
    </section>
    {error&&<div className="notice warning">{error}</div>}
    {chosen&&<section className="panel">
      <div className="panel-title"><div><h2>{chosen.symbol} · {chosen.side} replay</h2><p className="subtle">Entry {stamp(chosen.entry_time)} · Exit {stamp(chosen.exit_time)}</p></div><span className="status-chip">{chart?.sample_count??0} market samples</span></div>
      {!chosen.entry_time?<div className="empty-state">A matching entry fill could not be confidently reconstructed from the selected history window.</div>:!chart||!plot?<div className="empty-state">{busy?"Loading exchange price observations…":"No chart observations available."}</div>:<>
        <div className="replay-legend"><span className="entry">ENTRY</span><span className="exit">EXIT</span><span className="tp">TAKE PROFIT</span><span className="sl">STOP LOSS</span></div>
        <div className="replay-chart"><svg viewBox="0 0 800 300" role="img" aria-label="Trade price replay chart with entry, exit, take profit and stop loss levels">
          {[0,1,2,3,4].map(i=><line key={i} x1="18" x2="782" y1={12+i*65} y2={12+i*65} stroke="#52647c" opacity=".24"/> )}
          {plot.tp.map((a,i)=><g key={"tp"+i}><line x1="18" x2="782" y1={plot.y(a.price)} y2={plot.y(a.price)} stroke="#36c98a" strokeWidth="1.5" strokeDasharray="7 5"/><text x="22" y={Math.max(10,plot.y(a.price)-5)} fill="#36c98a" fontSize="10">TP {fmt(a.price)}</text></g>)}
          {plot.sl.map((a,i)=><g key={"sl"+i}><line x1="18" x2="782" y1={plot.y(a.price)} y2={plot.y(a.price)} stroke="#f16f7b" strokeWidth="1.5" strokeDasharray="7 5"/><text x="22" y={Math.max(10,plot.y(a.price)-5)} fill="#f16f7b" fontSize="10">SL {fmt(a.price)}</text></g>)}
          <line x1="18" x2="782" y1={plot.entryY} y2={plot.entryY} stroke="#78aaff" strokeDasharray="3 5" opacity=".8"/>
          <polyline points={plot.poly} fill="none" stroke="#8dbbff" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round"/>
          <circle cx="18" cy={plot.entryY} r="4" fill="#78aaff"/><circle cx="782" cy={plot.exitY} r="4" fill="#eab96d"/>
          <text x="22" y="292" fill="#93a6bf" fontSize="10">ENTRY · {fmt(chart.entry_price)}</text><text x="778" y="292" textAnchor="end" fill="#eab96d" fontSize="10">EXIT · {fmt(chart.exit_price)}</text>
        </svg></div>
        <div className="stats-grid replay-stats">
          <div className="stat-card"><small>Maximum adverse excursion</small><strong className="negative">{pct(chart.max_adverse_pct)}</strong></div>
          <div className="stat-card"><small>Maximum favourable excursion</small><strong className="positive">{pct(chart.max_favorable_pct)}</strong></div>
          <div className="stat-card"><small>Adverse episodes</small><strong>{adverseEpisodes}</strong></div>
          <div className="stat-card"><small>Recorded observations</small><strong>{chart.sample_count}</strong></div>
        </div>
        <p className="subtle">TP/SL lines appear only when Binance order history contains matching protective orders. If the API returns 1,000 samples, the replay may be truncated. Historical aggTrades are exchange observations, not guaranteed millisecond-complete tick capture.</p>
        <div className="list-row"><div><b>Protective orders</b><small>{chart.protective_orders?.length?chart.protective_orders.map(x=>x.type+" @ "+fmt(x.price)).join(" · "):"No matching protective order found in retained order history."}</small></div></div>
      </>}
    </section>}
  </div>;
}
