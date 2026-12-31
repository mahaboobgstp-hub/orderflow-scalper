import { useEffect, useMemo, useState } from "react";
import * as XLSX from "xlsx";

const localInput = ms => {
  const d = new Date(ms - new Date(ms).getTimezoneOffset()*60000);
  return d.toISOString().slice(0,16);
};
const fmtTime = ms => ms ? new Date(ms).toLocaleString() : "--";
const safe = value => value == null ? "" : typeof value === "object" ? JSON.stringify(value) : String(value);
const saveWorkbook = (filename, sheets) => {
  const wb = XLSX.utils.book_new();
  for (const sheet of sheets) XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet(sheet.rows), sheet.name.slice(0,31));
  XLSX.writeFile(wb, filename);
};
const snapshotSheets = d => {
  const layers = Object.entries(d.layers || {}).map(([name, value]) => [name, value?.status ?? "", value?.score ?? "", safe(value?.reasons), safe(value?.data ?? value)]);
  const reasons = (d.reasons || []).map((reason, i) => [i+1, safe(reason)]);
  return [
    {name:"Decision",rows:[["Field","Value"],["Decision ID",d.decision_id],["Evaluated at",fmtTime(d.evaluated_at_ms)],["Timestamp (ms)",d.evaluated_at_ms],["Symbol",d.symbol],["Decision",d.decision],["Side",d.side],["Score",d.score],["Exchange",d.exchange],["Price",d.price],["Execution status",d.demo_execution?.status],["Execution reason",d.demo_execution?.reason],["Candidate ID",d.signal_to_trade?.candidate?.candidate_id],["Stage 3 evidence",safe(d.stage3_evidence)],["Market evidence",safe(d.market_evidence)],["Signal-to-trade",safe(d.signal_to_trade)],["Risk",safe(d.risk)],["Configuration",safe(d.config_snapshot)]]},
    {name:"Nine Layers",rows:[["Layer","Status","Score","Reasons","Evidence"],...layers]},
    {name:"Decision Reasons",rows:[["No.","Reason"],...reasons]},
    {name:"Score Calculation",rows:(()=>{const b=flowScoreBreakdown(d);return b?[
      ["Metric","Captured value","Rule / interpretation"],
      ["Scoring model","Independent Flow","Directional score is aggressive-trade delta; depth and spread are gates, not weighted additions"],
      ["Aggressive BUY USDT",b.buy,"Input"],
      ["Aggressive SELL USDT",b.sell,"Input"],
      ["Total aggressive USDT",b.gross,"BUY + SELL"],
      ["Delta share",b.delta,"(BUY - SELL) / total"],
      ["Calculated score",b.delta*100,"Delta share × 100"],
      ...b.checks.map(x=>[x.label,x.actual,"Required "+x.rule+" · "+(x.pass?"PASS":"FAIL")])
    ]:[["Metric","Value"],["Recorded score",d.score],["Calculation","Not reconstructable from captured inputs; no formula inferred"]];})()}
  ];
};


const flowScoreBreakdown = d => {
  const layers = d?.layers || {};
  const flow = layers.aggressive_trade_flow?.data || d?.input_snapshot?.trade_flow_15s || {};
  const depth = layers.order_book_depth?.data || d?.input_snapshot?.depth || {};
  const spread = Number(layers.spread?.data?.spread_bps ?? d?.input_snapshot?.spread_bps);
  const buy = Number(flow.buy_usdt ?? flow.aggressive_buy_usdt);
  const sell = Number(flow.sell_usdt ?? flow.aggressive_sell_usdt);
  const gross = Number(flow.gross_usdt ?? (buy + sell));
  const delta = Number(flow.delta_share ?? (gross > 0 ? (buy - sell) / gross : NaN));
  const count = Number(flow.trade_count);
  const imbalance = Number(depth.imbalance_pct);
  const independent = String(d?.strategy_id || d?.input_snapshot?.strategy_id || "").toUpperCase() !== "FIVE_EQUATION";
  if (!independent || !Number.isFinite(delta)) return null;
  const checks = [
    {label:"Minimum trade count",actual:Number.isFinite(count) ? String(count) : "--",rule:"≥ 8",pass:Number.isFinite(count) && count >= 8},
    {label:"Aggressive trade notional",actual:Number.isFinite(gross) ? gross.toLocaleString(undefined,{maximumFractionDigits:4})+" USDT" : "--",rule:"> 0",pass:Number.isFinite(gross) && gross > 0},
    {label:"Directional flow",actual:(delta*100).toFixed(4)+"%",rule:d?.decision === "SELL" ? "≤ −30%" : "≥ +30%",pass:d?.decision === "SELL" ? delta <= -0.30 : delta >= 0.30},
    {label:"Order-book imbalance",actual:Number.isFinite(imbalance) ? imbalance.toFixed(4)+"%" : "--",rule:d?.decision === "SELL" ? "≤ −8%" : "≥ +8%",pass:d?.decision === "SELL" ? imbalance <= -8 : imbalance >= 8},
    {label:"Bid/ask spread",actual:Number.isFinite(spread) ? spread.toFixed(2)+" bps" : "--",rule:"≤ 12 bps",pass:Number.isFinite(spread) && spread <= 12}
  ];
  return {buy,sell,gross,delta,count,imbalance,spread,checks};
};

export default function DecisionHistory({api, requestedDecisionId, onOpenTradeReplay}) {
  const now = Date.now();
  const [from,setFrom] = useState(localInput(now-72*3600000));
  const [to,setTo] = useState(localInput(now));
  const [symbol,setSymbol] = useState("");
  const [rows,setRows] = useState([]);
  const [selected,setSelected] = useState(null);
  const [busy,setBusy] = useState(false);
  const [error,setError] = useState("");
  const [status,setStatus] = useState(null);

  async function load() {
    setBusy(true); setError("");
    try {
      const q = new URLSearchParams({start_ms:String(new Date(from).getTime()),end_ms:String(new Date(to).getTime()),limit:"2000"});
      if (symbol.trim()) q.set("symbol",symbol.trim().toUpperCase());
      const [data,health] = await Promise.all([
        api("/api/decision-history?"+q.toString()),
        api("/api/decision-history/status")
      ]);
      setRows(data.decisions || []); setStatus(health); if(!requestedDecisionId)setSelected(null);
    } catch(e) { setError(e?.message || "Decision history could not be loaded."); setRows([]); }
    finally { setBusy(false); }
  }
  async function openSnapshot(row) {
    setError("");
    try { const data=await api("/api/decision-history/"+encodeURIComponent(row.decision_id)); setSelected(data.decision); }
    catch(e) { setError(e?.message || "Snapshot unavailable."); }
  }
  useEffect(()=>{ void load(); },[]);
  useEffect(()=>{
    if(!requestedDecisionId)return;
    let cancelled=false;
    api("/api/decision-history/"+encodeURIComponent(requestedDecisionId))
      .then(data=>{if(!cancelled)setSelected(data.decision);})
      .catch(e=>{if(!cancelled)setError(e?.message||"Linked decision snapshot unavailable.");});
    return ()=>{cancelled=true;};
  },[requestedDecisionId]);

  useEffect(()=>{
    if(!selected)return;
    const onKey=e=>{if(e.key==="Escape")setSelected(null);};
    window.addEventListener("keydown",onKey);
    return ()=>window.removeEventListener("keydown",onKey);
  },[selected]);
  const summary = useMemo(()=>({
    total:rows.length, buy:rows.filter(x=>x.decision==="BUY").length,
    sell:rows.filter(x=>x.decision==="SELL").length,
    hold:rows.filter(x=>x.decision==="HOLD").length,
    reject:rows.filter(x=>x.decision==="REJECT").length
  }),[rows]);
  async function exportAll() {
    const summaryRows=[["Decision ID","Timestamp (ms)","Evaluated At","Symbol","Decision","Side","Score","Candidate ID","Execution Status","Entry Order ID"],
      ...rows.map(r=>[r.decision_id,r.evaluated_at_ms,fmtTime(r.evaluated_at_ms),r.symbol,r.decision,r.side,r.score,r.candidate_id,r.execution_status,r.entry_order_id])];
    const layerRows=[["Decision ID","Time (ms)","Symbol","Decision","Layer","Status","Score","Reasons","Evidence"]];
    const reasonRows=[["Decision ID","Time (ms)","Symbol","Decision","Reason #","Reason"]];
    for (const row of rows) {
      try {
        const full=(await api("/api/decision-history/"+encodeURIComponent(row.decision_id))).decision || {};
        for (const [name,layer] of Object.entries(full.layers||{})) {
          layerRows.push([row.decision_id,row.evaluated_at_ms,row.symbol,row.decision,name,layer?.status??"",layer?.score??"",safe(layer?.reasons),safe(layer?.data??layer)]);
        }
        (full.reasons||[]).forEach((reason,i)=>reasonRows.push([row.decision_id,row.evaluated_at_ms,row.symbol,row.decision,i+1,safe(reason)]));
      } catch (e) {
        reasonRows.push([row.decision_id,row.evaluated_at_ms,row.symbol,row.decision,"SNAPSHOT_UNAVAILABLE",e?.message||"Unavailable"]);
      }
    }
    saveWorkbook("orderflow-decision-history-72h.xlsx",[
      {name:"Decision History",rows:summaryRows},
      {name:"Nine Layer Evidence",rows:layerRows},
      {name:"Decision Reasons",rows:reasonRows}
    ]);
  }
  return <div className="page">
    <div className="page-heading"><div><div className="eyebrow">LOCAL AUDIT · BINANCE FUTURES DEMO</div><h1>Decision History</h1><p className="subtitle">Original nine-layer decision evidence captured at evaluation time. Rolling 72-hour retention.</p></div><span className="status-chip paper">READ ONLY</span></div>
    <section className="panel">
      <div className="panel-title"><h2>History filters</h2><button className="btn primary" onClick={load} disabled={busy}>{busy?"Loading…":"Refresh"}</button><button className="btn" onClick={exportAll} disabled={!rows.length}>Download all decisions Excel</button></div>
      <div className="settings-grid">
        <label>From date / time<input type="datetime-local" value={from} onChange={e=>setFrom(e.target.value)}/></label>
        <label>To date / time<input type="datetime-local" value={to} onChange={e=>setTo(e.target.value)}/></label>
        <label>Symbol filter<input value={symbol} placeholder="e.g. BTCUSDT" onChange={e=>setSymbol(e.target.value.toUpperCase())}/></label>
      </div>
      {error&&<div className="notice warning">{error}</div>}
      <div className="replay-stats">
        <div className="stat-card"><small>Decisions</small><strong>{summary.total}</strong></div>
        <div className="stat-card"><small>BUY</small><strong>{summary.buy}</strong></div>
        <div className="stat-card"><small>SELL</small><strong>{summary.sell}</strong></div>
        <div className="stat-card"><small>HOLD / REJECT</small><strong>{summary.hold} / {summary.reject}</strong></div>
      </div>
      <div className="table-wrap"><table className="data-table"><thead><tr><th>Time</th><th>Symbol</th><th>Decision</th><th>Side</th><th>Score</th><th>Execution</th><th>Snapshot</th></tr></thead><tbody>
        {rows.map(row=><tr key={row.decision_id}><td>{fmtTime(row.evaluated_at_ms)}</td><td><b>{row.symbol}</b></td><td>{row.decision}</td><td>{row.side||"--"}</td><td>{row.score??"--"}</td><td>{row.execution_status||"Captured at evaluation"}</td><td><button className="link-button" onClick={()=>void openSnapshot(row)}>View / Excel</button></td></tr>)}
        {!rows.length&&<tr><td colSpan="7">{busy?"Loading decisions…":"No stored decisions in the selected period."}</td></tr>}
      </tbody></table></div>
      {selected&&<div className="decision-lightbox-backdrop" role="presentation" onMouseDown={e=>{if(e.target===e.currentTarget)setSelected(null);}}>
        <section className="decision-lightbox" role="dialog" aria-modal="true" aria-label="Decision explanation">
          <header className="decision-lightbox-header">
            <div><div className="eyebrow">FILLED EXECUTION · DECISION EXPLANATION</div><h2>{selected.symbol} · {selected.decision}</h2><p className="subtle">{fmtTime(selected.evaluated_at_ms)}</p></div>
            <button className="btn" onClick={()=>setSelected(null)} aria-label="Close decision explanation">✕ Close</button>
          </header>
          <div className="decision-lightbox-score">
            <div><small>Recorded directional score</small><strong>{selected.score??"--"}</strong></div>
            <div><small>Decision side</small><strong>{selected.side||selected.decision}</strong></div>
          </div>
          {flowScoreBreakdown(selected) ? <section className="decision-explain-section">
            <h3>How this score was calculated</h3>
            <p className="subtle">Independent Flow uses aggressive executed-trade delta as its directional score. Order-book depth and spread confirm eligibility; they are gates, not weighted score additions.</p>
            <div className="decision-formula">Score = ((Aggressive BUY USDT − Aggressive SELL USDT) ÷ Total aggressive USDT) × 100</div>
            <div className="decision-math-grid">
              <div><small>Aggressive BUY</small><b>{flowScoreBreakdown(selected).buy.toLocaleString(undefined,{maximumFractionDigits:4})} USDT</b></div>
              <div><small>Aggressive SELL</small><b>{flowScoreBreakdown(selected).sell.toLocaleString(undefined,{maximumFractionDigits:4})} USDT</b></div>
              <div><small>Total flow</small><b>{flowScoreBreakdown(selected).gross.toLocaleString(undefined,{maximumFractionDigits:4})} USDT</b></div>
              <div><small>Net delta share</small><b>{(flowScoreBreakdown(selected).delta*100).toFixed(4)}%</b></div>
            </div>
            <p className="decision-calculation-line">({flowScoreBreakdown(selected).buy.toFixed(4)} − {flowScoreBreakdown(selected).sell.toFixed(4)}) ÷ {flowScoreBreakdown(selected).gross.toFixed(4)} × 100 = <b>{(flowScoreBreakdown(selected).delta*100).toFixed(4)}</b></p>
          </section> : <section className="decision-explain-section">
            <h3>Score calculation</h3>
            <p className="subtle">This snapshot does not contain enough matching inputs to reconstruct the exact scoring formula. The recorded score is shown without estimating missing components.</p>
          </section>}
          {flowScoreBreakdown(selected) && <section className="decision-explain-section">
            <h3>Entry conditions and thresholds</h3>
            <p className="subtle">All five conditions must pass for the Independent Flow BUY/SELL rule.</p>
            <div className="decision-check-list">{flowScoreBreakdown(selected).checks.map(item=><div className="decision-check-row" key={item.label}>
              <span className={item.pass?"decision-check-pass":"decision-check-fail"}>{item.pass?"PASS":"FAIL"}</span><b>{item.label}</b><span>{item.actual}</span><small>Required {item.rule}</small>
            </div>)}</div>
          </section>}
          <section className="decision-explain-section">
            <h3>Why the engine chose {selected.decision}</h3>
            <ul className="decision-reasons">{(selected.reasons||[]).map((reason,i)=><li key={i}>{safe(reason)}</li>)}</ul>
            <div className="decision-evidence-summary">
              <div><b>Trade flow</b><span>{selected.layers?.aggressive_trade_flow?.status||"--"} · score {selected.layers?.aggressive_trade_flow?.score??"--"}</span></div>
              <div><b>Order-book depth</b><span>{selected.layers?.order_book_depth?.status||"--"} · imbalance {selected.layers?.order_book_depth?.score??"--"}</span></div>
              <div><b>Spread</b><span>{selected.layers?.spread?.data?.spread_bps??"--"} bps · required ≤ 12 bps</span></div>
              <div><b>Execution</b><span>{selected.demo_execution?.status||"--"} · order {selected.entry_order_id||selected.demo_execution?.entry_order_id||"--"}</span></div>
            </div>
          </section>
          <footer className="decision-lightbox-footer">
            <button className="btn primary" onClick={()=>saveWorkbook(selected.symbol+"-"+selected.decision+"-decision-snapshot.xlsx",snapshotSheets(selected))}>Download snapshot Excel</button>
            <button className="btn" disabled={!selected.entry_order_id} onClick={()=>onOpenTradeReplay?.(selected)}>Open linked Trade Replay</button>
            <button className="btn" onClick={()=>setSelected(null)}>Close</button>
          </footer>
        </section>
      </div>}</section>
    <p className="subtle">Storage: {status?.storage||"Render ephemeral SQLite"} · {status?.decision_count??rows.length} records · 72-hour rolling cleanup. Render restarts or redeployments can erase this history; no paid disk or external database is used.</p>
  </div>;
}
