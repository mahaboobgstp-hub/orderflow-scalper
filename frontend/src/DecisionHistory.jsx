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
    {name:"Decision Reasons",rows:[["No.","Reason"],...reasons]}
  ];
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
      {selected&&<section className="panel decision-snapshot-panel">
        <div className="panel-title"><h2>{selected.symbol} · {selected.decision} snapshot</h2><div><button className="btn primary" onClick={()=>saveWorkbook(selected.symbol+"-"+selected.decision+"-decision-snapshot.xlsx",snapshotSheets(selected))}>Download snapshot Excel</button><button className="btn" disabled={!selected.entry_order_id} title={!selected.entry_order_id?"No exact Binance entry order ID is linked to this decision.":"Open the exact linked Binance trade replay"} onClick={()=>onOpenTradeReplay?.(selected)}>Open linked Trade Replay</button><button className="btn" onClick={()=>setSelected(null)}>Close</button></div></div>
        <div className="list-row"><b>Decision ID</b><span>{selected.decision_id}</span></div>
        <div className="list-row"><b>Evaluated at</b><span>{fmtTime(selected.evaluated_at_ms)}</span></div>
        <div className="list-row"><b>Score / side</b><span>{selected.score??"--"} / {selected.side||"--"}</span></div>
        <h3>Nine-layer evidence</h3>
        <pre className="diagnostic">{JSON.stringify(selected.layers||{},null,2)}</pre>
        <h3>Reasons and complete captured evidence</h3>
        <pre className="diagnostic">{JSON.stringify({reasons:selected.reasons,market_evidence:selected.market_evidence,stage3_evidence:selected.stage3_evidence,signal_to_trade:selected.signal_to_trade,risk:selected.risk,demo_execution:selected.demo_execution},null,2)}</pre>
      </section>}
    </section>
    <p className="subtle">Storage: {status?.storage||"Render ephemeral SQLite"} · {status?.decision_count??rows.length} records · 72-hour rolling cleanup. Render restarts or redeployments can erase this history; no paid disk or external database is used.</p>
  </div>;
}
