"""Authenticated read-only API for the rolling 72-hour decision audit."""
from fastapi import APIRouter, Header, HTTPException, Query
from app.services.operator_control import _auth as control_auth
from app.services.decision_history_store import list_decisions, get_decision, store_status, find_decision_by_entry_order
from app.services.flow_entry_audit_store import list_flow_entry_audits, flow_entry_audit_status

router = APIRouter(prefix="/api/decision-history", tags=["decision-history"])

def _authorize(token: str | None):
    control_auth(token)

@router.get("")
def decisions(x_control_token: str | None = Header(default=None),
              start_ms: int | None = Query(default=None, ge=0),
              end_ms: int | None = Query(default=None, ge=0),
              symbol: str | None = Query(default=None, max_length=30),
              limit: int = Query(default=500, ge=1, le=2000)):
    _authorize(x_control_token)
    if start_ms is not None and end_ms is not None and end_ms < start_ms:
        raise HTTPException(400, "End time must be after start time.")
    rows = list_decisions(start_ms=start_ms, end_ms=end_ms, symbol=symbol, limit=limit)
    return {"decisions": rows, "count": len(rows), "retention_hours": 72,
            "storage": "RENDER_EPHEMERAL_SQLITE"}

@router.get("/flow-entry-audits")
def flow_entry_audits(x_control_token: str | None = Header(default=None),
                      start_ms: int | None = Query(default=None, ge=0),
                      end_ms: int | None = Query(default=None, ge=0),
                      symbol: str | None = Query(default=None, max_length=30),
                      limit: int = Query(default=1000, ge=1, le=5000)):
    """Read-only diagnostic trail for all Flow symbol evaluations, including baseline rejects."""
    _authorize(x_control_token)
    if start_ms is not None and end_ms is not None and end_ms < start_ms:
        raise HTTPException(400, "End time must be after start time.")
    rows = list_flow_entry_audits(start_ms=start_ms, end_ms=end_ms, symbol=symbol, limit=limit)
    return {"evaluations": rows, "count": len(rows), **flow_entry_audit_status()}

@router.get("/flow-entry-audits/status")
def flow_entry_audits_status(x_control_token: str | None = Header(default=None)):
    _authorize(x_control_token)
    return flow_entry_audit_status()

@router.get("/status")
def status(x_control_token: str | None = Header(default=None)):
    _authorize(x_control_token)
    return store_status()


@router.get("/by-trade")
def decision_for_trade(x_control_token: str | None = Header(default=None),
                       entry_order_id: str = Query(min_length=1, max_length=32),
                       symbol: str | None = Query(default=None, max_length=30),
                       side: str | None = Query(default=None, pattern="^(LONG|SHORT)$")):
    """Resolve only an exact Binance entry-order identity to its originating decision."""
    _authorize(x_control_token)
    match = find_decision_by_entry_order(entry_order_id, symbol=symbol, side=side)
    if match is None:
        raise HTTPException(404, "No retained decision snapshot matches this exact Binance entry order ID.")
    snapshot = get_decision(match["decision_id"])
    return {"decision": snapshot, "link_method": "EXACT_BINANCE_ENTRY_ORDER_ID"}

@router.get("/{decision_id}")
def decision_snapshot(decision_id: str, x_control_token: str | None = Header(default=None)):
    _authorize(x_control_token)
    result = get_decision(decision_id)
    if result is None:
        raise HTTPException(404, "Decision snapshot not found; it may have expired or been lost during a Render restart/redeploy.")
    return {"decision": result}
