"""Authenticated API surface for independent exit plugins; no engine coupling."""
from fastapi import APIRouter, Header, HTTPException
from typing import Any
from app.services.independent_exit_suite import suite

router = APIRouter(prefix="/api/independent-exits", tags=["independent-exits"])


def _auth(token: str | None):
    # Uses the existing control-token validator without importing engine state.
    from app.services.operator_control import _auth as validate_control_token
    validate_control_token(token)


@router.get("/status")
async def status(x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    return suite.status()


@router.post("/config/{mechanism}")
async def configure(mechanism: str, payload: dict[str, Any],
                    x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.configure(mechanism, payload)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions")
async def register_position(payload: dict[str, Any],
                            x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.register_position(payload)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions/{trade_id}/observe")
async def observe(trade_id: str, payload: dict[str, Any],
                  x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.observe(trade_id, payload)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.post("/positions/{trade_id}/exchange-closed")
async def exchange_closed(trade_id: str, payload: dict[str, Any],
                          x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    try:
        return suite.mark_closed(trade_id, payload["exit_price"],
                                 payload["exit_time_ms"], payload.get("exchange_order_id"))
    except (KeyError, ValueError, TypeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.get("/ledger")
async def ledger(trade_id: str | None = None,
                 x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    return suite.ledger(trade_id)
