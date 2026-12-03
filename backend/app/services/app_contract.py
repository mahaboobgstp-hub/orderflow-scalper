"""Stable, read-only app bootstrap contract for OrderFlow Scalper."""
from __future__ import annotations
from typing import Any


def build_app_bootstrap(
    *,
    risk_storage_ready: bool,
    risk_storage_provider: str,
    kill_switch_active: bool,
    control_api_configured: bool,
    binance_demo_execution_enabled: bool,
    runtime_state: str = "STOPPED",
) -> dict[str, Any]:
    """Return capabilities and blockers without exposing credentials or enabling execution."""
    paper_ready = bool(risk_storage_ready and not kill_switch_active and control_api_configured)
    return {
        "contract_version": "1.0",
        "application": "OrderFlow Scalper",
        "mode": "PAPER_ONLY",
        "trading_mode": "DEMO_ONLY",
        "live_execution_enabled": False,
        "exchange_order_submission_enabled": False,
        "paper_simulator_available": True,
        "binance_demo_execution_configured": bool(binance_demo_execution_enabled),
        "control_api_configured": bool(control_api_configured),
        "runtime_state": str(runtime_state),
        "risk": {
            "storage_ready": bool(risk_storage_ready),
            "storage_provider": str(risk_storage_provider),
            "kill_switch_active": bool(kill_switch_active),
            "paper_entry_gate_ready": paper_ready,
        },
        "readiness": {
            "api_contract_available": True,
            "paper_simulator_available": True,
            "guarded_paper_entry_ready": paper_ready,
            "operator_control_ready": bool(control_api_configured),
        },
        "endpoints": {
            "health": "GET /health",
            "bootstrap": "GET /api/app/bootstrap",
            "market_data": "GET /api/market-data/observability",
            "decisions": "GET /api/decision-engine/status",
            "paper_account": "GET /api/paper/account",
            "paper_orders": "GET /api/paper/orders",
            "paper_history": "GET /api/paper/history",
            "risk": "GET /api/risk/status",
            "operator_status": "GET /api/control/status",
            "operator_command": "POST /api/control/engine",
            "paper_order": "POST /api/paper/orders",
        },
        "safety": {
            "all_mutating_http_requests_require_control_token": True,
            "live_exchange_execution_is_not_available_through_app_contract": True,
            "dummy_market_context_is_not_live_market_data": True,
        },
        "blockers": (
            ([] if risk_storage_ready else ["PERSISTENT_RISK_STORAGE_UNAVAILABLE"])
            + (["RISK_KILL_SWITCH_ACTIVE"] if kill_switch_active else [])
            + ([] if control_api_configured else ["CONTROL_API_TOKEN_NOT_CONFIGURED"])
        ),
    }
