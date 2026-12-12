"""Authenticated operator controls with versioned Supabase configuration persistence."""
from __future__ import annotations
import os
import time
import asyncio
import logging
from typing import Any
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/control", tags=["operator-control"])
runtime = None
config_store = None
config_version: int | None = None
_config_lock = asyncio.Lock()
logger = logging.getLogger(__name__)

def set_runtime(engine):
    global runtime
    runtime = engine

def set_config_store(store):
    global config_store
    config_store = store

async def load_persisted_config():
    """Load the newest active operator configuration before runtime construction."""
    global config_version
    if config_store is None:
        raise RuntimeError("Supabase configuration storage is unavailable.")
    rows = await config_store.select(
        "strategy_config", columns="id,version,config,is_active,created_at",
        filters={"is_active": "eq.true"}, limit=20, order="version.desc"
    )
    if rows:
        row = rows[0]
        stored = row.get("config") or {}
        if not isinstance(stored, dict):
            raise RuntimeError("Persisted operator configuration is not a JSON object.")
        # Merge nested toggle maps with the conservative defaults instead of
        # replacing them wholesale. Explicit False values are authoritative and
        # must survive restart; omitted legacy keys inherit their default only.
        merged = dict(state["config"])
        merged.update(stored)
        for nested_key in ("strategy_enabled", "exchange_enabled"):
            defaults = dict(state["config"].get(nested_key) or {})
            saved = stored.get(nested_key) or {}
            if not isinstance(saved, dict):
                raise RuntimeError(f"Persisted {nested_key} configuration is not an object.")
            merged[nested_key] = {**defaults, **saved}
        state["config"].clear()
        state["config"].update(merged)
        # Legacy configs default safely to Demo. A saved Live selection is
        # retained only after both the Live router and schema isolation are certified.
        if state["config"].get("entry_mode") not in {"AUTONOMOUS_DEMO", "AUTONOMOUS_LIVE"}:
            state["config"]["entry_mode"] = "AUTONOMOUS_DEMO"
        if state["config"].get("execution_environment", "BINANCE_FUTURES_DEMO") == "BINANCE_FUTURES_LIVE":
            if runtime is not None and (
                getattr(runtime, "live_execution_router_ready", False) is not True
                or getattr(runtime, "live_schema_isolation_certified", False) is not True
            ):
                state["config"].update({"execution_environment":"BINANCE_FUTURES_DEMO", "entry_mode":"AUTONOMOUS_DEMO", "live_auto_execution_enabled":False})
        state["mode"] = "BINANCE_FUTURES_LIVE" if state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE" else "BINANCE_FUTURES_DEMO_ONLY"
        state["config"]["exchange_enabled"] = {**state["config"].get("exchange_enabled", {}), "binance": True, "bybit": False, "delta": False}
        config_version = int(row["version"])
    else:
        # First boot: create a durable, conservative baseline rather than
        # silently running with process-only defaults after every restart.
        baseline = dict(state["config"])
        await config_store.insert("strategy_config", {
            "version": 1, "config": baseline,
            "is_active": True, "created_by": "system_safe_default"
        })
        config_version = 1
    if runtime is not None:
        runtime.apply_config(state["config"])
    return {"loaded": config_version is not None, "version": config_version, "config": state["config"]}
state: dict[str, Any] = {
    "engine_state": "STOPPED",
    "mode": "BINANCE_FUTURES_DEMO_ONLY",
    "config": {
        "risk_per_trade_pct": 0.5,
        "max_daily_loss_pct": 1.0,
        "max_open_positions": 10,
        "max_leverage": 3,  # legacy paper-risk cap; synchronized with requested_leverage for older clients
        "requested_leverage": 3,
        "max_total_exposure_pct": 10.0,
        "max_position_notional_pct": 10.0,
        "enforce_single_position_notional": True,
        "enforce_total_exposure": True,
        "max_total_open_risk_pct": 0.5,
        "max_trades_per_day": 3,
        "max_consecutive_losses": 2,
        "initial_stop_loss_pct": 1.0,
        "min_risk_reward": 1.5,
        "cooldown_seconds": 300,
        "same_symbol_cooldown_seconds": 120,
        "trailing_stop_enabled": True,
        "trailing_stop_pct": 1.0,
        "trailing_take_profit_enabled": True,
        "trailing_take_profit_activation_pct": 1.0,
        "trailing_take_profit_pct": 0.5,
        "break_even_enabled": True,
        "trading_direction": "BOTH",
        "entry_mode": "AUTONOMOUS_DEMO",
        "execution_environment": "BINANCE_FUTURES_DEMO",
        "demo_auto_execution_enabled": False,
        "live_auto_execution_enabled": False,
        "live_preflight_timeout_seconds": 8.0,
        "min_opportunity_score": 70,
        "min_liquidity_usd": 50000,
        "min_24h_volume_usd": 10000000,
        "scanner_interval_seconds": 30,
        "run_duration_seconds": 604800,
        "max_watchlist_symbols": 30,
        "market_regime_filter_enabled": True,
        "exchange_enabled": {"binance": True, "bybit": False, "delta": False},
        "strategy_enabled": {
            "order_book_imbalance": True,
            "absorption": True,
            "liquidity_zones": True,
            "trade_flow_momentum": True,
            "market_regime": True,
        },
    },
    "watchlist": ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
    "events": [],
    "updated_at": time.time(),
    "autonomous_engine_integrated": True,
}

class ConfigRequest(BaseModel):
    config: dict[str, Any]
class KillSwitchEnableRequest(BaseModel):
    enabled: bool
class WatchlistRequest(BaseModel):
    symbol: str = Field(min_length=3, max_length=20)
class EngineCommandRequest(BaseModel):
    command: str

def _auth(token: str | None):
    expected = os.getenv("CONTROL_API_TOKEN", "")
    if not expected:
        raise HTTPException(status_code=503, detail="CONTROL_API_TOKEN is not configured on the backend. Control actions are disabled.")
    if not token or token != expected:
        raise HTTPException(status_code=401, detail="Invalid or missing control token.")

def _event(event: str, details: dict[str, Any] | None = None):
    row = {"timestamp": time.time(), "event": event, "details": details or {}}
    state["events"].append(row)
    state["events"] = state["events"][-200:]
    state["updated_at"] = row["timestamp"]
    return row

@router.get("/status")
def control_status():
    runtime_status = runtime.status() if runtime else {"connected": False}
    if runtime:
        # Runtime status is authoritative: time-based expiry can stop the loop
        # without a separate operator command.
        state["engine_state"] = runtime_status.get("state", "STOPPED")
        state["mode"] = runtime_status.get("mode", state["mode"])
    return {k: state[k] for k in ("engine_state", "mode", "config", "watchlist", "updated_at", "autonomous_engine_integrated")} | {"config_version": config_version, "config_persisted": config_version is not None, "runtime": runtime_status}

@router.get("/auth-check")
def control_auth_check(x_control_token: str | None = Header(default=None)):
    """Validate operator credentials without mutating runtime or trading state."""
    _auth(x_control_token)
    return {"authenticated": True, "mode": state["mode"], "timestamp": time.time()}

@router.get("/events")
def control_events(limit: int = 100):
    limit = max(1, min(int(limit), 200))
    return {"events": state["events"][-limit:]}

@router.post("/engine")
async def engine_command(request: EngineCommandRequest, x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    command = request.command.upper().strip()
    if command not in {"START", "PAUSE", "RESUME", "STOP", "EMERGENCY_HALT"}:
        raise HTTPException(status_code=400, detail="Unsupported engine command.")
    if runtime is None:
        raise HTTPException(status_code=503, detail="Runtime service is not connected.")
    try:
        if command == "START":
            await runtime.start()
            state["engine_state"] = "RUNNING"
        elif command == "PAUSE":
            runtime.pause()
            state["engine_state"] = "PAUSED"
        elif command == "RESUME":
            runtime.resume()
            state["engine_state"] = "RUNNING"
        elif command == "EMERGENCY_HALT":
            selected_environment_check = getattr(runtime, "_selected_execution_is_live", None)
            selected_live = (
                bool(selected_environment_check())
                if callable(selected_environment_check)
                else (getattr(runtime, "config", {}) or {}).get("execution_environment") == "BINANCE_FUTURES_LIVE"
            )
            if selected_live:
                live_ledger = getattr(runtime, "live_risk_ledger", None)
                if live_ledger is None or getattr(runtime, "live_schema_isolation_certified", False) is not True:
                    raise RuntimeError("LIVE_PERSISTENT_KILL_SWITCH_UNAVAILABLE_OR_SCHEMA_UNCERTIFIED")
                result = live_ledger.set_kill_switch(True, "OPERATOR_EMERGENCY_HALT")
            else:
                risk_engine = getattr(runtime, "risk_engine", None)
                result = risk_engine.set_kill_switch(True, "OPERATOR_EMERGENCY_HALT") if risk_engine else {"active":True,"reason":"OPERATOR_EMERGENCY_HALT"}
            repository=getattr(runtime,"repository",None)
            persisted=False
            if repository and hasattr(repository,"engine_state"):
                try: persisted=await repository.engine_state(mode=state["mode"],status=str(runtime.status().get("state","STOPPED")).lower(),execution_enabled=False,state={"risk_kill_switch":result,"mode":state["mode"]})
                except Exception: persisted=False
            # Keep the scan/mark loop alive so existing paper positions continue
            # to receive simulated price updates and exit management. New entries are blocked.
            state["engine_state"] = runtime.status().get("state", "STOPPED")
        else:
            await runtime.stop()
            state["engine_state"] = "STOPPED"

        # Persist explicit operator intent so a Render process restart can
        # restore only a still-valid RUNNING session. PAUSE and STOP are not
        # eligible for automatic restart.
        repository = getattr(runtime, "repository", None)
        if repository is None or not hasattr(repository, "save_runtime_session"):
            if command == "START":
                await runtime.stop()
                raise HTTPException(status_code=503, detail="Durable runtime-session storage is unavailable; session was stopped.")
        else:
            try:
                persisted = await repository.save_runtime_session(
                    runtime.session_snapshot(),
                    status=str(runtime.status().get("state", "STOPPED")).lower(),
                )
            except Exception:
                persisted = False
            if not persisted and command == "START":
                await runtime.stop()
                state["engine_state"] = "STOPPED"
                raise HTTPException(status_code=503, detail="Could not persist the runtime session; session was stopped to prevent an unrecoverable run.")
            if not persisted:
                logger.error("Could not persist runtime session after %s; automatic restart intent may be stale", command)
        _event("engine_command_applied", {"command": command})
        return {"applied": True, "command": command, "engine_state": state["engine_state"], "risk_kill_switch_persisted": persisted if command == "EMERGENCY_HALT" else None, "runtime": runtime.status()}
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

@router.put("/config")
async def update_config(request: ConfigRequest, x_control_token: str | None = Header(default=None)):
    global config_version
    _auth(x_control_token)
    allowed = set(state["config"])
    numeric_limits = {
        "risk_per_trade_pct": (0.01, 5), "max_daily_loss_pct": (0.1, 20),
        "max_open_positions": (1, 10), "same_symbol_cooldown_seconds": (0, 3600), "max_leverage": (1, 5), "requested_leverage": (1, 125),
        "max_total_exposure_pct": (1, 100), "max_position_notional_pct": (1, 100), "max_total_open_risk_pct": (0.1, 20), "max_trades_per_day": (1, 500),
        "max_consecutive_losses": (1, 20), "initial_stop_loss_pct": (0.05, 20), "min_risk_reward": (0.1, 20),
        "cooldown_seconds": (0, 86400), "trailing_stop_pct": (0.05, 50),
        "trailing_take_profit_activation_pct": (0.05, 50), "trailing_take_profit_pct": (0.05, 50),
        "min_opportunity_score": (0, 100), "min_liquidity_usd": (0, 10000000000),
        "min_24h_volume_usd": (0, 10000000000), "scanner_interval_seconds": (5, 600),
        "max_watchlist_symbols": (1, 200), "live_preflight_timeout_seconds": (1, 15),
    }
    enum_choices = {
        "trading_direction": {"LONG", "SHORT", "BOTH"},
        "entry_mode": {"AUTONOMOUS_DEMO", "AUTONOMOUS_LIVE"},
        "execution_environment": {"BINANCE_FUTURES_DEMO", "BINANCE_FUTURES_LIVE"},
    }
    for key, value in request.config.items():
        if key not in allowed:
            raise HTTPException(status_code=400, detail=f"Unknown configuration field: {key}")
        if key in enum_choices:
            if not isinstance(value, str) or value not in enum_choices[key]:
                raise HTTPException(status_code=422, detail=f"Invalid value for {key}.")
        elif key in {"strategy_enabled", "exchange_enabled"}:
            current_keys = set(state["config"][key])
            if not isinstance(value, dict) or set(value) - current_keys or any(not isinstance(v, bool) for v in value.values()):
                raise HTTPException(status_code=422, detail=f"{key} must contain known keys with boolean values.")
        elif key == "run_duration_seconds":
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not float(value).is_integer() or int(value) not in {3600, 7200, 86400, 604800}:
                raise HTTPException(status_code=422, detail="run_duration_seconds must be 3600 (1 hour), 7200 (2 hours), 86400 (24 hours), or 604800 (7 days).")
        elif key.endswith("_enabled") or key in {"enforce_single_position_notional", "enforce_total_exposure"}:
            if not isinstance(value, bool):
                raise HTTPException(status_code=422, detail=f"{key} must be boolean.")
        else:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise HTTPException(status_code=422, detail=f"{key} must be numeric.")
            if key == "requested_leverage" and not float(value).is_integer():
                raise HTTPException(status_code=422, detail="requested_leverage must be a whole-number multiplier.")
            if key in numeric_limits and not numeric_limits[key][0] <= float(value) <= numeric_limits[key][1]:
                raise HTTPException(status_code=422, detail=f"{key} must be between {numeric_limits[key][0]} and {numeric_limits[key][1]}.")
    if "exchange_enabled" in request.config:
        value = request.config["exchange_enabled"]
        known = set(state["config"]["exchange_enabled"])
        if not isinstance(value, dict) or set(value) - known or any(not isinstance(v, bool) for v in value.values()):
            raise HTTPException(status_code=422, detail="exchange_enabled must contain known exchange keys with boolean values.")
    next_config = dict(state["config"])
    for key, value in request.config.items():
        if key in {"strategy_enabled", "exchange_enabled"}:
            next_config[key] = {**next_config[key], **value}
        else:
            next_config[key] = value
    # Backward compatibility: the currently installed mobile UI submits
    # max_leverage. Mirror it into the Demo-specific requested_leverage field
    # unless a newer client explicitly sends requested_leverage.
    if "max_leverage" in request.config and "requested_leverage" not in request.config:
        next_config["requested_leverage"] = int(request.config["max_leverage"])
    if next_config.get("demo_auto_execution_enabled") is True and (next_config.get("entry_mode") != "AUTONOMOUS_DEMO" or next_config.get("execution_environment") != "BINANCE_FUTURES_DEMO"):
        raise HTTPException(status_code=422, detail="Autonomous Demo execution requires the Demo environment and AUTONOMOUS_DEMO entry mode.")
    if next_config.get("live_auto_execution_enabled") is True and (next_config.get("entry_mode") != "AUTONOMOUS_LIVE" or next_config.get("execution_environment") != "BINANCE_FUTURES_LIVE"):
        raise HTTPException(status_code=422, detail="Autonomous Live execution requires the Live environment and AUTONOMOUS_LIVE entry mode.")
    if next_config.get("entry_mode") == "AUTONOMOUS_LIVE" and next_config.get("execution_environment") != "BINANCE_FUTURES_LIVE":
        raise HTTPException(status_code=422, detail="AUTONOMOUS_LIVE requires the Binance Futures Live environment.")
    if next_config.get("entry_mode") == "AUTONOMOUS_DEMO" and next_config.get("execution_environment") != "BINANCE_FUTURES_DEMO":
        raise HTTPException(status_code=422, detail="AUTONOMOUS_DEMO requires the Binance Futures Demo environment.")
    if next_config.get("execution_environment") == "BINANCE_FUTURES_LIVE":
        if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
            raise HTTPException(status_code=423, detail="Binance Live environment selection is locked until the Live execution router is certified.")
    if next_config.get("entry_mode") == "AUTONOMOUS_LIVE" and next_config.get("live_auto_execution_enabled") is not True:
        # Selecting the Live strategy mode alone does not enable orders; the
        # server flag, independent kill switch and explicit arm gate still apply.
        pass
    if next_config.get("entry_mode") == "AUTONOMOUS_DEMO" and next_config.get("exchange_enabled", {}).get("binance") is not True:
        raise HTTPException(status_code=422, detail="Binance feed must remain enabled in AUTONOMOUS_DEMO entry mode.")
    if config_store is None:
        raise HTTPException(status_code=503, detail="Supabase operator configuration storage is unavailable; settings were not changed.")
    old_environment = state["config"].get("execution_environment", "BINANCE_FUTURES_DEMO")
    environment_changed = next_config.get("execution_environment", old_environment) != old_environment
    if environment_changed and runtime is not None:
        try:
            await runtime.switch_market_data_environment(next_config["execution_environment"])
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    async with _config_lock:
        try:
            rows = await config_store.select(
                "strategy_config", columns="id,version,is_active",
                filters={"is_active": "eq.true"}, limit=20, order="version.desc"
            )
            latest_version = max([int(row.get("version", 0)) for row in rows] + [int(config_version or 0)])
            next_version = latest_version + 1
            await config_store.insert("strategy_config", {
                "version": next_version, "config": next_config,
                "is_active": True, "created_by": "operator_control"
            })
            state["config"].clear()
            state["config"].update(next_config)
            state["mode"] = "BINANCE_FUTURES_LIVE" if next_config.get("execution_environment") == "BINANCE_FUTURES_LIVE" else "BINANCE_FUTURES_DEMO_ONLY"
            config_version = next_version
            # Deactivation is cleanup only: version.desc makes the newly inserted
            # record authoritative even if an older-row PATCH fails.
            for row in rows:
                if row.get("id"):
                    try:
                        await config_store.update(
                            "strategy_config", {"is_active": False},
                            filters={"id": f"eq.{row['id']}"}
                        )
                    except Exception as cleanup_exc:
                        logger.warning("Could not deactivate older config version %s: %s", row.get("version"), type(cleanup_exc).__name__)
        except Exception as exc:
            if environment_changed and runtime is not None:
                try:
                    await runtime.switch_market_data_environment(old_environment)
                except Exception:
                    logger.exception("Could not restore prior market-data environment after config persistence failure")
            raise HTTPException(status_code=503, detail=f"Could not persist operator configuration; settings were not applied ({type(exc).__name__}).") from exc
    if runtime is not None:
        runtime.apply_config(state["config"])
# Runtime session recovery is persisted only when the concrete runtime supports it.
        status_method = getattr(runtime, "status", None)
        snapshot_method = getattr(runtime, "session_snapshot", None)
        if callable(status_method) and callable(snapshot_method) and status_method().get("state") == "RUNNING":
            repository = getattr(runtime, "repository", None)
            if repository and hasattr(repository, "save_runtime_session"):
                try:
                    await repository.save_runtime_session(snapshot_method(), status="running")
                except Exception:
                    logger.exception("Could not refresh persisted session expiry after configuration update")
    _event("configuration_updated", {"version": config_version, "fields": sorted(request.config.keys())})
    return {"accepted": True, "config": state["config"], "config_version": config_version, "persisted": True, "message": "Configuration version saved to Supabase and applied to the running decision runtime. The selected Binance environment remains subject to its independent execution and risk gates."}

@router.put("/risk/kill-switch/enabled")
async def set_persistent_kill_switch_enabled(request: KillSwitchEnableRequest, x_control_token: str | None = Header(default=None)):
    """Operator master switch for automatic persistent Demo kill-switch activation."""
    _auth(x_control_token)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Runtime service is not connected.")
    demo_ledger = getattr(runtime, "demo_risk_ledger", None)
    if demo_ledger is None or getattr(runtime, "demo_risk_storage_ready", False) is not True:
        raise HTTPException(status_code=503, detail="Verified PostgreSQL Demo risk storage is unavailable; the persistent kill-switch setting was not changed.")
    setter = getattr(demo_ledger, "set_kill_switch_enabled", None)
    if not callable(setter):
        raise HTTPException(status_code=503, detail="Backend database migration for operator-controlled persistent kill switch is not installed.")
    try:
        result = setter(bool(request.enabled))
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Could not persist the operator's persistent kill-switch setting.") from exc

    # The legacy in-memory paper halt mirrors the persistent Demo latch. Clear
    # that mirror on either toggle so it cannot remain as a second hidden gate.
    engine = getattr(runtime, "risk_engine", None)
    if engine is not None:
        engine.set_kill_switch(False, "PERSISTENT_KILL_SWITCH_CONTROLLED_BY_OPERATOR")
    # Clear the legacy persisted mirror as well, so re-enabling the master
    # switch later cannot resurrect an old paper halt after a process restart.
    repository = getattr(runtime, "repository", None)
    if repository is not None and hasattr(repository, "engine_state"):
        try:
            mirrored = await repository.engine_state(
                status=str(runtime.status().get("state", "STOPPED")).lower(),
                execution_enabled=False,
                state={"risk_kill_switch": {"active": False, "reason": None}},
            )
        except Exception:
            mirrored = False
        if not mirrored:
            raise HTTPException(status_code=503, detail="The persistent toggle was saved, but the legacy in-memory halt mirror could not be cleared durably.")
    _event("persistent_demo_kill_switch_enabled" if request.enabled else "persistent_demo_kill_switch_disabled",
           {"enabled": bool(request.enabled), "ledger": result})
    return {"updated": True, "persisted": True, "enabled": bool(result.get("enabled", request.enabled)),
            "kill_switch": result,
            "message": "Persistent Demo kill switch is armed; configured automatic triggers may activate it." if request.enabled
                       else "Persistent Demo kill switch is disabled and any active persistent halt/cooldown has been cleared. Order-level SL/TP protection and fill reconciliation remain enforced."}


@router.post("/risk/kill-switch/activate")
async def activate_risk_kill_switch(x_control_token: str | None = Header(default=None)):
    """Persistently block new Binance Demo entries from the operator control panel."""
    _auth(x_control_token)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Runtime service is not connected.")
    engine = getattr(runtime, "risk_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="Risk engine is not connected.")

    demo_ledger = getattr(runtime, "demo_risk_ledger", None)
    if demo_ledger is None or getattr(runtime, "demo_risk_storage_ready", False) is not True:
        # Preserve fail-closed behavior when durable state cannot be checked.
        engine.set_kill_switch(True, "OPERATOR_CONTROL_PANEL_PERSISTENT_HALT_STORAGE_UNAVAILABLE")
        raise HTTPException(status_code=503, detail="Verified PostgreSQL Demo risk storage is unavailable; halt is active in memory but persistence could not be confirmed.")
    try:
        switch_status = demo_ledger.kill_switch_status() if callable(getattr(demo_ledger, "kill_switch_status", None)) else {"enabled": True}
        if switch_status.get("enabled", True) is False:
            result = engine.set_kill_switch(False, "PERSISTENT_KILL_SWITCH_DISABLED_BY_OPERATOR")
            return {"activated": False, "persisted": True, "enabled": False,
                    "kill_switch": result, "demo_kill_switch": switch_status}
        # Activate in memory first so a storage outage cannot leave entries enabled.
        result = engine.set_kill_switch(True, "OPERATOR_CONTROL_PANEL_PERSISTENT_HALT")
        demo_result = demo_ledger.set_kill_switch(True, "OPERATOR_CONTROL_PANEL_PERSISTENT_HALT")
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Could not persist the Demo kill switch; execution remains fail-closed.") from exc

    repository = getattr(runtime, "repository", None)
    if not repository or not hasattr(repository, "engine_state"):
        raise HTTPException(status_code=503, detail="Persistent operator risk-control storage is unavailable; Demo kill switch remains active.")
    try:
        persisted = await repository.engine_state(
            status=str(runtime.status().get("state", "STOPPED")).lower(),
            execution_enabled=False,
            state={"risk_kill_switch": result},
        )
    except Exception:
        persisted = False
    if not persisted:
        raise HTTPException(status_code=503, detail="Could not persist operator halt state; Demo kill switch remains active.")
    _event("persistent_demo_kill_switch_activated", {"paper": result, "demo": demo_result})
    return {"activated": True, "persisted": True, "kill_switch": result, "demo_kill_switch": demo_result}


@router.post("/risk/kill-switch/reset")
async def reset_risk_kill_switch(x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Runtime service is not connected.")

    demo_ledger=getattr(runtime,"demo_risk_ledger",None)
    if demo_ledger is not None:
        if getattr(runtime,"demo_risk_storage_ready",False) is not True:
            raise HTTPException(status_code=503,detail="Verified PostgreSQL Demo risk storage is unavailable; reset is blocked.")
        status_reader=getattr(demo_ledger,"kill_switch_status",None)
        if callable(status_reader):
            try:
                current_kill=status_reader()
            except Exception as exc:
                raise HTTPException(status_code=503,detail="Could not verify the persistent Demo kill switch; reset is blocked.") from exc
        else:
            # Legacy/test adapters without the cooldown API use the existing
            # strict generic reset path; they cannot request an early release.
            current_kill={}

        # Special early release: this endpoint may clear only the exact
        # consecutive-loss cooldown reason, never another simultaneous halt.
        if current_kill.get("reason") == "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED":
            stream_monitor=getattr(runtime,"demo_user_stream_monitor",None)
            if stream_monitor is not None and getattr(stream_monitor,"connected",False) is not True:
                raise HTTPException(status_code=409,detail="Binance Demo private user stream is not connected; consecutive-loss cooldown remains active.")
            try:
                readiness=demo_ledger.cooldown_release_readiness()
            except Exception as exc:
                raise HTTPException(status_code=503,detail="Could not verify active Demo orders and protective orders; cooldown release is blocked.") from exc
            if readiness.get("ready") is not True:
                raise HTTPException(status_code=409,detail={
                    "message":"Resolve outstanding orders and verify SL/TP protection before releasing the consecutive-loss cooldown.",
                    "release_readiness":readiness,
                })
            try:
                demo_reset=demo_ledger.release_consecutive_loss_cooldown(automatic=False)
            except Exception as exc:
                raise HTTPException(status_code=409,detail="The persistent consecutive-loss cooldown could not be released; all other safety halts remain in force.") from exc
            _event("consecutive_loss_cooldown_released_early", {"demo":demo_reset})
            return {"reset":True,"persisted":True,"early_unlock":True,
                    "kill_switch":demo_reset,"demo_kill_switch":demo_reset,
                    "engine_state":runtime.status().get("state","UNKNOWN")}

    if runtime.status().get("state") != "STOPPED":
        raise HTTPException(status_code=409, detail="Stop the runtime before resetting a non-cooldown emergency risk halt.")
    engine=getattr(runtime,"risk_engine",None)
    if engine is None:
        raise HTTPException(status_code=503, detail="Risk engine is not connected.")
    repository=getattr(runtime,"repository",None)
    if not repository or not hasattr(repository,"engine_state"):
        raise HTTPException(status_code=503, detail="Persistent risk-control storage is unavailable; kill switch remains active.")

    demo_reset=None
    if demo_ledger is not None:
        try:
            ledger_status=demo_ledger.status()
        except Exception as exc:
            raise HTTPException(status_code=503,detail="Could not verify the persistent Demo risk ledger; reset is blocked.") from exc
        if int(ledger_status.get("active_reservations",0)) != 0 or int(ledger_status.get("open_positions",0)) != 0:
            raise HTTPException(status_code=409,detail="Active Demo reservations or positions remain; persistent kill switch cannot be reset.")
        try:
            demo_reset=demo_ledger.set_kill_switch(False,"OPERATOR_RESET_AFTER_VERIFIED_RECONCILIATION")
        except Exception as exc:
            raise HTTPException(status_code=503,detail="Persistent Demo kill-switch reset failed; execution remains blocked.") from exc

    try:
        persisted=await repository.engine_state(status="stopped",execution_enabled=False,state={"risk_kill_switch":{"active":False,"reason":None}})
    except Exception:
        persisted=False
    if not persisted:
        if demo_ledger is not None:
            try:
                demo_ledger.set_kill_switch(True,"OPERATOR_RESET_PERSISTENCE_FAILED")
            except Exception:
                pass
        raise HTTPException(status_code=503,detail="Could not persist risk halt reset; kill switch remains active.")
    result=engine.set_kill_switch(False)
    _event("risk_kill_switch_reset", {"paper":result,"demo":demo_reset})
    return {"reset":True,"persisted":True,"kill_switch":result,"demo_kill_switch":demo_reset,"engine_state":state["engine_state"]}

@router.post("/watchlist/add")
def watchlist_add(request: WatchlistRequest, x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    symbol = request.symbol.upper().strip()
    if not symbol.replace("USDT", "").isalnum():
        raise HTTPException(status_code=422, detail="Symbol must contain letters/numbers and optional USDT suffix.")
    if symbol not in state["watchlist"]:
        if len(state["watchlist"]) >= int(state["config"]["max_watchlist_symbols"]):
            raise HTTPException(status_code=422, detail="Watchlist capacity limit reached.")
        state["watchlist"].append(symbol)
        if runtime is not None: runtime.set_watchlist(state["watchlist"])
        _event("watchlist_added", {"symbol": symbol})
    return {"watchlist": state["watchlist"]}

@router.post("/watchlist/remove")
def watchlist_remove(request: WatchlistRequest, x_control_token: str | None = Header(default=None)):
    _auth(x_control_token)
    symbol = request.symbol.upper().strip()
    if symbol in state["watchlist"]:
        state["watchlist"].remove(symbol)
        if runtime is not None: runtime.set_watchlist(state["watchlist"])
        _event("watchlist_removed", {"symbol": symbol})
    return {"watchlist": state["watchlist"]}
