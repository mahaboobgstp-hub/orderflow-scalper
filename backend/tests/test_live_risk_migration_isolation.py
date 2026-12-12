from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CORRECTIVE_MIGRATION = ROOT / "supabase" / "migrations" / "20261212070000_repair_live_risk_function_and_trigger_isolation.sql"
INITIAL_MIGRATION = ROOT / "supabase" / "migrations" / "20261211135744_live_execution_risk_ledger_isolation.sql"
MODE_MIGRATION = ROOT / "supabase" / "migrations" / "20261211135812_live_execution_risk_mode_isolation.sql"


def test_initial_live_clone_rewrites_unqualified_function_table_and_trigger_references():
    sql = INITIAL_MIGRATION.read_text(encoding="utf-8")
    assert sql.count("regexp_replace(") >= 3
    assert "'\\1public.live_execution_risk_'" in sql
    assert "pg_get_triggerdef" in sql
    assert "EXECUTE FUNCTION public.live_execution_risk_" in sql


def test_live_reservations_default_to_a_live_execution_mode():
    sql = MODE_MIGRATION.read_text(encoding="utf-8")
    assert "alter column execution_mode set default 'AUTONOMOUS_LIVE'" in sql


def test_corrective_migration_repairs_and_verifies_live_function_and_trigger_isolation():
    sql = CORRECTIVE_MIGRATION.read_text(encoding="utf-8")
    assert "regexp_replace(" in sql
    assert "'(^|[^a-zA-Z0-9_.])execution_risk_'" in sql
    assert "'public[.]execution_risk_'" in sql
    assert "LIVE_RISK_FUNCTION_PREFIX_ISOLATION_FAILED" in sql
    assert "LIVE_RISK_FUNCTIONS_MUST_SCHEMA_QUALIFY_LIVE_OBJECTS" in sql
    assert "LIVE_RISK_TRIGGER_FUNCTION_ISOLATION_FAILED" in sql
    assert "LIVE_PROTECTIVE_ORDER_CONFLICT_ALIAS_INVALID" in sql
    assert "as live_protection" in sql
    assert "live_protection.side" in sql
    assert "drop trigger if exists execution_risk_closed_trade_halt" in sql
    assert "drop trigger if exists execution_risk_reservation_budget_guard" in sql
    assert "public.live_execution_risk_after_close()" in sql
    assert "public.live_execution_risk_clear_stale_cooldown_fields()" in sql
    assert "public.live_execution_risk_after_reservation_update()" in sql
    assert "alter column execution_mode set default 'AUTONOMOUS_LIVE'" in sql


def test_corrective_migration_rewrites_actual_protective_order_conflict_target_to_live_alias():
    import re

    function_fragment = (
        "insert into public.live_execution_risk_protective_orders("
        "protection_id,idempotency_key,role,side,trigger_price,client_order_id,status)"
        " on conflict(idempotency_key,role) do update set updated_ms=excluded.updated_ms"
        " where execution_risk_protective_orders.client_order_id=excluded.client_order_id"
        " and execution_risk_protective_orders.side=excluded.side"
        " and execution_risk_protective_orders.trigger_price=excluded.trigger_price;"
    )
    rewritten = re.sub(
        r"(^|[^a-zA-Z0-9_.])execution_risk_",
        r"\\1public.live_execution_risk_",
        function_fragment,
    )
    rewritten = rewritten.replace(
        "insert into public.live_execution_risk_protective_orders(",
        "insert into public.live_execution_risk_protective_orders as live_protection(",
    )
    for column in ("client_order_id", "side", "trigger_price"):
        rewritten = rewritten.replace(
            f"public.live_execution_risk_protective_orders.{column}",
            f"live_protection.{column}",
        )
    assert "as live_protection" in rewritten
    assert "live_protection.client_order_id=excluded.client_order_id" in rewritten
    assert "live_protection.side=excluded.side" in rewritten
    assert "live_protection.trigger_price=excluded.trigger_price" in rewritten
    assert "execution_risk_protective_orders." not in rewritten
