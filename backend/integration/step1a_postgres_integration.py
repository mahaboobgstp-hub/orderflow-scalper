"""Real PostgreSQL integration tests for the Step 1A reservation migration.

Runs only against the disposable PostgreSQL service started by GitHub Actions.
Applies the repository's base ledger and lifecycle migrations before the Manual
Demo isolation and Step 1A migrations. Position state is advanced through the
same transactional RPC used by the backend, never by direct status updates.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "supabase/migrations"
BASE = MIGRATIONS / "20261203043232_stage6_1_demo_risk_ledger.sql"
LIFECYCLE = MIGRATIONS / "20261203050000_stage6_1_lifecycle_transition_rpc.sql"
CLEAR_KILL_SWITCH = MIGRATIONS / "20261203051000_stage6_1_allow_cleared_kill_switch_reason.sql"
MANUAL_ISOLATION = MIGRATIONS / "20261209120000_isolate_manual_demo_from_autonomous_kill_switch.sql"
STEP_1A = MIGRATIONS / "20261209150000_manual_demo_same_direction_reservations.sql"
MANUAL_GROUP_CLOSE = MIGRATIONS / "20261209180000_manual_demo_atomic_group_close.sql"
DSN = os.environ["TEST_DATABASE_URL"]
NOW_MS = 1796800000000


def connect():
    return psycopg.connect(DSN, row_factory=dict_row)


def run_sql_file(path):
    with connect() as conn:
        conn.execute(path.read_text(), prepare=False)


def setup():
    # Supabase roles are represented locally so the migration's grants and
    # privilege assertions are exercised against a real PostgreSQL catalog.
    with connect() as conn:
        conn.execute("""
        do $$ begin
          if not exists (select 1 from pg_roles where rolname='anon') then create role anon nologin; end if;
          if not exists (select 1 from pg_roles where rolname='authenticated') then create role authenticated nologin; end if;
          if not exists (select 1 from pg_roles where rolname='service_role') then create role service_role nologin bypassrls; end if;
        end $$;
        """)
    run_sql_file(BASE)
    run_sql_file(LIFECYCLE)
    run_sql_file(CLEAR_KILL_SWITCH)
    run_sql_file(MANUAL_ISOLATION)
    run_sql_file(STEP_1A)
    run_sql_file(MANUAL_GROUP_CLOSE)


def payload(key, symbol="BTCUSDT", side="BUY", qty=10, entry=100, mode="MANUAL_DEMO"):
    stop = 99 if side == "BUY" else 101
    return {
        "idempotency_key": key, "client_order_id": "client_" + key,
        "symbol": symbol, "side": side, "quantity": qty,
        "entry_price": entry, "stop_loss_price": stop,
        "fee_rate": 0.0004, "equity": 10000, "leverage": 2,
        "execution_mode": mode, "max_position_notional_pct": 50,
        "max_risk_per_trade_pct": 0.5, "max_leverage": 20,
        "now_ms": NOW_MS,
    }


def reserve(p):
    with connect() as conn:
        conn.execute("set role service_role")
        return conn.execute(
            "select public.execution_risk_reserve_entry(%s::jsonb) as result",
            (Jsonb(p),),
        ).fetchone()["result"]


def transition(p):
    with connect() as conn:
        conn.execute("set role service_role")
        return conn.execute(
            "select public.execution_risk_transition(%s::jsonb) as result",
            (Jsonb(p),),
        ).fetchone()["result"]


def promote_to_open(key):
    # Use the same fill transition the backend uses. This exercises the
    # reservation -> fill -> OPEN path and its database-side risk checks.
    with connect() as conn:
        row = conn.execute(
            "select quantity, notional from public.execution_risk_reservations where idempotency_key=%s",
            (key,),
        ).fetchone()
    assert row is not None, f"Missing reservation {key}"
    return transition({
        "action": "record_fill",
        "key": key,
        "fill_id": "fill_" + key,
        "quantity": row["quantity"],
        "notional": row["notional"],
        "order_id": "exchange_" + key,
        "now_ms": NOW_MS + 1,
    })


def expect_error(p, expected):
    try:
        reserve(p)
    except psycopg.Error as exc:
        assert expected in str(exc), f"Expected {expected}, got {exc}"
        return
    raise AssertionError(f"Expected PostgreSQL error {expected}")


def test_same_direction_addon_and_idempotency():
    one = reserve(payload("same_a"))
    assert one["execution_mode"] == "MANUAL_DEMO"
    assert promote_to_open("same_a")["status"] == "OPEN"

    two_payload = payload("same_b", qty=10)
    two = reserve(two_payload)
    assert two["status"] == "RESERVED"
    assert reserve(two_payload)["idempotency_key"] == "same_b"
    assert promote_to_open("same_b")["status"] == "OPEN"

    with connect() as conn:
        totals = conn.execute("""
          select count(*) as positions, sum(filled_notional) as aggregate_notional
          from public.execution_risk_reservations
          where symbol='BTCUSDT' and execution_mode='MANUAL_DEMO' and status='OPEN'
        """).fetchone()
    assert totals["positions"] == 2
    assert totals["aggregate_notional"] == 2000.0


def test_aggregate_position_cap():
    reserve(payload("cap_a", symbol="CAPUSDT", qty=30))
    assert promote_to_open("cap_a")["status"] == "OPEN"
    # Existing $3,000 + proposed $2,500 exceeds the $5,000 aggregate cap.
    expect_error(payload("cap_b", symbol="CAPUSDT", qty=25),
                 "AGGREGATE_POSITION_NOTIONAL_LIMIT_EXCEEDED")


def test_aggregate_position_risk_cap():
    first = payload("risk_cap_a", symbol="RISKCAPUSDT", qty=10)
    first.update({
        "stop_loss_price": 90,
        "max_total_open_risk_pct": 1.5,
        "max_risk_per_trade_pct": 2.0,
    })
    reserve(first)
    assert promote_to_open("risk_cap_a")["status"] == "OPEN"

    second = payload("risk_cap_b", symbol="RISKCAPUSDT", qty=10)
    second.update({
        "stop_loss_price": 90,
        "max_total_open_risk_pct": 1.5,
        "max_risk_per_trade_pct": 2.0,
    })
    expect_error(second, "AGGREGATE_POSITION_RISK_LIMIT_EXCEEDED")


def close_manual_group(p):
    with connect() as conn:
        conn.execute("set role service_role")
        return conn.execute(
            "select public.execution_risk_close_manual_group(%s::jsonb) as result",
            (Jsonb(p),),
        ).fetchone()["result"]


def test_manual_protection_plans_can_be_persisted_before_submission():
    reserve(payload("manual_plan_pre_fill", symbol="PLANUSDT"))
    transition({
        "action":"register_protection","key":"manual_plan_pre_fill",
        "role":"STOP_LOSS","side":"SELL","trigger_price":99,
        "client_order_id":"manual_plan_stop","now_ms":NOW_MS + 2,
    })
    transition({
        "action":"register_protection","key":"manual_plan_pre_fill",
        "role":"TAKE_PROFIT","side":"SELL","trigger_price":101,
        "client_order_id":"manual_plan_take","now_ms":NOW_MS + 3,
    })
    with connect() as conn:
        rows = conn.execute("""
          select role,status from public.execution_risk_protective_orders
          where idempotency_key='manual_plan_pre_fill' order by role
        """).fetchall()
    assert rows == [
        {"role":"STOP_LOSS","status":"PLANNED"},
        {"role":"TAKE_PROFIT","status":"PLANNED"},
    ]


def test_manual_group_close_is_atomic_and_idempotent():
    for key in ("group_close_a", "group_close_b"):
        reserve(payload(key, symbol="GROUPCLOSEUSDT", qty=10))
        assert promote_to_open(key)["status"] == "OPEN"

    request = {
        "symbol": "GROUPCLOSEUSDT",
        "side": "BUY",
        "close_client_order_id": "manual_group_close_1",
        "close_order_id": "exchange_close_1",
        "net_pnl": 12.5,
        "now_ms": NOW_MS + 20,
    }
    result = close_manual_group(request)
    assert result["status"] == "CLOSED"
    assert result["idempotent_replay"] is False
    assert len(result["closed_reservations"]) == 2
    assert {row["status"] for row in result["closed_reservations"]} == {"CLOSED"}

    with connect() as conn:
        rows = conn.execute("""
          select count(*) as closed_count, sum(net_pnl) as total_pnl
          from public.execution_risk_closed_trades
          where idempotency_key in ('group_close_a','group_close_b')
        """).fetchone()
    assert rows["closed_count"] == 2
    assert abs(rows["total_pnl"] - 12.5) < 1e-9

    replay = close_manual_group(request)
    assert replay["status"] == "CLOSED"
    assert replay["idempotent_replay"] is True
    assert len(replay["closed_reservations"]) == 2


def test_opposite_direction_is_rejected():
    reserve(payload("opposite_a", symbol="OPPUSDT"))
    assert promote_to_open("opposite_a")["status"] == "OPEN"
    expect_error(payload("opposite_b", symbol="OPPUSDT", side="SELL"),
                 "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")


def test_unresolved_same_symbol_reservation_is_rejected_and_isolated():
    reserve(payload("unknown_a", symbol="UNKUSDT"))
    unknown = transition({
        "action": "mark_unknown", "key": "unknown_a", "now_ms": NOW_MS + 2,
    })
    assert unknown["status"] == "UNKNOWN"

    # A different symbol can still be reserved in Manual Demo; the unknown
    # order must not flip the autonomous engine's persistent global switch.
    unrelated = reserve(payload("unrelated_a", symbol="OTHERUSDT"))
    assert unrelated["status"] == "RESERVED"
    with connect() as conn:
        control = conn.execute(
            "select kill_switch_active, kill_switch_reason from public.execution_risk_control_state where singleton_id=1"
        ).fetchone()
    assert control["kill_switch_active"] is True
    assert control["kill_switch_reason"] == "SAFE_DEFAULT_UNINITIALIZED"

    expect_error(payload("unknown_b", symbol="UNKUSDT"),
                 "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")


def test_autonomous_same_symbol_reservation_is_rejected():
    transition({"action": "set_kill_switch", "active": False, "now_ms": NOW_MS})
    autonomous = payload("auto_a", symbol="AUTUSDT", mode="AUTONOMOUS_DEMO")
    # Other test cases leave independent Manual Demo positions open; give this
    # autonomous isolation case ample aggregate headroom so it reaches the
    # intended same-symbol conflict assertion.
    autonomous.update({
        "max_total_exposure_pct": 500,
        "max_total_open_risk_pct": 100,
        "max_daily_loss_pct": 100,
    })
    reserve(autonomous)
    assert promote_to_open("auto_a")["status"] == "OPEN"
    expect_error(payload("auto_b", symbol="AUTUSDT"),
                 "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")


def test_concurrent_reservations_are_serialized():
    def attempt(key):
        try:
            reserve(payload(key, symbol="RACEUSDT", qty=30))
            return "accepted"
        except psycopg.Error as exc:
            if "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT" in str(exc):
                return "blocked"
            raise

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, ["race_a", "race_b"]))
    assert sorted(results) == ["accepted", "blocked"], results


def test_service_role_only_execute_permission():
    with connect() as conn:
        row = conn.execute("""
          select has_function_privilege('service_role',
                   'public.execution_risk_reserve_entry(jsonb)','EXECUTE') as service_ok,
                 has_function_privilege('anon',
                   'public.execution_risk_reserve_entry(jsonb)','EXECUTE') as anon_ok,
                 has_function_privilege('authenticated',
                   'public.execution_risk_reserve_entry(jsonb)','EXECUTE') as auth_ok,
                 has_function_privilege('service_role',
                   'public.execution_risk_close_manual_group(jsonb)','EXECUTE') as close_service_ok,
                 has_function_privilege('anon',
                   'public.execution_risk_close_manual_group(jsonb)','EXECUTE') as close_anon_ok,
                 has_function_privilege('authenticated',
                   'public.execution_risk_close_manual_group(jsonb)','EXECUTE') as close_auth_ok
        """).fetchone()
    assert row == {
        "service_ok": True, "anon_ok": False, "auth_ok": False,
        "close_service_ok": True, "close_anon_ok": False, "close_auth_ok": False,
    }, row


if __name__ == "__main__":
    setup()
    tests = [
        test_same_direction_addon_and_idempotency,
        test_aggregate_position_cap,
        test_aggregate_position_risk_cap,
        test_manual_protection_plans_can_be_persisted_before_submission,
        test_manual_group_close_is_atomic_and_idempotent,
        test_opposite_direction_is_rejected,
        test_unresolved_same_symbol_reservation_is_rejected_and_isolated,
        test_autonomous_same_symbol_reservation_is_rejected,
        test_concurrent_reservations_are_serialized,
        test_service_role_only_execute_permission,
    ]
    for test in tests:
        test()
        print(f"PASS {test.__name__}")
    print(f"PASS Step 1A PostgreSQL integration: {len(tests)} tests")
