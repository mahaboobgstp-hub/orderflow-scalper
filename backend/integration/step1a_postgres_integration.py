"""Real PostgreSQL integration tests for the Step 1A reservation migration.

Runs only against the disposable PostgreSQL service started by GitHub Actions.
It creates the prerequisite ledger schema from the repository migration, adds the
execution_mode column introduced by the preceding migration, then applies Step 1A.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os
import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "supabase/migrations/20261203043232_stage6_1_demo_risk_ledger.sql"
STEP_1A = ROOT / "supabase/migrations/20261209150000_manual_demo_same_direction_reservations.sql"
DSN = os.environ["TEST_DATABASE_URL"]


def connect():
    return psycopg.connect(DSN, row_factory=dict_row)


def run_sql_file(path):
    with connect() as conn:
        conn.execute(path.read_text(), prepare=False)


def setup():
    with connect() as conn:
        conn.execute("""
        do $$ begin
          if not exists (select 1 from pg_roles where rolname='anon') then create role anon nologin; end if;
          if not exists (select 1 from pg_roles where rolname='authenticated') then create role authenticated nologin; end if;
          if not exists (select 1 from pg_roles where rolname='service_role') then create role service_role nologin bypassrls; end if;
        end $$;
        """)
    run_sql_file(BASE)
    with connect() as conn:
        conn.execute("""
          alter table public.execution_risk_reservations
          add column if not exists execution_mode text not null default 'AUTONOMOUS_DEMO'
          check (execution_mode in ('AUTONOMOUS_DEMO','MANUAL_DEMO'));
        """)
    run_sql_file(STEP_1A)


def payload(key, symbol="BTCUSDT", side="BUY", qty=10, entry=100, mode="MANUAL_DEMO"):
    stop = 99 if side == "BUY" else 101
    return {
        "idempotency_key": key, "client_order_id": "client_" + key,
        "symbol": symbol, "side": side, "quantity": qty,
        "entry_price": entry, "stop_loss_price": stop,
        "fee_rate": 0.0004, "equity": 10000, "leverage": 2,
        "execution_mode": mode, "max_position_notional_pct": 50,
        "max_risk_per_trade_pct": 0.5, "max_leverage": 20,
        "now_ms": 1796800000000,
    }


def reserve(p):
    with connect() as conn:
        conn.execute("set role service_role")
        return conn.execute(
            "select public.execution_risk_reserve_entry(%s::jsonb) as result",
            (psycopg.types.json.Jsonb(p),),
        ).fetchone()["result"]


def promote_to_open(key):
    with connect() as conn:
        conn.execute("""
          update public.execution_risk_reservations
          set status='OPEN', filled_quantity=quantity,
              filled_notional=notional, filled_risk_cash=risk_cash
          where idempotency_key=%s
        """, (key,))


def expect_error(p, expected):
    try:
        reserve(p)
    except psycopg.Error as exc:
        assert expected in str(exc), f"Expected {expected}, got {exc}"
        return
    raise AssertionError(f"Expected PostgreSQL error {expected}")


def test_same_direction_addon_and_idempotency():
    first = payload("same_a")
    one = reserve(first)
    assert one["execution_mode"] == "MANUAL_DEMO"
    promote_to_open("same_a")
    two_payload = payload("same_b", qty=10)
    two = reserve(two_payload)
    assert two["status"] == "RESERVED"
    assert reserve(two_payload)["idempotency_key"] == "same_b"


def test_aggregate_position_cap():
    first = payload("cap_a", symbol="CAPUSDT", qty=30)
    reserve(first)
    promote_to_open("cap_a")
    # Existing $3,000 + proposed $2,500 exceeds the $5,000 aggregate cap.
    expect_error(payload("cap_b", symbol="CAPUSDT", qty=25),
                 "AGGREGATE_POSITION_NOTIONAL_LIMIT_EXCEEDED")


def test_opposite_direction_is_rejected():
    reserve(payload("opposite_a", symbol="OPPUSDT"))
    promote_to_open("opposite_a")
    expect_error(payload("opposite_b", symbol="OPPUSDT", side="SELL"),
                 "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")


def test_unresolved_same_symbol_reservation_is_rejected():
    reserve(payload("unknown_a", symbol="UNKUSDT"))
    with connect() as conn:
        conn.execute("update public.execution_risk_reservations set status='UNKNOWN' where idempotency_key='unknown_a'")
    expect_error(payload("unknown_b", symbol="UNKUSDT"),
                 "SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT")


def test_autonomous_same_symbol_reservation_is_rejected():
    reserve(payload("auto_a", symbol="AUTUSDT", mode="MANUAL_DEMO"))
    promote_to_open("auto_a")
    # Change mode to autonomous to model a pre-existing autonomous reservation.
    with connect() as conn:
        conn.execute("update public.execution_risk_reservations set execution_mode='AUTONOMOUS_DEMO' where idempotency_key='auto_a'")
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
                   'public.execution_risk_reserve_entry(jsonb)','EXECUTE') as auth_ok
        """).fetchone()
    assert row == {"service_ok": True, "anon_ok": False, "auth_ok": False}, row


if __name__ == "__main__":
    setup()
    tests = [
        test_same_direction_addon_and_idempotency,
        test_aggregate_position_cap,
        test_opposite_direction_is_rejected,
        test_unresolved_same_symbol_reservation_is_rejected,
        test_autonomous_same_symbol_reservation_is_rejected,
        test_concurrent_reservations_are_serialized,
        test_service_role_only_execute_permission,
    ]
    for test in tests:
        test()
        print(f"PASS {test.__name__}")
    print(f"PASS Step 1A PostgreSQL integration: {len(tests)} tests")
