import base64
import json

import httpx
import pytest

from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError
from app.execution.risk_ledger import RiskLimits


def service_role_jwt():
    payload = base64.urlsafe_b64encode(json.dumps({"role": "service_role"}).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def test_rejects_missing_or_non_server_credentials():
    with pytest.raises(PostgresRiskLedgerError, match="service-role"):
        PostgresRiskLedger(url="https://example.supabase.co", key="anon-key")
    with pytest.raises(PostgresRiskLedgerError, match="service-role"):
        PostgresRiskLedger(url="", key="sb_secret_test")


@pytest.mark.parametrize("credential", ["sb_secret_test_secret", service_role_jwt()])
def test_accepts_server_only_credentials(credential):
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[{
        "singleton_id": 1,
        "kill_switch_active": True,
        "kill_switch_reason": "SAFE_DEFAULT_UNINITIALIZED",
        "updated_ms": 0,
    }])))
    ledger = PostgresRiskLedger(url="https://example.supabase.co", key=credential, client=client)
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.kill_switch_status()["reason"] == "SAFE_DEFAULT_UNINITIALIZED"
    client.close()


def test_atomic_reservation_uses_server_side_transactional_rpc():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={
            "idempotency_key": "stage61-test",
            "client_order_id": "stage61-client",
            "status": "RESERVED",
            "notional": 1000.0,
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    result = ledger.reserve_entry(
        idempotency_key="stage61-test",
        client_order_id="stage61-client",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=12000,
        limits=RiskLimits(enforce_single_position_notional=False, enforce_total_exposure=False),
    )
    assert result["status"] == "RESERVED"
    assert seen["path"].endswith("/rpc/execution_risk_reserve_entry")
    assert seen["payload"]["p_payload"]["idempotency_key"] == "stage61-test"
    assert seen["payload"]["p_payload"]["max_total_exposure_pct"] == 100.0
    assert seen["payload"]["p_payload"]["max_position_notional_pct"] == 10.0
    assert seen["payload"]["p_payload"]["enforce_single_position_notional"] is False
    assert seen["payload"]["p_payload"]["enforce_total_exposure"] is False
    client.close()


def test_lifecycle_transitions_use_single_transactional_rpc():
    calls = []

    def handler(request):
        calls.append((request.url.path, json.loads(request.content)))
        return httpx.Response(200, json={"status": "OPEN", "idempotency_key": "position-1"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    ledger.record_fill(
        "position-1",
        fill_id="fill-1",
        quantity=0.01,
        notional=1000,
        order_id="exchange-1",
    )
    assert calls[0][0].endswith("/rpc/execution_risk_transition")
    assert calls[0][1]["p_payload"]["action"] == "record_fill"
    assert calls[0][1]["p_payload"]["fill_id"] == "fill-1"
    client.close()


def test_database_http_failure_is_fail_closed():
    def handler(_request):
        return httpx.Response(503, text="database unavailable")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    with pytest.raises(PostgresRiskLedgerError, match="rejected the request"):
        ledger.kill_switch_status()
    client.close()


def test_simulated_position_store_loads_and_upserts_only_paper_records():
    calls = []

    def handler(request):
        calls.append(request)
        if request.method == "GET":
            return httpx.Response(200,json=[{
                "position_id":"p65_test",
                "symbol":"BTCUSDT",
                "status":"OPEN_SIMULATED",
                "updated_ms":1234,
                "payload":{
                    "position_id":"p65_test","symbol":"BTCUSDT",
                    "status":"OPEN_SIMULATED","mode":"PAPER_ONLY","updated_at_ms":1234
                }
            }])
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(url="https://example.supabase.co",key="sb_secret_test_secret",client=client)
    rows = ledger.load_simulated_positions()
    assert rows[0]["position_id"] == "p65_test"
    ledger.save_simulated_position(rows[0])
    assert calls[0].method == "GET"
    assert calls[0].url.path.endswith("/phase6_simulated_positions")
    assert calls[1].method == "POST"
    assert calls[1].url.params.get("on_conflict") == "position_id"
    assert calls[1].headers.get("Prefer") == "resolution=merge-duplicates,return=minimal"
    client.close()


def test_simulated_position_store_rejects_invalid_record():
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(204)))
    ledger = PostgresRiskLedger(url="https://example.supabase.co",key="sb_secret_test_secret",client=client)
    with pytest.raises(PostgresRiskLedgerError,match="record is invalid"):
        ledger.save_simulated_position({"symbol":"BTCUSDT"})
    client.close()


def test_simulated_position_store_rejects_stale_compare_and_swap_update():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200,json=[])

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(url="https://example.supabase.co",key="sb_secret_test_secret",client=client)
    position = {
        "position_id":"p65_stale",
        "symbol":"BTCUSDT",
        "status":"OPEN_SIMULATED",
        "updated_at_ms":2000,
        "mode":"PAPER_ONLY",
    }
    with pytest.raises(PostgresRiskLedgerError,match="Concurrent simulated-position update"):
        ledger.save_simulated_position(position,expected_updated_ms=1000)
    assert calls[0].method == "PATCH"
    assert calls[0].url.params.get("updated_ms") == "eq.1000"
    assert calls[0].headers.get("Prefer") == "return=representation"
    client.close()


def test_verified_protection_rpc_sends_flat_payload_and_exchange_evidence():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={
            "protection_id": "position-1:STOP_LOSS",
            "status": "CONFIRMED",
            "exchange_symbol": "BTCUSDT",
            "exchange_side": "SELL",
            "exchange_type": "STOP_MARKET",
            "exchange_trigger_price": 95000.0,
            "exchange_status": "NEW",
            "verified_position_quantity": 0.01,
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    result = ledger.confirm_protection(
        "position-1:STOP_LOSS",
        exchange_order_id="algo-601",
        exchange_status="NEW",
        verified_values={
            "symbol": "BTCUSDT",
            "side": "SELL",
            "type": "STOP_MARKET",
            "trigger_price": 95000.0,
            "status": "NEW",
            "algo_id": "algo-601",
        },
        position_quantity=0.01,
    )
    assert result["status"] == "CONFIRMED"
    assert seen["path"].endswith("/rpc/execution_risk_confirm_protection_verified")
    payload = seen["payload"]["p_payload"]
    assert payload["protection_id"] == "position-1:STOP_LOSS"
    assert payload["exchange_order_id"] == "algo-601"
    assert payload["verified_values"]["symbol"] == "BTCUSDT"
    assert payload["position_quantity"] == 0.01
    assert "p_payload" not in payload
    client.close()


def test_fill_risk_rebase_uses_transactional_postgres_rpc():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={
            "idempotency_key": "risk-rebase-1",
            "status": "OPEN",
            "entry_price": 101000.0,
            "stop_loss_price": 99990.0,
            "filled_quantity": 0.01,
            "filled_notional": 1010.0,
            "filled_risk_cash": 10.180396,
            "risk_breach": [],
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co", key="sb_secret_test_secret", client=client,
    )
    result = ledger.rebase_filled_position_risk(
        "risk-rebase-1", entry_price=101000, stop_loss_price=99990, now_ms=123456789,
    )
    assert result["status"] == "OPEN"
    assert seen["path"].endswith("/rpc/execution_risk_rebase_filled_position")
    assert seen["payload"]["p_payload"] == {
        "key": "risk-rebase-1",
        "entry_price": 101000.0,
        "stop_loss_price": 99990.0,
        "now_ms": 123456789,
    }
    client.close()


def test_fill_risk_rebase_maps_database_risk_breach_to_reservation_rejected():
    def handler(request):
        return httpx.Response(400, json={"message": "POST_FILL_STOP_REBASE_RISK_BREACH:PER_TRADE_RISK_LIMIT_BREACHED_AFTER_STOP_REBASE"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co", key="sb_secret_test_secret", client=client,
    )
    from app.execution.risk_ledger import ReservationRejected
    with pytest.raises(ReservationRejected, match="POST_FILL_STOP_REBASE_RISK_BREACH"):
        ledger.rebase_filled_position_risk(
            "risk-rebase-1", entry_price=101000, stop_loss_price=90000,
        )
    client.close()

def test_status_uses_utc_day_filter_and_retains_active_reservations():
    calls = []

    # 2026-12-12 04:10 UTC; the query must begin at 2026-12-12 00:00 UTC.
    now_ms = 1797048600000
    expected_day_start_ms = 1797033600000

    def handler(request):
        calls.append(request)
        if request.url.path.endswith("/execution_risk_reservations"):
            return httpx.Response(200, json=[
                {"idempotency_key": "active-open", "status": "OPEN", "symbol": "BTCUSDT"},
                {"idempotency_key": "active-reserved", "status": "RESERVED", "symbol": "ETHUSDT"},
            ])
        if request.url.path.endswith("/execution_risk_closed_trades"):
            return httpx.Response(200, json=[
                {"symbol": "BTCUSDT", "net_pnl": 12.5, "closed_ms": expected_day_start_ms + 1000},
            ])
        if request.url.path.endswith("/execution_risk_control_state"):
            return httpx.Response(200, json=[{
                "singleton_id": 1,
                "kill_switch_active": False,
                "kill_switch_reason": None,
                "updated_ms": now_ms,
            }])
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    snapshot = ledger.status(now_ms=now_ms)

    closed_request = next(r for r in calls if r.url.path.endswith("/execution_risk_closed_trades"))
    assert closed_request.url.params["closed_ms"] == f"gte.{expected_day_start_ms}"
    assert closed_request.url.params["order"] == "closed_ms.asc"
    assert snapshot["active_reservations"] == 2
    assert snapshot["open_positions"] == 1
    assert {row["idempotency_key"] for row in snapshot["reservations"]} == {
        "active-open", "active-reserved",
    }
    assert snapshot["closed_trades"][0]["net_pnl"] == 12.5
    assert snapshot["kill_switch"]["active"] is False
    client.close()
