from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_targeted_protection_recovery_worker_is_retired():
    service_source = (ROOT / "app" / "execution" / "order_service.py").read_text(encoding="utf-8")
    runtime_source = (ROOT / "app" / "main.py").read_text(encoding="utf-8")
    pressure_source = (ROOT / "app" / "services" / "pressure_scalper.py").read_text(encoding="utf-8")

    assert "reconcile_unknown_protections" not in service_source
    assert "reconcile_unknown_protections" not in runtime_source
    assert "reconcile_unknown_protections" not in pressure_source
    assert "PRESSURE_SCALER_RESTART_PROTECTION_UNVERIFIED" not in pressure_source or "PRESSURE_SCALPER_RESTART_PROTECTION_UNVERIFIED" in pressure_source
