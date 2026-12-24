import os

from app.services.live_storage import verify_live_persistent_storage


def test_live_storage_requires_a_real_mount_and_fsync_probe(tmp_path, monkeypatch):
    mount = tmp_path / "volume"
    mount.mkdir()
    database = mount / "live-risk.sqlite3"
    monkeypatch.setattr(os.path, "ismount", lambda path: os.path.realpath(path) == os.path.realpath(mount))

    result = verify_live_persistent_storage(str(database), str(mount), True)

    assert result["ready"] is True
    assert result["mount_verified"] is True
    assert result["write_probe_succeeded"] is True
    assert result["provider"] == "sqlite_persistent_volume"
    assert list(mount.iterdir()) == []


def test_live_storage_rejects_attestation_without_mount(tmp_path, monkeypatch):
    mount = tmp_path / "ordinary-directory"
    mount.mkdir()
    monkeypatch.setattr(os.path, "ismount", lambda _path: False)

    result = verify_live_persistent_storage(str(mount / "risk.sqlite3"), str(mount), True)

    assert result["ready"] is False
    assert "LIVE_RISK_VOLUME_NOT_MOUNTED" in result["reasons"]


def test_live_storage_rejects_database_outside_mount(tmp_path, monkeypatch):
    mount = tmp_path / "volume"
    mount.mkdir()
    other = tmp_path / "risk.sqlite3"
    monkeypatch.setattr(os.path, "ismount", lambda _path: True)

    result = verify_live_persistent_storage(str(other), str(mount), True)

    assert result["ready"] is False
    assert "LIVE_RISK_DATABASE_PATH_OUTSIDE_MOUNT" in result["reasons"]


def test_live_storage_rejects_missing_attestation(tmp_path, monkeypatch):
    mount = tmp_path / "volume"
    mount.mkdir()
    monkeypatch.setattr(os.path, "ismount", lambda _path: True)

    result = verify_live_persistent_storage(str(mount / "risk.sqlite3"), str(mount), False)

    assert result["ready"] is False
    assert "LIVE_RISK_PERSISTENCE_ATTESTATION_MISSING" in result["reasons"]
