"""Runtime verification for mounted durable Live risk-ledger storage."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any


def verify_live_persistent_storage(db_path: str, mount_path: str, attested: bool) -> dict[str, Any]:
    """Require a real mount and a successful fsync probe before Live storage is trusted."""
    mount = os.path.realpath(os.path.expanduser(str(mount_path or "")))
    database = os.path.realpath(os.path.expanduser(str(db_path or "")))
    reasons: list[str] = []
    try:
        contained = (
            os.path.isabs(str(db_path or ""))
            and os.path.commonpath([database, mount]) == mount
            and database != mount
        )
    except (ValueError, OSError):
        contained = False
    if not contained:
        reasons.append("LIVE_RISK_DATABASE_PATH_OUTSIDE_MOUNT")
    if not attested:
        reasons.append("LIVE_RISK_PERSISTENCE_ATTESTATION_MISSING")
    if not os.path.isdir(mount) or not os.path.ismount(mount):
        reasons.append("LIVE_RISK_VOLUME_NOT_MOUNTED")
    if os.path.isdir(mount) and not os.access(mount, os.W_OK):
        reasons.append("LIVE_RISK_VOLUME_NOT_WRITABLE")

    write_probe = False
    if not reasons:
        probe_path = None
        try:
            fd, probe_path = tempfile.mkstemp(prefix=".live-risk-storage-probe-", dir=mount)
            with os.fdopen(fd, "wb") as probe:
                probe.write(b"orderflow-live-risk-storage-probe\n")
                probe.flush()
                os.fsync(probe.fileno())
            write_probe = True
        except OSError:
            reasons.append("LIVE_RISK_VOLUME_FSYNC_PROBE_FAILED")
        finally:
            if probe_path:
                try:
                    os.unlink(probe_path)
                except OSError:
                    reasons.append("LIVE_RISK_VOLUME_PROBE_CLEANUP_FAILED")

    ready = not reasons and write_probe
    return {
        "ready": ready,
        "provider": "sqlite_persistent_volume" if ready else "sqlite_persistence_unverified",
        "mount_path": mount,
        "database_path": database,
        "mount_verified": os.path.isdir(mount) and os.path.ismount(mount),
        "write_probe_succeeded": write_probe,
        "attested": bool(attested),
        "reasons": reasons,
    }
