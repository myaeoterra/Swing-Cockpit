"""Single source of truth for the deployed Swing Cockpit release identifier."""
from __future__ import annotations

RELEASE_VERSION = "3.3.4.1"
RELEASE_LABEL = f"V{RELEASE_VERSION}"
ARCHITECTURE = "standalone-python-sqlite-docker-v3.3"
SCHEMA_VERSION = 332


def release_info() -> dict:
    """Return release metadata safe to expose through status endpoints."""
    return {
        "version": RELEASE_VERSION,
        "label": RELEASE_LABEL,
        "architecture": ARCHITECTURE,
        "sqlite_schema": SCHEMA_VERSION,
    }
