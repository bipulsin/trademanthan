"""Runtime version / commit identity for KAIROS ops visibility (no secrets)."""

from __future__ import annotations

import os
import subprocess
from functools import lru_cache
from pathlib import Path

from backend.services.kairos.config import (
    KAIROS_STRATEGY_VERSION,
    kairos_auto_broker_orders_enabled,
    kairos_observation_only,
)


@lru_cache(maxsize=1)
def app_commit_sha() -> str:
    for key in ("TRADEMANTHAN_REF", "APP_SRC_REV", "GIT_SHA", "SOURCE_VERSION"):
        v = (os.getenv(key) or "").strip()
        if v:
            return v[:12] if len(v) >= 12 else v[:64]
    root = Path(__file__).resolve().parents[3]
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=str(root),
            stderr=subprocess.DEVNULL,
            timeout=3,
        )
        return out.decode().strip()[:12]
    except Exception:
        return "unknown"


def build_version_info() -> dict:
    obs = kairos_observation_only()
    return {
        "app_commit": app_commit_sha(),
        "strategy_version": KAIROS_STRATEGY_VERSION,
        "observation_only": obs,
        "execution_mode": "OBSERVATION" if obs else "LIVE",
        "auto_broker_orders": kairos_auto_broker_orders_enabled(),
    }
