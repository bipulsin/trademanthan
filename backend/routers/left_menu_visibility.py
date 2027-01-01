"""
Left-menu visibility + order: admin enable/disable and reorder of shared nav items.

Mounted at /api/left-menu and /left-menu for admintwc.js and left-menu.js.

Persistence: PostgreSQL ``app_settings`` key ``left_menu_visibility`` (survives
container rebuilds). Legacy file ``data/left_menu_visibility.json`` is read once
for migration if the DB row is missing.

JSON shape: ``{"items": {key: bool}, "order": [key, ...]}``. Older payloads with
only ``items`` remain valid (order falls back to MENU_ITEMS).
"""
from __future__ import annotations

import json
import logging
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.orm import Session

from backend.database import SessionLocal, get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)

router = APIRouter(tags=["left-menu"])

_CONFIG_LOCK = threading.Lock()
_SETTINGS_KEY = "left_menu_visibility"
_LEGACY_PATH = Path(__file__).resolve().parents[2] / "data" / "left_menu_visibility.json"

# Canonical menu inventory (default order matches left-menu.html / left-menu.js).
# Keys are data-page values. Default: all enabled (only when no saved config).
MENU_ITEMS: List[Dict[str, str]] = [
    {"key": "desktop.html", "label": "Dashboard"},
    {"key": "gochart", "label": "Trading Chart"},
    {"key": "intraoption.html", "label": "Intraday Option"},
    {"key": "stockOptions.html", "label": "Stock Options"},
    {"key": "multiLegOptions.html", "label": "Multi-Leg Options"},
    {"key": "commDiv.html", "label": "Commodities Div"},
    {"key": "dailyfutures.html", "label": "Premium Futures"},
    {"key": "volumemismatchfutures.html", "label": "Volume Mismatch Futures"},
    {"key": "iron-condor.html", "label": "Iron Condor"},
    {"key": "dailyRSchecklist.html", "label": "TWCTO Kavach"},
    {"key": "tarang.html", "label": "Kosmic Tarang"},
    {"key": "pivot-breakout.html", "label": "Pivot Breakout"},
    {"key": "arbitrage.html", "label": "Arbitrage Selection"},
    {"key": "cargpt.html", "label": "Composite Avg"},
    {"key": "broker.html", "label": "Broker Management"},
    {"key": "strategy.html", "label": "Strategy Management"},
    {"key": "reports.html", "label": "Reports"},
    {"key": "tradelog.html", "label": "Trade Log"},
    {"key": "future_screener.html", "label": "Future Screener"},
    {"key": "momentx.html", "label": "MomentX"},
    {"key": "open-low-high.html", "label": "Open Low High"},
    {"key": "mtf-swing.html", "label": "MTF Swing"},
    {"key": "bowarrow.html", "label": "BowArrow"},
    {"key": "camarilla-edge.html", "label": "TWCTO Camarilla Edge"},
    {"key": "kairos.html", "label": "TWCTO Kairos"},
    {"key": "activeFutures.html", "label": "TWCTO Dynamis"},
    {"key": "havwap.html", "label": "HA-VWAP Backtest"},
    {"key": "analysis.html", "label": "Analysis"},
    {"key": "settings.html", "label": "Settings"},
    {"key": "admintwc.html", "label": "Admin"},
    {"key": "rs-journey.html", "label": "RS Journey"},
]

_DEFAULT_ENABLED: Dict[str, bool] = {item["key"]: True for item in MENU_ITEMS}
_MENU_BY_KEY: Dict[str, Dict[str, str]] = {item["key"]: item for item in MENU_ITEMS}


def _require_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


def _require_admin(user: User = Depends(_require_user)) -> User:
    if (getattr(user, "is_admin", None) or "").strip() != "Yes":
        raise HTTPException(status_code=403, detail="Administrator only")
    return user


def _defaults() -> Dict[str, bool]:
    return dict(_DEFAULT_ENABLED)


def _default_order() -> List[str]:
    return [item["key"] for item in MENU_ITEMS]


def _merge_items(raw_items: Any) -> Dict[str, bool]:
    out = _defaults()
    if isinstance(raw_items, dict):
        for key in out:
            if key in raw_items:
                out[key] = bool(raw_items[key])
    return out


def _merge_order(raw_order: Any) -> List[str]:
    """Keep known keys, prefer saved sequence; slot new MENU_ITEMS after their default predecessor."""
    default = _default_order()
    known = set(default)
    out: List[str] = []
    if isinstance(raw_order, list):
        for key in raw_order:
            if isinstance(key, str) and key in known and key not in out:
                out.append(key)
    for idx, key in enumerate(default):
        if key in out:
            continue
        prev = default[idx - 1] if idx > 0 else None
        if prev is not None and prev in out:
            out.insert(out.index(prev) + 1, key)
        else:
            out.append(key)
    return out


def _load_legacy_file() -> Optional[Tuple[Dict[str, bool], List[str]]]:
    try:
        if not _LEGACY_PATH.is_file():
            return None
        raw = json.loads(_LEGACY_PATH.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        items = raw.get("items")
        if not isinstance(items, dict):
            return None
        return _merge_items(items), _merge_order(raw.get("order"))
    except Exception as e:
        logger.warning("left_menu_visibility: legacy file read failed: %s", e)
        return None


def _db_get_raw(db: Session) -> Optional[str]:
    try:
        row = db.execute(
            text("SELECT value FROM app_settings WHERE key = :k"),
            {"k": _SETTINGS_KEY},
        ).fetchone()
        if not row:
            return None
        return row[0] if not hasattr(row, "value") else row.value
    except Exception as e:
        logger.warning("left_menu_visibility: DB read failed: %s", e)
        return None


def _db_upsert(db: Session, enabled: Dict[str, bool], order: List[str]) -> None:
    payload = json.dumps({"items": enabled, "order": order})
    db.execute(
        text(
            """
            INSERT INTO app_settings (key, value, updated_at)
            VALUES (:k, :v, NOW())
            ON CONFLICT (key) DO UPDATE
            SET value = EXCLUDED.value, updated_at = NOW()
            """
        ),
        {"k": _SETTINGS_KEY, "v": payload},
    )
    db.commit()


def _parse_config(raw: str) -> Tuple[Dict[str, bool], List[str]]:
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        return _defaults(), _default_order()
    items = parsed.get("items") if isinstance(parsed.get("items"), dict) else None
    return _merge_items(items), _merge_order(parsed.get("order"))


def _read_config() -> Tuple[Dict[str, bool], List[str]]:
    """Return (enabled map, order). Defaults only when no saved config exists yet."""
    with _CONFIG_LOCK:
        db = SessionLocal()
        try:
            raw = _db_get_raw(db)
            if raw is not None:
                try:
                    return _parse_config(raw)
                except (json.JSONDecodeError, TypeError) as e:
                    logger.warning("left_menu_visibility: bad DB JSON: %s", e)

            legacy = _load_legacy_file()
            if legacy is not None:
                enabled, order = legacy
                try:
                    _db_upsert(db, enabled, order)
                    logger.info(
                        "left_menu_visibility: migrated legacy file -> app_settings"
                    )
                except Exception as e:
                    logger.warning(
                        "left_menu_visibility: legacy migrate failed (using file): %s",
                        e,
                    )
                    try:
                        db.rollback()
                    except Exception:
                        pass
                return enabled, order

            return _defaults(), _default_order()
        finally:
            db.close()


def _write_config(enabled: Dict[str, bool], order: List[str]) -> Tuple[Dict[str, bool], List[str]]:
    enabled = _merge_items(enabled)
    order = _merge_order(order)
    with _CONFIG_LOCK:
        db = SessionLocal()
        try:
            _db_upsert(db, enabled, order)
            # Best-effort dual-write for operators inspecting the data dir.
            try:
                _LEGACY_PATH.parent.mkdir(parents=True, exist_ok=True)
                _LEGACY_PATH.write_text(
                    json.dumps({"items": enabled, "order": order}, indent=2),
                    encoding="utf-8",
                )
            except Exception as e:
                logger.debug("left_menu_visibility: dual-write file skipped: %s", e)
            return dict(enabled), list(order)
        except Exception as e:
            try:
                db.rollback()
            except Exception:
                pass
            logger.exception("left_menu_visibility: DB save failed: %s", e)
            raise HTTPException(status_code=500, detail="Failed to save menu visibility") from e
        finally:
            db.close()


def _payload(enabled: Dict[str, bool], order: List[str]) -> Dict[str, Any]:
    order = _merge_order(order)
    return {
        "items": [
            {
                "key": key,
                "label": _MENU_BY_KEY[key]["label"],
                "enabled": bool(enabled.get(key, True)),
            }
            for key in order
            if key in _MENU_BY_KEY
        ],
        "enabled": {k: bool(enabled.get(k, True)) for k in _DEFAULT_ENABLED},
        "order": order,
    }


class LeftMenuVisibilityUpdate(BaseModel):
    enabled: Optional[Dict[str, bool]] = Field(
        default=None,
        description="Map of data-page key -> enabled. Missing keys keep current/default.",
    )
    order: Optional[List[str]] = Field(
        default=None,
        description="Full ordered list of data-page keys for the shared left menu.",
    )


@router.get("/visibility")
def get_left_menu_visibility(user: User = Depends(_require_user)):
    """Any authenticated user: enabled map + order for the shared left menu."""
    enabled, order = _read_config()
    return _payload(enabled, order)


@router.put("/visibility")
def put_left_menu_visibility(
    body: LeftMenuVisibilityUpdate,
    admin: User = Depends(_require_admin),
):
    """Admin only: persist enable/disable and/or order for left-menu items."""
    cur_enabled, cur_order = _read_config()
    patch = body.enabled or {}
    for key, val in patch.items():
        if key in cur_enabled:
            cur_enabled[key] = bool(val)
    next_order = _merge_order(body.order) if body.order is not None else cur_order
    saved_enabled, saved_order = _write_config(cur_enabled, next_order)
    logger.info(
        "left_menu_visibility: saved by admin id=%s keys=%s order_changed=%s",
        getattr(admin, "id", None),
        list(patch.keys()),
        body.order is not None,
    )
    return _payload(saved_enabled, saved_order)
