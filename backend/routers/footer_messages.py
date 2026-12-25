"""Desktop footer ticker messages for TradeWithCTO.

GET is public so the landing page and logged-in desks can render the band.
PUT is administrator-only. Persistence: PostgreSQL ``app_settings`` key
``footer_messages``.
"""
from __future__ import annotations

import json
import logging
import threading
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.orm import Session

from backend.database import SessionLocal, get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)

router = APIRouter(tags=["footer-messages"])

_CONFIG_LOCK = threading.Lock()
_SETTINGS_KEY = "footer_messages"
MAX_MESSAGES = 4
MAX_MESSAGE_LEN = 400
DEFAULT_MESSAGES: List[str] = [
    "Price identifies the opportunity. Order Flow identifies the participants. Volume confirms conviction. Price confirmation triggers the trade.",
    "",
    "",
    "",
]
COPYRIGHT = "(c) TradeWithCTO & AI Tribe Technologies 2027"


def _require_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


def _require_admin(user: User = Depends(_require_user)) -> User:
    if (getattr(user, "is_admin", None) or "").strip() != "Yes":
        raise HTTPException(status_code=403, detail="Administrator only")
    return user


def normalize_messages(raw: Any) -> List[str]:
    """Return exactly four trimmed strings, each capped at MAX_MESSAGE_LEN."""
    items: List[str] = []
    if isinstance(raw, dict):
        raw = raw.get("messages")
    if isinstance(raw, list):
        for item in raw[:MAX_MESSAGES]:
            text_val = "" if item is None else str(item)
            items.append(" ".join(text_val.split())[:MAX_MESSAGE_LEN])
    while len(items) < MAX_MESSAGES:
        items.append("")
    return items[:MAX_MESSAGES]


def _defaults() -> List[str]:
    return list(DEFAULT_MESSAGES)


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
        logger.warning("footer_messages: DB read failed: %s", e)
        return None


def _db_upsert(db: Session, messages: List[str]) -> None:
    payload = json.dumps({"messages": messages})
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


def read_messages() -> List[str]:
    with _CONFIG_LOCK:
        db = SessionLocal()
        try:
            raw = _db_get_raw(db)
            if raw is None:
                return _defaults()
            try:
                parsed = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning("footer_messages: bad DB JSON: %s", e)
                return _defaults()
            return normalize_messages(parsed)
        finally:
            db.close()


def write_messages(messages: List[str]) -> List[str]:
    cleaned = normalize_messages(messages)
    with _CONFIG_LOCK:
        db = SessionLocal()
        try:
            _db_upsert(db, cleaned)
            return cleaned
        except Exception as e:
            try:
                db.rollback()
            except Exception:
                pass
            logger.exception("footer_messages: DB save failed: %s", e)
            raise HTTPException(status_code=500, detail="Failed to save footer messages") from e
        finally:
            db.close()


def public_payload(messages: Optional[List[str]] = None) -> Dict[str, Any]:
    msgs = messages if messages is not None else read_messages()
    visible = [m for m in msgs if m]
    return {
        "messages": msgs,
        "visible": visible,
        "copyright": COPYRIGHT,
        "max_messages": MAX_MESSAGES,
    }


class FooterMessagesUpdate(BaseModel):
    messages: List[str] = Field(default_factory=list)


@router.get("/footer-messages")
@router.get("/api/footer-messages")
def get_footer_messages() -> Dict[str, Any]:
    return public_payload()


@router.put("/footer-messages")
@router.put("/api/footer-messages")
def put_footer_messages(
    body: FooterMessagesUpdate,
    admin: User = Depends(_require_admin),
) -> Dict[str, Any]:
    saved = write_messages(body.messages)
    logger.info(
        "footer_messages: saved by admin id=%s count=%s",
        getattr(admin, "id", None),
        sum(1 for m in saved if m),
    )
    return public_payload(saved)
