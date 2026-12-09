"""TWCTO Kairos API — Morning Setup CSV upload, Live Trade tables, priority WS arming."""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from sqlalchemy.orm import Session

from backend.database import get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/kairos", tags=["kairos"])


def _auth_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


def _parse_date(raw: Optional[str]) -> Optional[date]:
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw).strip()[:10])
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid trade_date (use YYYY-MM-DD)") from exc


@router.get("/live")
def live_trade(
    trade_date: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.service import get_live_payload

    return get_live_payload(trade_date=_parse_date(trade_date))


@router.post("/upload")
async def upload_morning_csv(
    file: UploadFile = File(...),
    trade_date: Optional[str] = Form(default=None),
    user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.csv_processor import KairosCsvError
    from backend.services.kairos.service import process_csv_upload

    raw = await file.read()
    if len(raw) > 10 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="CSV file too large (max 10 MB)")
    try:
        return process_csv_upload(
            raw_bytes=raw,
            filename=file.filename or "preopen.csv",
            trade_date=_parse_date(trade_date),
            uploaded_by=getattr(user, "id", None),
        )
    except KairosCsvError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/arm-ws")
def arm_ws(
    trade_date: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.service import arm_kairos_ws

    return arm_kairos_ws(trade_date=_parse_date(trade_date))


@router.post("/refresh")
def refresh_now(
    trade_date: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.service import get_live_payload, run_1m_cycle

    td = _parse_date(trade_date)
    cycle = run_1m_cycle(trade_date=td, allow_rest_fallback=True)
    payload = get_live_payload(trade_date=td)
    payload["refresh_cycle"] = cycle
    return payload


@router.get("/status")
def status(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.kairos.service import get_status

    return get_status()
