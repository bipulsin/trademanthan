"""Active Futures snapshot API."""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from backend.database import get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/active-futures", tags=["active-futures"])


def _auth_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


@router.get("/snapshot")
def get_active_futures_snapshot(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.active_futures.job import get_snapshot

    return get_snapshot(refresh_if_empty=True)


@router.get("/debug")
def get_active_futures_debug(
    symbols: str = Query("RELIANCE,TCS,HDFCBANK,INFY,SBIN"),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.active_futures.job import debug_symbols

    names: List[str] = [p.strip() for p in (symbols or "").split(",") if p.strip()][:8]
    rows = debug_symbols(names)
    return {"ok": True, "count": len(rows), "rows": rows}
