"""TWCTO Camarilla Edge API — summary, cards, Master Setup, chart, health."""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from backend.database import get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/camarilla-edge", tags=["camarilla-edge"])


def _auth_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


def _require_admin(user: User = Depends(_auth_user)) -> User:
    if (getattr(user, "is_admin", None) or "").strip() != "Yes":
        raise HTTPException(status_code=403, detail="Administrator only")
    return user


def _parse_date(s: Optional[str]) -> Optional[date]:
    if not s:
        return None
    try:
        return date.fromisoformat(str(s)[:10])
    except Exception:
        return None


class EnableBody(BaseModel):
    enabled: bool = False


class MasterSetupBody(BaseModel):
    symbols: str = Field(..., description="Comma-separated NSE symbols, max 10")
    notes: Optional[str] = None


class SymbolActivity(BaseModel):
    symbol: str
    is_active: bool


class MasterChangesBody(BaseModel):
    changes: List[SymbolActivity]


@router.get("/health")
def health(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_health

    return get_health()


@router.get("/summary")
def summary(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_summary

    return get_summary()


@router.get("/cards")
def cards(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_summary

    payload = get_summary()
    return {"cards": payload.get("cards") or [], "enabled": payload.get("enabled")}


@router.get("/contract/{symbol}")
def contract(symbol: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_contract

    return get_contract(symbol)


@router.get("/levels/{symbol}")
def levels(symbol: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_levels

    return get_levels(symbol)


@router.get("/chart/{symbol}")
def chart(symbol: str, days_back: int = 5, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_chart

    return get_chart(symbol, days_back=max(2, min(int(days_back), 15)))


@router.get("/trade/{symbol}")
def trade_details(symbol: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.persistence import get_symbol_state
    from backend.services.camarilla_edge.service import get_history

    state = get_symbol_state(symbol)
    hist = get_history(symbol=symbol)
    return {"state": state, "history": hist}


@router.get("/history")
def history(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    symbol: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.camarilla_edge.service import get_history

    return get_history(
        date_from=_parse_date(date_from),
        date_to=_parse_date(date_to),
        symbol=symbol,
    )


@router.get("/config")
def get_config(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.config import ProductionConfig, is_strategy_enabled, production_engine_config

    return ProductionConfig(enabled=is_strategy_enabled(), engine=production_engine_config()).to_public_dict()


@router.post("/config/enable")
def set_enable(
    body: EnableBody,
    background_tasks: BackgroundTasks,
    user: User = Depends(_require_admin),
) -> Dict[str, Any]:
    from backend.services.camarilla_edge.config import set_strategy_enabled

    enabled = set_strategy_enabled(bool(body.enabled))
    logger.info("camarilla_edge enabled=%s by user_id=%s", enabled, getattr(user, "id", None))
    # Enabling with an empty state left every card on NO_SETUP until the next
    # 5m cron tick — queue an immediate scan so Active/Pending update now.
    if enabled:
        def _run() -> None:
            from backend.services.camarilla_edge.scanner import run_scan

            run_scan(force=False)

        background_tasks.add_task(_run)
    return {"ok": True, "enabled": enabled, "scan_queued": bool(enabled)}


@router.get("/master")
def master_get(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.master_setup import get_current_config, list_audit_history

    return {
        "current": get_current_config(),
        "history": list_audit_history(20),
    }


@router.post("/master/setup")
def master_setup(body: MasterSetupBody, user: User = Depends(_require_admin)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.master_setup import MasterSetupError, save_setup

    try:
        cfg = save_setup(
            body.symbols,
            created_by=getattr(user, "id", None),
            notes=body.notes,
        )
        return {"ok": True, "current": cfg}
    except MasterSetupError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/master/changes")
def master_changes(body: MasterChangesBody, user: User = Depends(_require_admin)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.master_setup import MasterSetupError, update_symbol_activity

    try:
        cfg = update_symbol_activity([c.model_dump() for c in body.changes])
        logger.info("camarilla_edge master changes by user_id=%s", getattr(user, "id", None))
        return {"ok": True, "current": cfg}
    except MasterSetupError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/scan")
def trigger_scan(
    background_tasks: BackgroundTasks,
    force: bool = False,
    user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.camarilla_edge.config import is_strategy_enabled

    if force and (getattr(user, "is_admin", None) or "").strip() != "Yes":
        raise HTTPException(status_code=403, detail="Administrator only for force scan")
    if not force and not is_strategy_enabled():
        return {"ok": True, "queued": False, "reason": "strategy disabled"}

    def _run() -> None:
        from backend.services.camarilla_edge.scanner import run_scan

        run_scan(force=force)

    background_tasks.add_task(_run)
    return {"ok": True, "queued": True, "force": force}


@router.get("/parity")
def parity(user: User = Depends(_require_admin)) -> Dict[str, Any]:
    from backend.services.camarilla_edge.parity import adanigreen_dec_regressions, run_parity_report

    return {
        "baseline": run_parity_report(),
        "adanigreen_dec": adanigreen_dec_regressions(),
    }
