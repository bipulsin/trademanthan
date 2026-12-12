"""LunchEdge strategy + backtest API."""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, File, HTTPException, Query, UploadFile
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from backend.database import get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/lunchedge", tags=["lunchedge"])


def _auth_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


class ConfigBody(BaseModel):
    intraday_rr: Optional[float] = None
    btst_rr: Optional[float] = None
    btst_entry_start: Optional[str] = None
    btst_entry_end: Optional[str] = None
    btst_mandatory_exit: Optional[str] = None
    intraday_square_off: Optional[str] = None
    brokerage_pct: Optional[float] = None
    slippage_pct: Optional[float] = None
    other_charges_pct: Optional[float] = None
    data_provider: Optional[str] = None
    bar_interval: Optional[str] = None


class BacktestBody(BaseModel):
    config: Optional[ConfigBody] = None


@router.get("/health")
def health(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge import persistence as dbp

    try:
        dbp.ensure_tables()
        uni = dbp.universe_summary()
        return {"ok": True, "universe": uni}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


@router.get("/overview")
def overview(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge.service import get_overview

    return get_overview()


@router.get("/config")
def get_config(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge import persistence as dbp

    dbp.ensure_tables()
    return dbp.get_config().to_dict()


@router.put("/config")
def put_config(body: ConfigBody, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge.service import update_config

    return update_config(body.model_dump(exclude_none=True))


@router.get("/universe")
def universe(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge import persistence as dbp

    dbp.ensure_tables()
    return dbp.universe_summary()


@router.post("/universe/import-default")
def import_default(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge.service import import_default_pdf

    try:
        return import_default_pdf()
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("LunchEdge PDF import failed")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/universe/upload")
async def upload_universe(
    file: UploadFile = File(...),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge.service import import_pdf_bytes

    raw = await file.read()
    name = file.filename or "upload.pdf"
    try:
        return import_pdf_bytes(raw, filename=name)
    except Exception as exc:
        logger.exception("LunchEdge upload import failed")
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/backtest/run")
def run_backtest(
    background_tasks: BackgroundTasks,
    body: Optional[BacktestBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge.service import start_backtest

    overrides = None
    if body and body.config:
        overrides = body.config.model_dump(exclude_none=True)
    return start_backtest(config_overrides=overrides, background_tasks=background_tasks)


@router.get("/backtest/status")
def backtest_status(
    run_id: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge.service import get_latest_status, get_run_status

    if run_id:
        return get_run_status(run_id)
    return get_latest_status()


@router.get("/backtest/{run_id}")
def backtest_run(run_id: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    from backend.services.lunchedge.service import get_run_status

    out = get_run_status(run_id)
    if out.get("error") == "not_found":
        raise HTTPException(status_code=404, detail="Run not found")
    return out


@router.get("/analytics")
def analytics(
    run_id: Optional[str] = None,
    direction: Optional[str] = None,
    symbol: Optional[str] = None,
    trade_type: Optional[str] = None,
    outcome: Optional[str] = None,
    month: Optional[int] = None,
    year: Optional[int] = None,
    start: Optional[str] = None,
    end: Optional[str] = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    sort_by: str = "trade_date",
    sort_dir: str = "desc",
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge.service import get_analytics

    return get_analytics(
        run_id,
        filters={
            "direction": direction,
            "symbol": symbol,
            "trade_type": trade_type,
            "outcome": outcome,
            "month": month,
            "year": year,
            "start": start,
            "end": end,
            "page": page,
            "page_size": page_size,
            "sort_by": sort_by,
            "sort_dir": sort_dir,
        },
    )


@router.get("/trades/{run_id}/{trade_id}")
def trade_detail(
    run_id: str,
    trade_id: int,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge.service import get_trade_detail

    out = get_trade_detail(run_id, trade_id)
    if out.get("error") == "not_found":
        raise HTTPException(status_code=404, detail="Trade not found")
    return out


@router.get("/export/{run_id}.csv")
def export_csv(run_id: str, _user: User = Depends(_auth_user)) -> PlainTextResponse:
    from backend.services.lunchedge.service import export_trades_csv

    csv_text = export_trades_csv(run_id)
    return PlainTextResponse(
        csv_text,
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="lunchedge_{run_id}.csv"'},
    )


@router.post("/backtest/{run_id}/retry")
def retry_backtest(
    run_id: str,
    background_tasks: BackgroundTasks,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.lunchedge import persistence as dbp
    from backend.services.lunchedge.service import execute_backtest_run

    run = dbp.get_run(run_id)
    if not run:
        raise HTTPException(status_code=404, detail="Run not found")
    dbp.update_run(run_id, status="pending", progress=0, message="Retry queued", error=None)
    background_tasks.add_task(execute_backtest_run, run_id)
    return {"run_id": run_id, "status": "pending"}
