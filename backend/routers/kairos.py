"""TWCTO Kairos API — Morning Setup CSV upload, Live Trade tables, priority WS arming."""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from pydantic import BaseModel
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


class KairosChartOrderBody(BaseModel):
    symbol: str
    instrument_type: str = "FUT"
    instrument_key: Optional[str] = None
    exchange: str = "NSE"
    side: str  # BUY | SELL
    order_type: str = "MARKET"  # MARKET | LIMIT | SL | SL-M
    quantity: int
    product: str = "I"  # I (Intraday) | D (Delivery)
    price: Optional[float] = None
    trigger_price: Optional[float] = None


@router.post("/order")
def place_chart_order(
    body: KairosChartOrderBody,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Place an Upstox order initiated from the Kairos OpenAlgo Chart modal."""
    from backend.config import settings
    from backend.services.chart_instrument_resolver import resolve_chart_instrument
    from backend.services.upstox_service import UpstoxService

    side = str(body.side or "").strip().upper()
    if side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="side must be BUY or SELL")

    otype = str(body.order_type or "MARKET").strip().upper()
    if otype not in ("MARKET", "LIMIT", "SL", "SL-M"):
        raise HTTPException(status_code=400, detail="order_type must be MARKET, LIMIT, SL, or SL-M")

    prod = str(body.product or "I").strip().upper()
    if prod not in ("I", "D"):
        raise HTTPException(status_code=400, detail="product must be I (Intraday) or D (Delivery)")

    qty = int(body.quantity or 0)
    if qty <= 0:
        raise HTTPException(status_code=400, detail="quantity must be > 0")

    ik = (body.instrument_key or "").strip()
    resolved_sym = body.symbol
    if not ik:
        try:
            meta = resolve_chart_instrument(
                body.symbol,
                body.instrument_type or "FUT",
                exchange=body.exchange or "NSE",
            )
            ik = meta["instrument_key"]
            resolved_sym = meta.get("display_symbol") or body.symbol
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Instrument resolution failed: {exc}") from exc

    ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
    ux.reload_token_from_storage()
    res = ux.place_order(
        instrument_key=ik,
        quantity=qty,
        transaction_type=side,
        order_type=otype,
        product=prod,
        price=body.price if otype in ("LIMIT", "SL") else None,
        trigger_price=body.trigger_price if otype in ("SL", "SL-M") else None,
        tag="kairos",
    )
    if not res or not res.get("success"):
        raise HTTPException(
            status_code=400,
            detail=(res or {}).get("error") or "Upstox order placement failed",
        )
    return {
        "ok": True,
        "symbol": resolved_sym,
        "instrument_key": ik,
        "order": res,
    }
