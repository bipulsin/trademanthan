"""Multi-leg options journal API. Login required, same token as the other pages."""
from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field, model_validator
from sqlalchemy.orm import Session

from backend.database import get_db
from backend.models.user import User
from backend.routers.auth import get_user_from_token, oauth2_scheme
from backend.services.multi_leg_options import (
    IST,
    MultiLegNotFound,
    MultiLegValidationError,
    annotate_adjustment_alerts,
    close_trade,
    create_trade,
    delete_trade,
    dte_days,
    get_quote,
    get_trade,
    list_active,
    list_instruments,
    list_ladder_report,
    list_report,
    pnl_split,
    refresh_active_quotes,
    suggested_expiry,
    update_trade,
)
from backend.services.multi_leg_broker_sync import sync_multi_leg_from_broker
from backend.services.multi_leg_safe_calendar import (
    compute_plan,
    create_safe_calendar,
    list_safe_calendar_log,
)
from backend.services.multi_leg_upstox_sync import (
    assign_orphan,
    dismiss_orphan,
    journal_orphan_state,
    promote_orphan_as_ladder_main,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/multi-leg-options", tags=["multi-leg-options"])


def _auth_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    return get_user_from_token(token, db)


class LegBody(BaseModel):
    id: Optional[str] = None
    qualifier: Optional[str] = None
    side: str
    option_type: str
    strike_price: float = Field(..., gt=0)
    leg_expiry_date: Optional[str] = None
    # Ladder EXIT rows price the exit only. The main leg supplies their entry.
    entry_price: Optional[float] = Field(None, ge=0)
    entry_time: Optional[str] = None
    exit_price: Optional[float] = Field(None, ge=0)
    exit_time: Optional[str] = None
    lot_size: Optional[int] = Field(None, gt=0)
    ltp: Optional[float] = None
    delta: Optional[float] = None


def _body_trade_kind(trade_type: Any) -> str:
    return str(trade_type or "").strip().upper().replace(" ", "_").replace("-", "_")


def _ladder_exit_leg(trade_type: Any, leg: LegBody) -> bool:
    role = str(leg.qualifier or "").strip().upper()
    return _body_trade_kind(trade_type) == "LADDER" and role == "EXIT"


class TradeBody(BaseModel):
    trade_type: str
    instrument: str
    spot_price_entry: float = Field(..., gt=0)
    entry_date: Optional[str] = None
    expiry_date: Optional[str] = None
    max_profit: Optional[float] = None
    green_zone_ce: Optional[float] = None
    green_zone_pe: Optional[float] = None
    legs: List[LegBody] = Field(default_factory=list)

    @model_validator(mode="after")
    def entry_required_except_ladder_exit(self):
        """EXIT legs on a Ladder use the main entry. Every other leg still needs its own."""
        for leg in self.legs:
            if _ladder_exit_leg(self.trade_type, leg):
                continue
            if leg.entry_price is None:
                raise ValueError("leg entry_price is required")
            if leg.entry_time is None or str(leg.entry_time).strip() == "":
                raise ValueError("leg entry_time is required")
        return self


class CloseBody(BaseModel):
    legs: Optional[List[LegBody]] = None


class AssignBody(BaseModel):
    trade_id: str


class SyncBody(BaseModel):
    trade_date: Optional[str] = None
    broker: Optional[str] = None


class SafeCalendarBody(BaseModel):
    # Legs signature from the preview the user confirmed. A different plan is not created.
    signature: Optional[str] = None
    # NEXT_MONTH or LATE_MONTH. From the 20th the default is LATE_MONTH.
    month_choice: Optional[str] = None


def _call(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except MultiLegNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except MultiLegValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/instruments")
def instruments(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    return {"ok": True, **list_instruments()}


@router.get("/expiry")
def expiry_default(
    instrument: str = Query(..., min_length=1),
    entry_date: Optional[str] = Query(None),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    raw = (entry_date or "")[:10]
    try:
        entry = date.fromisoformat(raw) if raw else date.today()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="entry_date must be YYYY-MM-DD") from exc
    today = datetime.now(IST).date()
    try:
        exp = suggested_expiry(entry, instrument.strip().upper(), as_of=today)
    except MultiLegValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "ok": True,
        "instrument": instrument.strip().upper(),
        "entry_date": entry.isoformat(),
        "as_of": today.isoformat(),
        "expiry_date": exp.isoformat(),
        "dte": dte_days(exp, today),
    }


@router.get("/quote")
def quote_one(
    instrument: str = Query(...),
    strike: float = Query(..., gt=0),
    option_type: str = Query(...),
    expiry: str = Query(...),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    return {"ok": True, "quote": get_quote(instrument, strike, option_type, expiry)}


@router.get("/quotes")
def quotes_active(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    payload = refresh_active_quotes()
    payload.update(journal_orphan_state())
    payload["pnl_split"] = pnl_split(payload.get("trades") or [])
    return payload


@router.get("/trades/active")
def active(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    trades = list_active()
    annotate_adjustment_alerts(trades)
    return {
        "ok": True,
        "count": len(trades),
        "trades": trades,
        "pnl_split": pnl_split(trades),
        **journal_orphan_state(),
    }


@router.get("/safe-calendar/preview")
def safe_calendar_preview(
    month_choice: Optional[str] = Query(None),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Dry run of Safe Calendar-NIFTY: legs, LTPs, VIX and premium checks. Nothing is saved."""
    return compute_plan(month_choice=month_choice)


@router.post("/safe-calendar")
def safe_calendar_create(
    body: Optional[SafeCalendarBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Record a Safe Calendar-NIFTY journal trade when every check passes. No broker order."""
    signature = body.signature if body is not None else None
    choice = body.month_choice if body is not None else None
    return _call(create_safe_calendar, signature, month_choice=choice)


@router.post("/sync/upstox")
def sync_upstox(
    body: Optional[SyncBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Import option fills for one IST day from Upstox.

    NIFTY, BANKNIFTY, and SENSEX keep the original Upstox path. Stock options,
    other index options, and MCX options are stored the same way.
    """
    raw = body.trade_date if body is not None else None
    return _call(sync_multi_leg_from_broker, raw, "upstox")


@router.post("/sync/broker")
def sync_broker(
    body: Optional[SyncBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Import option fills for one IST day from Upstox, Dhan, or Delta Exchange India."""
    raw_date = body.trade_date if body is not None else None
    raw_broker = body.broker if body is not None else None
    return _call(sync_multi_leg_from_broker, raw_date, raw_broker)


@router.post("/orphans/{leg_id}/assign")
def assign_orphan_leg(
    leg_id: str,
    body: AssignBody,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    return _call(assign_orphan, leg_id, body.trade_id)


@router.post("/orphans/{leg_id}/as-main")
def orphan_as_ladder_main(
    leg_id: str,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Create a new Ladder trade with this orphan fill as the MAIN leg."""
    return _call(promote_orphan_as_ladder_main, leg_id)


@router.delete("/orphans/{leg_id}")
def dismiss_orphan_leg(
    leg_id: str,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Drop one unassigned sync leg. Does not cancel or delete the broker fill."""
    return _call(dismiss_orphan, leg_id)


@router.get("/trades/report")
def report(
    status: Optional[str] = Query(None),
    instrument: Optional[str] = Query(None),
    trade_type: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    paper: Optional[str] = Query(None),
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    trades = _call(
        list_report,
        status=status,
        instrument=instrument,
        trade_type=trade_type,
        date_from=date_from,
        date_to=date_to,
        paper=paper,
    )
    return {"ok": True, "count": len(trades), "trades": trades}


@router.get("/trades/ladder")
def ladder_report(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    """Active and historical Ladder trades. Other types stay on Active and Trade Report."""
    trades = _call(list_ladder_report)
    return {"ok": True, "count": len(trades), "trades": trades}


@router.get("/trades/calendar-log")
def calendar_log(_user: User = Depends(_auth_user)) -> Dict[str, Any]:
    """Closed Safe Calendar trades, newest exit first on the Calendar Log tab."""
    trades = _call(list_safe_calendar_log)
    return {"ok": True, "count": len(trades), "trades": trades}


def _journal_body(body: TradeBody) -> Dict[str, Any]:
    """Omit fields the client left out so a partial save does not null green zones or max profit."""
    return body.model_dump(exclude_unset=True)


@router.post("/trades")
def post_trade(body: TradeBody, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    trade = _call(create_trade, _journal_body(body))
    return {"ok": True, "trade": trade}


@router.put("/trades/{trade_id}")
def put_trade(trade_id: str, body: TradeBody, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    trade = _call(update_trade, trade_id, _journal_body(body))
    return {"ok": True, "trade": trade}


@router.post("/trades/{trade_id}/close")
def post_close(
    trade_id: str,
    body: Optional[CloseBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    payload = body.model_dump() if body is not None else {}
    trade = _call(close_trade, trade_id, payload)
    return {"ok": True, "trade": trade}


@router.delete("/trades/{trade_id}")
def remove_trade(trade_id: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    _call(delete_trade, trade_id)
    return {"ok": True, "deleted": trade_id}


@router.get("/trades/{trade_id}")
def one_trade(trade_id: str, _user: User = Depends(_auth_user)) -> Dict[str, Any]:
    trade = get_trade(trade_id)
    if not trade:
        raise HTTPException(status_code=404, detail="trade not found")
    return {"ok": True, "trade": trade}
