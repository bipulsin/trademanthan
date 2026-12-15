"""TWCTO Kairos API — Stage 1 Morning Setup CSV upload (untouched), Stage 2 Live Confirmation,
09:45 AM Freeze, and separate Paper/Actual Trade Exit Monitoring (decision-support only).
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, File, Form, HTTPException, UploadFile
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


def _upload_error(
    status_code: int,
    *,
    code: str,
    message: str,
    request_id: str,
    stage: Dict[str, Optional[str]],
    **extra: Any,
) -> HTTPException:
    detail: Dict[str, Any] = {
        "code": code,
        "message": message,
        "request_id": request_id,
        "status": {"csv": None, "stage1": None, "session": None, "ws": None, **stage},
    }
    detail.update(extra)
    return HTTPException(status_code=status_code, detail=detail)


def _upload_ws_followup(result: Dict[str, Any], background_tasks: BackgroundTasks, td: date) -> None:
    """Queue WS arming after the response (never blocks / fails the upload)."""
    from backend.services.kairos.config import UPLOAD_OUTCOME_IDEMPOTENT
    from backend.services.kairos.service import (
        arm_kairos_ws_tracked,
        get_ws_arm_state,
        mark_ws_arm_pending,
    )

    ws_state = get_ws_arm_state(td)
    needs_arm = result.get("outcome") != UPLOAD_OUTCOME_IDEMPOTENT or ws_state.get("status") not in (
        "OK",
        "IN_PROGRESS",
        "PENDING",
    )
    if needs_arm:
        mark_ws_arm_pending(td, source="upload", request_id=result.get("request_id"))
        background_tasks.add_task(
            arm_kairos_ws_tracked,
            trade_date=td,
            source="upload",
            request_id=result.get("request_id"),
        )
        result["status"]["ws"] = "PENDING"
    else:
        result["status"]["ws"] = ws_state.get("status")
    result["ws_arm"] = get_ws_arm_state(td)


@router.post("/upload")
def upload_morning_csv(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    trade_date: Optional[str] = Form(default=None),
    user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Morning Setup upload. Sync handler (runs in the threadpool, never on the event loop).

    Owns CSV parse + Stage 1 + durable session persistence only; WS arming is queued after
    the response and Stage 2 cycles are owned by the scheduler.
    """
    import uuid

    from backend.services.kairos.config import MAX_UPLOAD_BYTES
    from backend.services.kairos.csv_processor import KairosCsvError
    from backend.services.kairos.ops_log import ops_event
    from backend.services.kairos.persistence import KairosUploadConflict
    from backend.services.kairos.service import (
        _today_ist,
        find_persisted_upload,
        process_csv_upload,
    )

    rid = uuid.uuid4().hex[:16]
    td = _parse_date(trade_date) or _today_ist()
    raw = file.file.read(MAX_UPLOAD_BYTES + 1)
    if len(raw) > MAX_UPLOAD_BYTES:
        ops_event("upload_http", rid=rid, td=td.isoformat(), http=413, code="CSV_TOO_LARGE")
        raise _upload_error(
            413,
            code="CSV_TOO_LARGE",
            message="CSV file too large (max 10 MB). Nothing was saved.",
            request_id=rid,
            stage={"csv": "REJECTED"},
        )
    try:
        result = process_csv_upload(
            raw_bytes=raw,
            filename=file.filename or "preopen.csv",
            trade_date=td,
            uploaded_by=getattr(user, "id", None),
            request_id=rid,
        )
    except KairosCsvError as exc:
        ops_event("upload_http", rid=rid, td=td.isoformat(), http=400, code="CSV_INVALID", error=str(exc))
        raise _upload_error(
            400,
            code="CSV_INVALID",
            message=str(exc),
            request_id=rid,
            stage={"csv": "INVALID"},
        ) from exc
    except KairosUploadConflict as exc:
        ops_event(
            "upload_http",
            rid=rid,
            td=td.isoformat(),
            http=409,
            code=exc.code,
            existing_upload_id=(exc.existing_upload or {}).get("id"),
            evidence=",".join(f"{k}:{v}" for k, v in exc.evidence.items()),
        )
        raise _upload_error(
            409,
            code=exc.code,
            message=exc.message,
            request_id=rid,
            stage={"csv": "PARSED", "stage1": "EXISTING_KEPT", "session": "EXISTING_KEPT"},
            trade_date=td.isoformat(),
            existing_upload=exc.existing_upload,
            stage2_evidence=exc.evidence,
        ) from exc
    except Exception as exc:
        logger.exception("kairos upload failed rid=%s td=%s", rid, td)
        persisted = find_persisted_upload(td, raw)
        if not persisted:
            ops_event("upload_http", rid=rid, td=td.isoformat(), http=500, code="UPLOAD_FAILED", error=str(exc))
            raise _upload_error(
                500,
                code="UPLOAD_FAILED",
                message="Upload failed before Stage 1 was saved. It is safe to upload the same CSV again.",
                request_id=rid,
                stage={"csv": "UNKNOWN", "stage1": "NOT_SAVED", "session": "NOT_SAVED"},
            ) from exc
        from backend.services.kairos.config import UPLOAD_OUTCOME_IDEMPOTENT
        from backend.services.kairos.service import _upload_result, get_stage2_session

        result = _upload_result(
            outcome=UPLOAD_OUTCOME_IDEMPOTENT,
            td=td,
            sha=persisted.get("csv_sha256") or "",
            request_id=rid,
            upload=persisted,
            session=get_stage2_session(td),
            timings={},
        )
        result["warning"] = "Stage 1 was saved, but the server hit an error afterwards."

    _upload_ws_followup(result, background_tasks, td)
    ops_event(
        "upload_http",
        rid=rid,
        td=td.isoformat(),
        http=200,
        outcome=result.get("outcome"),
        upload_id=result.get("upload_id"),
        ws=result["status"].get("ws"),
        total_ms=(result.get("timings_ms") or {}).get("total"),
    )
    return result


@router.post("/arm-ws")
def arm_ws(
    trade_date: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Retry / (re)arm the Kairos FUT WebSocket independently of CSV upload (idempotent)."""
    from backend.services.kairos.service import arm_kairos_ws_tracked, get_ws_arm_state

    td = _parse_date(trade_date)
    res = arm_kairos_ws_tracked(trade_date=td, source="manual_retry")
    res["state"] = get_ws_arm_state(td)
    if res.get("status") == "IN_PROGRESS":
        raise HTTPException(
            status_code=409,
            detail={"code": "WS_ARM_IN_PROGRESS", "message": "A WS arm is already in progress.", **res},
        )
    if not res.get("ok"):
        raise HTTPException(
            status_code=503,
            detail={
                "code": "WS_ARM_FAILED",
                "message": "WS arming failed: " + str(res.get("error") or "unknown error"),
                **res,
            },
        )
    return res


@router.get("/ws-state")
def ws_state(
    trade_date: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.service import get_ws_arm_state

    return {"ok": True, "state": get_ws_arm_state(_parse_date(trade_date))}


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


@router.get("/events")
def stage2_events(
    trade_date: Optional[str] = None,
    symbol: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.persistence import list_stage2_events
    from backend.services.kairos.service import _today_ist

    td = _parse_date(trade_date) or _today_ist()
    return {
        "ok": True,
        "trade_date": td.isoformat(),
        "events": list_stage2_events(td, symbol=symbol),
    }


@router.get("/trade-log")
def trade_log(
    limit_days: int = 60,
    bias: Optional[str] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Date-grouped Stage 1 qualified Bullish & Bearish symbols (not raw CSV rows)."""
    from backend.services.kairos.service import get_trade_log_payload

    return get_trade_log_payload(limit_days=limit_days, bias=bias)


class KairosTrackTradeBody(BaseModel):
    symbol: str
    trade_date: Optional[str] = None
    side: Optional[str] = None  # BUY | SELL (optional; defaults to Stage 1 bias)
    entry_price: Optional[float] = None  # Mandatory for ACTUAL (actual broker execution price)
    quantity: Optional[int] = None
    broker_order_id: Optional[str] = None
    notes: Optional[str] = None


class KairosCloseTradeBody(BaseModel):
    exit_price: Optional[float] = None
    exit_reason: Optional[str] = None


@router.get("/trades")
def list_trades(
    trade_date: Optional[str] = None,
    active_only: bool = False,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    from backend.services.kairos.persistence import list_kairos_trades
    from backend.services.kairos.service import _today_ist

    td = _parse_date(trade_date) or _today_ist()
    return {
        "ok": True,
        "trade_date": td.isoformat(),
        "trades": list_kairos_trades(td, active_only=active_only),
    }


@router.post("/trades/paper")
def start_paper_trade(
    body: KairosTrackTradeBody,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Start paper-trade exit monitoring for a CONFIRMED Stage 2 signal (no broker order)."""
    from backend.services.kairos.config import TRADE_TYPE_PAPER
    from backend.services.kairos.service import _today_ist, open_tracked_trade

    td = _parse_date(body.trade_date) or _today_ist()
    try:
        tr = open_tracked_trade(
            trade_date=td,
            symbol=body.symbol,
            trade_type=TRADE_TYPE_PAPER,
            entry_price=body.entry_price,
            side=body.side,
            quantity=body.quantity,
            notes=body.notes,
        )
        return {"ok": True, "trade": tr}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/trades/actual")
def start_actual_trade(
    body: KairosTrackTradeBody,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Record an actual broker-executed trade (actual execution price) for monotonic EMA5/EMA9 exit monitoring."""
    from backend.services.kairos.config import TRADE_TYPE_ACTUAL
    from backend.services.kairos.service import _today_ist, open_tracked_trade

    td = _parse_date(body.trade_date) or _today_ist()
    try:
        tr = open_tracked_trade(
            trade_date=td,
            symbol=body.symbol,
            trade_type=TRADE_TYPE_ACTUAL,
            entry_price=body.entry_price,
            side=body.side,
            quantity=body.quantity,
            broker_order_id=body.broker_order_id,
            notes=body.notes,
        )
        return {"ok": True, "trade": tr}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/trades/{trade_id}/close")
def close_trade(
    trade_id: int,
    body: Optional[KairosCloseTradeBody] = None,
    _user: User = Depends(_auth_user),
) -> Dict[str, Any]:
    """Manually close/acknowledge a tracked PAPER or ACTUAL trade (works after 09:45 freeze)."""
    from backend.services.kairos.service import manual_close_tracked_trade

    closed = manual_close_tracked_trade(
        trade_id,
        exit_price=body.exit_price if body else None,
        exit_reason=body.exit_reason if body else None,
    )
    if not closed:
        raise HTTPException(status_code=404, detail="Tracked trade not found")
    return {"ok": True, "trade": closed}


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
    """Place a manual Upstox order initiated from the Kairos OpenAlgo Chart modal.

    Operator-initiated only. Observation-only mode does not block this endpoint
    (manual execution remains allowed); Stage 2 never auto-calls it.
    """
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
