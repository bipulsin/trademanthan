"""Pure 1-minute opening momentum evaluator for TWCTO Kairos.

Rules:
  - First 1-minute candle = 09:15 IST (closes at 09:16 IST).
  - BULLISH:
      * First 1m candle closes GREEN (close > open) -> ARMED.
      * Any subsequent closed 1m candle closes ABOVE first 1m high -> READY_BUY.
      * Record ready_time_hhmm (IST HH:MM when READY_BUY became active).
  - BEARISH:
      * First 1m candle closes RED (close < open) -> ARMED.
      * Any subsequent closed 1m candle closes BELOW first 1m low -> READY_SELL.
      * Record ready_time_hhmm (IST HH:MM when READY_SELL became active).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence

import pytz

from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    STAGE_ARMED,
    STAGE_INVALID,
    STAGE_READY_BUY,
    STAGE_READY_SELL,
    STAGE_WATCHING,
)

IST = pytz.timezone("Asia/Kolkata")


def _to_ist(raw: Any) -> Optional[datetime]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return IST.localize(raw) if raw.tzinfo is None else raw.astimezone(IST)
    s = str(raw).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return IST.localize(dt) if dt.tzinfo is None else dt.astimezone(IST)
    except ValueError:
        return None


def _normalize_closed_1m_bars(
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
) -> List[Dict[str, Any]]:
    """Filter to unique, chronological, closed 1m session bars (>= 09:15 IST)."""
    by_minute: Dict[datetime, Dict[str, Any]] = {}
    for raw in candles_1m or []:
        if not isinstance(raw, dict):
            continue
        ts = _to_ist(raw.get("timestamp") or raw.get("candle_time") or raw.get("minute_start"))
        if ts is None:
            continue
        ms = ts.replace(second=0, microsecond=0)
        if ms.date() != session_date:
            continue
        if (ms.hour, ms.minute) < (9, 15) or (ms.hour, ms.minute) >= (15, 30):
            continue
        # Only closed 1m candles (bar end = minute_start + 1m <= now_ist).
        bar_end = ms + timedelta(minutes=1)
        if bar_end > now_ist:
            continue
        try:
            o = float(raw["open"])
            h = float(raw["high"])
            l = float(raw["low"])
            c = float(raw["close"])
        except (KeyError, TypeError, ValueError):
            continue
        if o <= 0 or h <= 0 or l <= 0 or c <= 0:
            continue
        by_minute[ms] = {
            "minute_start": ms,
            "bar_end": bar_end,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
        }
    return [by_minute[k] for k in sorted(by_minute.keys())]


def evaluate_1m_momentum(
    bias: str,
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: Optional[datetime] = None,
    existing_state: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Evaluate ARMED / READY_BUY / READY_SELL state from closed 1m session candles."""
    now = now_ist or datetime.now(IST)
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)

    prev = existing_state or {}
    # Once invalidated by the 1st 1m candle, never recompute.
    if prev.get("signal_stage") == STAGE_INVALID:
        return {
            "first_1m_open": prev.get("first_1m_open"),
            "first_1m_high": prev.get("first_1m_high"),
            "first_1m_low": prev.get("first_1m_low"),
            "first_1m_close": prev.get("first_1m_close"),
            "first_1m_color": prev.get("first_1m_color"),
            "signal_stage": STAGE_INVALID,
            "armed_at": None,
            "ready_at": None,
            "ready_time_hhmm": None,
            "ready_trigger_close": None,
            "last_bar_time": _to_ist(prev.get("last_bar_time")),
        }

    bars = _normalize_closed_1m_bars(candles_1m, session_date=session_date, now_ist=now)

    first_bar = next(
        (b for b in bars if b["minute_start"].hour == 9 and b["minute_start"].minute == 15),
        None,
    )
    last_bar_time = bars[-1]["minute_start"] if bars else _to_ist(prev.get("last_bar_time"))

    # Preserve previously captured first 1m bar if memory/feed later dropped it.
    if first_bar is None and prev.get("first_1m_open") is not None:
        first_bar = {
            "minute_start": IST.localize(
                datetime(session_date.year, session_date.month, session_date.day, 9, 15, 0)
            ),
            "bar_end": IST.localize(
                datetime(session_date.year, session_date.month, session_date.day, 9, 16, 0)
            ),
            "open": float(prev["first_1m_open"]),
            "high": float(prev["first_1m_high"]),
            "low": float(prev["first_1m_low"]),
            "close": float(prev["first_1m_close"]),
        }

    if first_bar is None:
        return {
            "first_1m_open": None,
            "first_1m_high": None,
            "first_1m_low": None,
            "first_1m_close": None,
            "first_1m_color": None,
            "signal_stage": STAGE_WATCHING,
            "armed_at": None,
            "ready_at": None,
            "ready_time_hhmm": None,
            "ready_trigger_close": None,
            "last_bar_time": last_bar_time,
        }

    f_open = float(first_bar["open"])
    f_high = float(first_bar["high"])
    f_low = float(first_bar["low"])
    f_close = float(first_bar["close"])
    if f_close > f_open:
        f_color = "GREEN"
    elif f_close < f_open:
        f_color = "RED"
    else:
        f_color = "DOJI"

    stage = STAGE_WATCHING
    armed_at = _to_ist(prev.get("armed_at"))
    ready_at = _to_ist(prev.get("ready_at"))
    ready_hhmm = prev.get("ready_time_hhmm")
    ready_close = prev.get("ready_trigger_close")

    b_upper = (bias or "").strip().upper()
    is_armed = (b_upper == BIAS_BULLISH and f_color == "GREEN") or (
        b_upper == BIAS_BEARISH and f_color == "RED"
    )

    if is_armed:
        stage = STAGE_ARMED
        if armed_at is None:
            armed_at = first_bar["bar_end"]

        # If READY was already recorded earlier today, keep earliest trigger time.
        target_ready = STAGE_READY_BUY if b_upper == BIAS_BULLISH else STAGE_READY_SELL
        if prev.get("signal_stage") == target_ready and ready_hhmm:
            stage = target_ready
        else:
            for bar in bars:
                if (bar["minute_start"].hour, bar["minute_start"].minute) <= (9, 15):
                    continue
                if b_upper == BIAS_BULLISH and bar["close"] > f_high:
                    stage = STAGE_READY_BUY
                    ready_at = bar["bar_end"]
                    ready_hhmm = bar["bar_end"].strftime("%H:%M")
                    ready_close = float(bar["close"])
                    break
                if b_upper == BIAS_BEARISH and bar["close"] < f_low:
                    stage = STAGE_READY_SELL
                    ready_at = bar["bar_end"]
                    ready_hhmm = bar["bar_end"].strftime("%H:%M")
                    ready_close = float(bar["close"])
                    break
    else:
        # 1st 1m candle did not match bias (not green for BULLISH, not red for BEARISH) -> INVALID.
        stage = STAGE_INVALID
        armed_at = None
        ready_at = None
        ready_hhmm = None
        ready_close = None

    return {
        "first_1m_open": f_open,
        "first_1m_high": f_high,
        "first_1m_low": f_low,
        "first_1m_close": f_close,
        "first_1m_color": f_color,
        "signal_stage": stage,
        "armed_at": armed_at,
        "ready_at": ready_at,
        "ready_time_hhmm": ready_hhmm,
        "ready_trigger_close": ready_close,
        "last_bar_time": last_bar_time,
    }
