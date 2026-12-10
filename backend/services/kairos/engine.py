"""Pure Stage 2 live opening-momentum & monotonic exit engine for TWCTO Kairos.

Stage 2 rules:
  - Operates on NSE F&O futures 1-minute completed candles from 09:15 IST onward.
  - Cutoff / daily freeze at 09:45:00 IST (09:44 candle closing at 09:45:00 is last scan bar).
  - Reference candle: 09:15 AM opening range (high, low, individual volume).
  - Subsequent 1m candles (09:16, 09:17, or later) evaluated for:
      1. Opening range breakout (close > 09:15 high for Bullish; close < 09:15 low for Bearish).
      2. Session VWAP alignment (above VWAP for Bullish; below VWAP for Bearish).
      3. Individual completed 1m candle volume quality (STRONG / MODERATE / WEAK;
         comparing breakout volume against preceding completed candles, treating 09:15 as reference).
      4. Multi-candle breakout acceptance (never firing CONFIRMED BUY/SELL on one isolated bar).
  - Exit methodology (separate for PAPER / ACTUAL tracked trades; monitoring only):
      - EMA5 and EMA9 update ONLY on completed 1-minute candles.
      - Before +1.0% favourable move from actual execution price:
          * Bullish stop = MAX(prev_stop, EMA5, prev_completed_1m_low)
          * Bearish stop = MIN(prev_stop, EMA5, prev_completed_1m_high)
      - After +1.0% favourable move from actual execution price:
          * Permanently switch to EMA9 trailing:
          * Bullish stop = MAX(prev_stop, EMA9)
          * Bearish stop = MIN(prev_stop, EMA9)
      - Stops NEVER loosen. Breach detection is intrabar via live LTP.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pytz

from backend.services.kairos.config import (
    ACC_ACCEPTED,
    ACC_HOLDING,
    ACC_PENDING,
    ACC_REJECTED,
    BIAS_BEARISH,
    BIAS_BULLISH,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    PROFIT_TRAIL_SWITCH_PCT,
    S2_BREAKOUT_DETECTED,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_FAILED_BREAKOUT,
    S2_INVALIDATED,
    S2_VOLUME_CONFIRMED,
    S2_WAITING,
    STAGE2_FREEZE_HHMM,
    STAGE_ARMED,
    STAGE_INVALID,
    STAGE_READY_BUY,
    STAGE_READY_SELL,
    STAGE_WATCHING,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_STOP_BREACHED,
    TRAIL_EMA5_PREV,
    TRAIL_EMA9,
    VOL_MODERATE,
    VOL_PENDING,
    VOL_STRONG,
    VOL_UNAVAILABLE,
    VOL_WEAK,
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


def _round_opt(v: Optional[float], digits: int = 4) -> Optional[float]:
    if v is None:
        return None
    try:
        return round(float(v), digits)
    except (TypeError, ValueError):
        return None


def select_stage2_candidates_from_rows(
    rows: Sequence[Dict[str, Any]],
    *,
    max_per_side: int = MAX_STAGE2_CANDIDATES_PER_SIDE,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Select top-N Bullish and top-N Bearish Stage 1 rows using Stage 1 ranking order.

    Stage 1 ranking order: qty_ratio_infinite DESC, qty_ratio DESC, symbol ASC.
    Assigns 1-based ``stage1_rank`` within each direction. Never mutates Stage 1 fields.
    """
    def _rank_key(r: Dict[str, Any]) -> Tuple[int, float, str]:
        return (
            0 if r.get("qty_ratio_infinite") else 1,
            -float(r.get("qty_ratio") or 0.0),
            str(r.get("symbol") or "").upper(),
        )

    bulls = sorted(
        [dict(r) for r in rows if r.get("bias") == BIAS_BULLISH],
        key=_rank_key,
    )[: max(0, int(max_per_side))]
    bears = sorted(
        [dict(r) for r in rows if r.get("bias") == BIAS_BEARISH],
        key=_rank_key,
    )[: max(0, int(max_per_side))]

    for i, r in enumerate(bulls, start=1):
        r["stage1_rank"] = i
        r["stage2_selected"] = True
    for i, r in enumerate(bears, start=1):
        r["stage1_rank"] = i
        r["stage2_selected"] = True
    return bulls, bears


def _normalize_closed_1m_bars(
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
    cutoff_ist: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Filter to unique, chronological, completed 1m session bars (>= 09:15 IST)."""
    by_minute: Dict[datetime, Dict[str, Any]] = {}
    eff_end = now_ist if cutoff_ist is None else min(now_ist, cutoff_ist)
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
        bar_end = ms + timedelta(minutes=1)
        if bar_end > eff_end:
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
        vol_raw = raw.get("volume")
        vol: Optional[float] = None
        if vol_raw is not None:
            try:
                vf = float(vol_raw)
                if vf >= 0:
                    vol = vf
            except (TypeError, ValueError):
                vol = None
        by_minute[ms] = {
            "minute_start": ms,
            "bar_end": bar_end,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": vol,
        }
    return [by_minute[k] for k in sorted(by_minute.keys())]


def compute_ema_series(closes: Sequence[float], period: int) -> List[float]:
    """Compute standard EMA series strictly over completed 1-minute candle closes."""
    if not closes or period <= 0:
        return []
    alpha = 2.0 / (float(period) + 1.0)
    out: List[float] = []
    ema = float(closes[0])
    out.append(ema)
    for px in closes[1:]:
        ema = alpha * float(px) + (1.0 - alpha) * ema
        out.append(ema)
    return out


def compute_vwap_series(bars: Sequence[Dict[str, Any]]) -> List[Optional[float]]:
    """Compute cumulative session VWAP from completed 1-minute OHLCV bars starting 09:15."""
    cum_pv = 0.0
    cum_vol = 0.0
    out: List[Optional[float]] = []
    for b in bars:
        tp = (float(b["high"]) + float(b["low"]) + float(b["close"])) / 3.0
        v = b.get("volume")
        if v is not None and float(v) > 0:
            vf = float(v)
            cum_pv += tp * vf
            cum_vol += vf
        if cum_vol > 0:
            out.append(cum_pv / cum_vol)
        else:
            out.append(None)
    return out


def classify_breakout_volume(
    breakout_vol: Optional[float],
    preceding_vols: Sequence[Optional[float]],
    or_vol: Optional[float],
) -> Tuple[str, Optional[float], Optional[float], Optional[float]]:
    """Classify individual completed 1-minute breakout volume into STRONG / MODERATE / WEAK.

    Rules:
      - Uses ONLY individual completed 1-minute candle volume (never cumulative volume).
      - Compares breakout candle volume against the average of preceding completed 1m candles.
      - Treats 09:15 opening candle volume as a reference, NOT an absolute hurdle.
      - Guarantees EVERY numeric volume >= 0 receives a valid STRONG / MODERATE / WEAK label.
        Returns UNAVAILABLE only when broker volume is missing (None).

    Returns: ``(classification, ratio_to_prev, ratio_to_or, avg_prev_vol)``.
    """
    ratio_or: Optional[float] = None
    if breakout_vol is not None and or_vol is not None and float(or_vol) > 0:
        ratio_or = float(breakout_vol) / float(or_vol)

    if breakout_vol is None:
        return VOL_UNAVAILABLE, None, None, None

    bv = float(breakout_vol)
    if bv <= 0:
        return VOL_WEAK, 0.0, ratio_or, None

    # Preceding completed candles: index 0 is 09:15 (reference), indices 1.. are post-open bars.
    valid_all = [float(v) for v in preceding_vols if v is not None and float(v) >= 0]
    post_open_pos = [float(v) for v in preceding_vols[1:] if v is not None and float(v) > 0]

    # Case A: Delayed breakout (09:17 or later) with post-open completed candles.
    if post_open_pos:
        avg_prev = sum(post_open_pos) / len(post_open_pos)
        ratio_prev = bv / avg_prev
        if ratio_prev >= 1.0:
            return VOL_STRONG, ratio_prev, ratio_or, avg_prev
        if ratio_prev >= 0.50:
            return VOL_MODERATE, ratio_prev, ratio_or, avg_prev
        return VOL_WEAK, ratio_prev, ratio_or, avg_prev

    # Case B: 09:16 breakout (only 09:15 precedes it) or all post-open bars had 0 volume.
    # Treat 09:15 volume as a reference, not an absolute 100% hurdle.
    if or_vol is not None and float(or_vol) > 0:
        avg_prev = float(or_vol)
        ratio_prev = bv / avg_prev
        if ratio_prev >= 0.75:
            return VOL_STRONG, ratio_prev, ratio_or, avg_prev
        if ratio_prev >= 0.35:
            return VOL_MODERATE, ratio_prev, ratio_or, avg_prev
        return VOL_WEAK, ratio_prev, ratio_or, avg_prev

    # Case C: Any remaining positive volume when preceding average is 0/absent.
    if valid_all:
        avg_prev = sum(valid_all) / len(valid_all)
        if avg_prev > 0:
            ratio_prev = bv / avg_prev
            if ratio_prev >= 1.0:
                return VOL_STRONG, ratio_prev, ratio_or, avg_prev
            if ratio_prev >= 0.50:
                return VOL_MODERATE, ratio_prev, ratio_or, avg_prev
            return VOL_WEAK, ratio_prev, ratio_or, avg_prev
    return VOL_MODERATE, None, ratio_or, 0.0


def _is_heavy_rejection(bar: Dict[str, Any], *, is_bull: bool, breakout_mid: float) -> bool:
    """Detect immediate sharp rejection candle with strong opposite-side pressure."""
    o = float(bar["open"])
    h = float(bar["high"])
    l = float(bar["low"])
    c = float(bar["close"])
    body = abs(c - o)
    if is_bull:
        upper_wick = h - max(o, c)
        return c < o and upper_wick > max(body * 1.8, 0.01) and c < breakout_mid
    lower_wick = min(o, c) - l
    return c > o and lower_wick > max(body * 1.8, 0.01) and c > breakout_mid


def _legacy_stage_from_s2(s2_state: str, *, has_0915: bool) -> str:
    """Map Stage 2 state cleanly to legacy signal_stage column for compatibility."""
    if s2_state == S2_CONFIRMED_BUY:
        return STAGE_READY_BUY
    if s2_state == S2_CONFIRMED_SELL:
        return STAGE_READY_SELL
    if s2_state in (S2_INVALIDATED, S2_FAILED_BREAKOUT):
        return STAGE_INVALID
    if s2_state in (S2_VOLUME_CONFIRMED, S2_BREAKOUT_DETECTED):
        return STAGE_ARMED
    return STAGE_ARMED if has_0915 else STAGE_WATCHING


def evaluate_stage2(
    bias: str,
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: Optional[datetime] = None,
    live_snapshot: Optional[Dict[str, Any]] = None,
    existing_state: Optional[Dict[str, Any]] = None,
    frozen: bool = False,
    cutoff_hhmm: Tuple[int, int] = STAGE2_FREEZE_HHMM,
) -> Dict[str, Any]:
    """Evaluate Stage 2 live opening-momentum state on completed 1m NSE_FO futures candles.

    - Strictly enforces ``cutoff_hhmm`` (default 09:45:00 IST): bars ending after cutoff
      cannot generate new signals or state transitions.
    - When ``frozen=True``, returns the preserved frozen state verbatim with zero new events.
    - Computes EMA5 & EMA9 strictly on completed 1-minute candles (never tick-fluctuating).
    """
    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    prev = existing_state or {}
    snap = live_snapshot or {}

    # All completed bars up to now (used for EMA5/EMA9 & prev 1m L/H display even post-09:45).
    all_completed = _normalize_closed_1m_bars(
        candles_1m, session_date=session_date, now_ist=now, cutoff_ist=None
    )
    all_closes = [b["close"] for b in all_completed]
    ema5_all = compute_ema_series(all_closes, 5)
    ema9_all = compute_ema_series(all_closes, 9)
    vwap_all = compute_vwap_series(all_completed)

    latest_ema5 = ema5_all[-1] if ema5_all else prev.get("ema_5")
    latest_ema9 = ema9_all[-1] if ema9_all else prev.get("ema_9")
    latest_bar = all_completed[-1] if all_completed else None
    latest_vwap_calc = vwap_all[-1] if vwap_all else prev.get("vwap")
    live_atp = snap.get("atp")
    eff_live_vwap = float(live_atp) if (live_atp is not None and float(live_atp) > 0) else latest_vwap_calc

    # Individual current 1m candle volume: prefer live forming delta vol when complete,
    # else latest completed bar's individual volume (never cumulative vtt).
    forming_vol = snap.get("forming_vol")
    forming_complete = bool(snap.get("forming_vol_complete")) and forming_vol is not None
    if forming_complete:
        curr_1m_vol = float(forming_vol)
        curr_1m_vol_complete = True
    elif latest_bar is not None and latest_bar.get("volume") is not None:
        curr_1m_vol = float(latest_bar["volume"])
        curr_1m_vol_complete = True
    else:
        curr_1m_vol = prev.get("current_1m_volume")
        curr_1m_vol_complete = bool(prev.get("current_1m_vol_complete"))

    # If daily Stage 2 session is already frozen, preserve Stage 2 classification verbatim.
    if frozen or prev.get("stage2_frozen"):
        preserved_s2 = prev.get("stage2_state") or S2_WAITING
        return {
            "first_1m_open": prev.get("first_1m_open"),
            "first_1m_high": prev.get("first_1m_high"),
            "first_1m_low": prev.get("first_1m_low"),
            "first_1m_close": prev.get("first_1m_close"),
            "first_1m_color": prev.get("first_1m_color"),
            "first_1m_volume": prev.get("first_1m_volume"),
            "current_1m_volume": curr_1m_vol,
            "current_1m_vol_complete": curr_1m_vol_complete,
            "breakout_level": prev.get("breakout_level"),
            "breakout_at": _to_ist(prev.get("breakout_at")),
            "breakout_volume": prev.get("breakout_volume"),
            "vwap": _round_opt(eff_live_vwap, 4),
            "ema_5": _round_opt(latest_ema5, 4),
            "ema_9": _round_opt(latest_ema9, 4),
            "prev_1m_low": latest_bar["low"] if latest_bar else prev.get("prev_1m_low"),
            "prev_1m_high": latest_bar["high"] if latest_bar else prev.get("prev_1m_high"),
            "vol_confirm_status": prev.get("vol_confirm_status") or VOL_PENDING,
            "vol_ratio_prev": prev.get("vol_ratio_prev"),
            "vol_ratio_or": prev.get("vol_ratio_or"),
            "acceptance_status": prev.get("acceptance_status") or ACC_PENDING,
            "stage2_state": preserved_s2,
            "stage2_reason": prev.get("stage2_reason"),
            "signal_at": _to_ist(prev.get("signal_at")),
            "stage2_frozen": True,
            "signal_stage": prev.get("signal_stage") or _legacy_stage_from_s2(
                preserved_s2, has_0915=prev.get("first_1m_open") is not None
            ),
            "armed_at": _to_ist(prev.get("armed_at")),
            "ready_at": _to_ist(prev.get("ready_at")),
            "ready_time_hhmm": prev.get("ready_time_hhmm"),
            "ready_trigger_close": prev.get("ready_trigger_close"),
            "last_bar_time": latest_bar["minute_start"] if latest_bar else _to_ist(prev.get("last_bar_time")),
            "events": [],
        }

    # Scan bars strictly capped at cutoff (09:45:00 IST -> 09:44 bar is final scan bar).
    cutoff_ist = IST.localize(
        datetime(session_date.year, session_date.month, session_date.day, cutoff_hhmm[0], cutoff_hhmm[1], 0)
    )
    scan_bars = _normalize_closed_1m_bars(
        candles_1m, session_date=session_date, now_ist=now, cutoff_ist=cutoff_ist
    )
    scan_vwap = compute_vwap_series(scan_bars)

    first_idx = next(
        (i for i, b in enumerate(scan_bars) if b["minute_start"].hour == 9 and b["minute_start"].minute == 15),
        None,
    )

    if first_idx is None:
        reason = (
            "09:15 opening candle missing / no trades in futures"
            if scan_bars
            else "Awaiting 09:15 AM opening candle close"
        )
        return {
            "first_1m_open": None,
            "first_1m_high": None,
            "first_1m_low": None,
            "first_1m_close": None,
            "first_1m_color": None,
            "first_1m_volume": None,
            "current_1m_volume": curr_1m_vol,
            "current_1m_vol_complete": curr_1m_vol_complete,
            "breakout_level": None,
            "breakout_at": None,
            "breakout_volume": None,
            "vwap": _round_opt(eff_live_vwap, 4),
            "ema_5": _round_opt(latest_ema5, 4),
            "ema_9": _round_opt(latest_ema9, 4),
            "prev_1m_low": latest_bar["low"] if latest_bar else None,
            "prev_1m_high": latest_bar["high"] if latest_bar else None,
            "vol_confirm_status": VOL_PENDING,
            "vol_ratio_prev": None,
            "vol_ratio_or": None,
            "acceptance_status": ACC_PENDING,
            "stage2_state": S2_WAITING,
            "stage2_reason": reason,
            "signal_at": None,
            "stage2_frozen": False,
            "signal_stage": STAGE_WATCHING,
            "armed_at": None,
            "ready_at": None,
            "ready_time_hhmm": None,
            "ready_trigger_close": None,
            "last_bar_time": latest_bar["minute_start"] if latest_bar else None,
            "events": [],
        }

    or_bar = scan_bars[first_idx]
    or_high = float(or_bar["high"])
    or_low = float(or_bar["low"])
    or_open = float(or_bar["open"])
    or_close = float(or_bar["close"])
    or_vol = or_bar.get("volume")
    or_color = "GREEN" if or_close > or_open else ("RED" if or_close < or_open else "DOJI")
    is_bull = bias == BIAS_BULLISH
    is_bear = bias == BIAS_BEARISH
    breakout_level = or_high if is_bull else (or_low if is_bear else None)

    state = S2_WAITING
    vol_status = VOL_PENDING
    vol_ratio_prev: Optional[float] = None
    vol_ratio_or: Optional[float] = None
    acc_status = ACC_PENDING
    breakout_at: Optional[datetime] = None
    breakout_vol: Optional[float] = None
    breakout_close: Optional[float] = None
    breakout_mid: float = or_high if is_bull else or_low
    hold_count = 0
    signal_at: Optional[datetime] = None
    ready_trigger_close: Optional[float] = None
    reason = f"09:15 OR {or_low:.2f}–{or_high:.2f} set; awaiting {'breakout > ' + f'{or_high:.2f}' if is_bull else 'breakdown < ' + f'{or_low:.2f}'} & VWAP"
    events: List[Dict[str, Any]] = []

    def _transition(new_state: str, bar: Dict[str, Any], bar_vwap: Optional[float], msg: str) -> None:
        nonlocal state, reason
        if new_state == state:
            reason = msg
            return
        events.append(
            {
                "prev_state": state,
                "new_state": new_state,
                "event_time": bar["bar_end"],
                "bar_time": bar["minute_start"],
                "price": float(bar["close"]),
                "vwap": _round_opt(bar_vwap, 4),
                "candle_volume": bar.get("volume"),
                "reason": msg,
            }
        )
        state = new_state
        reason = msg

    # Replay every completed candle strictly after 09:15 up to 09:44 (closing at 09:45:00).
    for idx in range(first_idx + 1, len(scan_bars)):
        bar = scan_bars[idx]
        bar_vwap = scan_vwap[idx]
        c = float(bar["close"])
        o = float(bar["open"])
        hm = bar["minute_start"].strftime("%H:%M")

        # Once CONFIRMED BUY / SELL is locked, never duplicate or alter signal_at.
        if state in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL):
            break
        if state == S2_INVALIDATED:
            break

        # Effective VWAP alignment check (requires valid positive session VWAP).
        above_vwap = bar_vwap is not None and c > bar_vwap
        below_vwap = bar_vwap is not None and c < bar_vwap

        if is_bull:
            if state == S2_WAITING:
                # Decisive opposite break below 09:15 low AND below VWAP invalidates setup.
                if c < or_low and below_vwap:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} closed below 09:15 low ({or_low:.2f}) & VWAP ({bar_vwap:.2f})",
                    )
                    continue

                # Valid opening range breakout: closed above 09:15 high AND above VWAP.
                if c > or_high and above_vwap:
                    preceding_vols = [b.get("volume") for b in scan_bars[first_idx:idx]]
                    vol_status, vol_ratio_prev, vol_ratio_or, _avg_prev = classify_breakout_volume(
                        bar.get("volume"), preceding_vols, or_vol
                    )
                    breakout_at = bar["bar_end"]
                    breakout_vol = bar.get("volume")
                    breakout_close = c
                    breakout_mid = (o + c) / 2.0
                    hold_count = 0
                    acc_status = ACC_HOLDING
                    if vol_status == VOL_STRONG:
                        _transition(
                            S2_VOLUME_CONFIRMED,
                            bar,
                            bar_vwap,
                            f"{hm} breakout > {or_high:.2f} & VWAP with STRONG vol ({int(breakout_vol or 0):,}); awaiting acceptance",
                        )
                    else:
                        _transition(
                            S2_BREAKOUT_DETECTED,
                            bar,
                            bar_vwap,
                            f"{hm} breakout > {or_high:.2f} & VWAP ({vol_status} vol); awaiting price acceptance",
                        )
                elif c > or_high and not above_vwap:
                    reason = f"{hm} above ORH ({or_high:.2f}) but not above VWAP; waiting"

            elif state in (S2_BREAKOUT_DETECTED, S2_VOLUME_CONFIRMED):
                # Price falls below VWAP before confirmation -> INVALIDATED.
                if not above_vwap:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} closed below VWAP ({bar_vwap:.2f}) before breakout confirmation",
                    )
                    continue

                # Price reverses and closes back at/below 09:15 high -> FAILED BREAKOUT.
                if c <= or_high:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_FAILED_BREAKOUT,
                        bar,
                        bar_vwap,
                        f"{hm} reversed & lost 09:15 high ({or_high:.2f})",
                    )
                    continue

                # Holding above ORH & VWAP -> check rejection pressure & volume-tiered acceptance.
                if _is_heavy_rejection(bar, is_bull=True, breakout_mid=breakout_mid):
                    acc_status = ACC_HOLDING
                    reason = f"{hm} upper-wick rejection near {or_high:.2f}; awaiting cleaner hold"
                    continue

                hold_count += 1
                strong_follow_through = (
                    breakout_close is not None and c > breakout_close and c >= o
                )
                if vol_status == VOL_STRONG and hold_count >= 1:
                    acc_status = ACC_ACCEPTED
                    signal_at = bar["bar_end"]
                    ready_trigger_close = c
                    _transition(
                        S2_CONFIRMED_BUY,
                        bar,
                        bar_vwap,
                        f"{hm} accepted > {or_high:.2f} & VWAP (STRONG vol confirmed)",
                    )
                elif vol_status in (VOL_MODERATE, VOL_WEAK, VOL_UNAVAILABLE) and (
                    strong_follow_through or hold_count >= 2
                ):
                    acc_status = ACC_ACCEPTED
                    signal_at = bar["bar_end"]
                    ready_trigger_close = c
                    _transition(
                        S2_CONFIRMED_BUY,
                        bar,
                        bar_vwap,
                        f"{hm} strong price acceptance > {or_high:.2f} & VWAP ({vol_status} vol)",
                    )
                else:
                    acc_status = ACC_HOLDING
                    reason = f"{hm} holding > {or_high:.2f} & VWAP ({hold_count}/2 bars for {vol_status} vol)"

            elif state == S2_FAILED_BREAKOUT:
                if not above_vwap or c < or_low:
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} lost VWAP/ORL after failed breakout",
                    )

        elif is_bear:
            if state == S2_WAITING:
                # Decisive opposite break above 09:15 high AND above VWAP invalidates setup.
                if c > or_high and above_vwap:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} closed above 09:15 high ({or_high:.2f}) & VWAP ({bar_vwap:.2f})",
                    )
                    continue

                # Valid opening range breakdown: closed below 09:15 low AND below VWAP.
                if c < or_low and below_vwap:
                    preceding_vols = [b.get("volume") for b in scan_bars[first_idx:idx]]
                    vol_status, vol_ratio_prev, vol_ratio_or, _avg_prev = classify_breakout_volume(
                        bar.get("volume"), preceding_vols, or_vol
                    )
                    breakout_at = bar["bar_end"]
                    breakout_vol = bar.get("volume")
                    breakout_close = c
                    breakout_mid = (o + c) / 2.0
                    hold_count = 0
                    acc_status = ACC_HOLDING
                    if vol_status == VOL_STRONG:
                        _transition(
                            S2_VOLUME_CONFIRMED,
                            bar,
                            bar_vwap,
                            f"{hm} breakdown < {or_low:.2f} & VWAP with STRONG vol ({int(breakout_vol or 0):,}); awaiting acceptance",
                        )
                    else:
                        _transition(
                            S2_BREAKOUT_DETECTED,
                            bar,
                            bar_vwap,
                            f"{hm} breakdown < {or_low:.2f} & VWAP ({vol_status} vol); awaiting price acceptance",
                        )
                elif c < or_low and not below_vwap:
                    reason = f"{hm} below ORL ({or_low:.2f}) but not below VWAP; waiting"

            elif state in (S2_BREAKOUT_DETECTED, S2_VOLUME_CONFIRMED):
                # Price rises above VWAP before confirmation -> INVALIDATED.
                if not below_vwap:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} closed above VWAP ({bar_vwap:.2f}) before breakdown confirmation",
                    )
                    continue

                # Price reverses and closes back at/above 09:15 low -> FAILED BREAKOUT.
                if c >= or_low:
                    acc_status = ACC_REJECTED
                    _transition(
                        S2_FAILED_BREAKOUT,
                        bar,
                        bar_vwap,
                        f"{hm} reversed & reclaimed 09:15 low ({or_low:.2f})",
                    )
                    continue

                if _is_heavy_rejection(bar, is_bull=False, breakout_mid=breakout_mid):
                    acc_status = ACC_HOLDING
                    reason = f"{hm} lower-wick rejection near {or_low:.2f}; awaiting cleaner hold"
                    continue

                hold_count += 1
                strong_follow_through = (
                    breakout_close is not None and c < breakout_close and c <= o
                )
                if vol_status == VOL_STRONG and hold_count >= 1:
                    acc_status = ACC_ACCEPTED
                    signal_at = bar["bar_end"]
                    ready_trigger_close = c
                    _transition(
                        S2_CONFIRMED_SELL,
                        bar,
                        bar_vwap,
                        f"{hm} accepted < {or_low:.2f} & VWAP (STRONG vol confirmed)",
                    )
                elif vol_status in (VOL_MODERATE, VOL_WEAK, VOL_UNAVAILABLE) and (
                    strong_follow_through or hold_count >= 2
                ):
                    acc_status = ACC_ACCEPTED
                    signal_at = bar["bar_end"]
                    ready_trigger_close = c
                    _transition(
                        S2_CONFIRMED_SELL,
                        bar,
                        bar_vwap,
                        f"{hm} strong price acceptance < {or_low:.2f} & VWAP ({vol_status} vol)",
                    )
                else:
                    acc_status = ACC_HOLDING
                    reason = f"{hm} holding < {or_low:.2f} & VWAP ({hold_count}/2 bars for {vol_status} vol)"

            elif state == S2_FAILED_BREAKOUT:
                if not below_vwap or c > or_high:
                    _transition(
                        S2_INVALIDATED,
                        bar,
                        bar_vwap,
                        f"{hm} reclaimed VWAP/ORH after failed breakdown",
                    )

    # Preserve immutable signal_at if already confirmed previously.
    if prev.get("stage2_state") in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL) and prev.get("signal_at"):
        signal_at = _to_ist(prev["signal_at"]) or signal_at

    ready_hhmm = signal_at.strftime("%H:%M") if signal_at else None

    return {
        "first_1m_open": or_open,
        "first_1m_high": or_high,
        "first_1m_low": or_low,
        "first_1m_close": or_close,
        "first_1m_color": or_color,
        "first_1m_volume": or_vol,
        "current_1m_volume": curr_1m_vol,
        "current_1m_vol_complete": curr_1m_vol_complete,
        "breakout_level": breakout_level,
        "breakout_at": breakout_at,
        "breakout_volume": breakout_vol,
        "vwap": _round_opt(eff_live_vwap, 4),
        "ema_5": _round_opt(latest_ema5, 4),
        "ema_9": _round_opt(latest_ema9, 4),
        "prev_1m_low": latest_bar["low"] if latest_bar else None,
        "prev_1m_high": latest_bar["high"] if latest_bar else None,
        "vol_confirm_status": vol_status,
        "vol_ratio_prev": _round_opt(vol_ratio_prev, 3),
        "vol_ratio_or": _round_opt(vol_ratio_or, 3),
        "acceptance_status": acc_status,
        "stage2_state": state,
        "stage2_reason": reason,
        "signal_at": signal_at,
        "stage2_frozen": False,
        "signal_stage": _legacy_stage_from_s2(state, has_0915=True),
        "armed_at": breakout_at,
        "ready_at": signal_at,
        "ready_time_hhmm": ready_hhmm,
        "ready_trigger_close": ready_trigger_close,
        "last_bar_time": latest_bar["minute_start"] if latest_bar else None,
        "events": events,
    }


# ---------------------------------------------------------------------------
# Monotonic Trailing-Stop & Intrabar Breach Monitor (PAPER / ACTUAL trades)
# ---------------------------------------------------------------------------

def compute_monotonic_stop(
    *,
    side: str,
    prev_stop: Optional[float],
    ema_5: Optional[float],
    ema_9: Optional[float],
    prev_completed_1m_low: Optional[float],
    prev_completed_1m_high: Optional[float],
    profit_1pct_reached: bool,
) -> Tuple[Optional[float], Optional[str]]:
    """Compute monotonic protective/trailing stop (stops NEVER loosen).

    - Before +1% favourable move:
        * BUY:  MAX(prev_stop, EMA5, prev_completed_1m_low)
        * SELL: MIN(prev_stop, EMA5, prev_completed_1m_high)
    - After +1% favourable move (permanent EMA9 trailing):
        * BUY:  MAX(prev_stop, EMA9)
        * SELL: MIN(prev_stop, EMA9)
    """
    side_u = str(side or "").strip().upper()
    candidates: List[Tuple[float, str]] = []
    if prev_stop is not None:
        candidates.append((float(prev_stop), "PRIOR_STOP"))

    if profit_1pct_reached:
        if ema_9 is not None:
            candidates.append((float(ema_9), "EMA9"))
    else:
        if ema_5 is not None:
            candidates.append((float(ema_5), "EMA5"))
        if side_u == "BUY" and prev_completed_1m_low is not None:
            candidates.append((float(prev_completed_1m_low), "PREV_1M_LOW"))
        elif side_u == "SELL" and prev_completed_1m_high is not None:
            candidates.append((float(prev_completed_1m_high), "PREV_1M_HIGH"))

    if not candidates:
        return None, None

    if side_u == "BUY":
        best_val, best_src = max(candidates, key=lambda x: x[0])
        # If tied with prior stop, prefer the active indicator name if it equals best_val.
        for val, src in candidates:
            if src != "PRIOR_STOP" and abs(val - best_val) < 1e-9:
                best_src = src
                break
        return round(best_val, 4), best_src

    if side_u == "SELL":
        best_val, best_src = min(candidates, key=lambda x: x[0])
        for val, src in candidates:
            if src != "PRIOR_STOP" and abs(val - best_val) < 1e-9:
                best_src = src
                break
        return round(best_val, 4), best_src

    return None, None


def update_trade_on_completed_bar(
    trade: Dict[str, Any],
    *,
    ema_5: Optional[float],
    ema_9: Optional[float],
    prev_completed_1m_low: Optional[float],
    prev_completed_1m_high: Optional[float],
    completed_bar_high: Optional[float] = None,
    completed_bar_low: Optional[float] = None,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Update completed-bar EMAs & tighten monotonic stop for an ACTIVE trade.

    EMA5/EMA9 ONLY change here (completed 1m candles), never on intrabar ticks.
    """
    out = dict(trade)
    if out.get("status") != TRADE_STATUS_ACTIVE:
        return out

    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    side_u = str(out.get("side") or "").upper()
    entry = float(out["entry_price"])

    # Check if completed bar itself reached +1% favourable move.
    profit_1pct = bool(out.get("profit_1pct_reached"))
    peak = out.get("peak_favorable_price")
    if side_u == "BUY" and completed_bar_high is not None:
        peak = max(float(peak), float(completed_bar_high)) if peak is not None else float(completed_bar_high)
        if not profit_1pct and peak >= entry * (1.0 + PROFIT_TRAIL_SWITCH_PCT):
            profit_1pct = True
            out["profit_1pct_at"] = now
    elif side_u == "SELL" and completed_bar_low is not None:
        peak = min(float(peak), float(completed_bar_low)) if peak is not None else float(completed_bar_low)
        if not profit_1pct and peak <= entry * (1.0 - PROFIT_TRAIL_SWITCH_PCT):
            profit_1pct = True
            out["profit_1pct_at"] = now

    out["peak_favorable_price"] = _round_opt(peak, 4)
    out["profit_1pct_reached"] = profit_1pct
    out["trailing_mode"] = TRAIL_EMA9 if profit_1pct else TRAIL_EMA5_PREV
    out["last_ema_5"] = _round_opt(ema_5, 4)
    out["last_ema_9"] = _round_opt(ema_9, 4)
    out["last_prev_1m_low"] = _round_opt(prev_completed_1m_low, 4)
    out["last_prev_1m_high"] = _round_opt(prev_completed_1m_high, 4)

    new_stop, stop_src = compute_monotonic_stop(
        side=side_u,
        prev_stop=out.get("active_stop"),
        ema_5=ema_5,
        ema_9=ema_9,
        prev_completed_1m_low=prev_completed_1m_low,
        prev_completed_1m_high=prev_completed_1m_high,
        profit_1pct_reached=profit_1pct,
    )
    out["active_stop"] = new_stop
    out["stop_source"] = stop_src
    return out


def evaluate_trade_intrabar_tick(
    trade: Dict[str, Any],
    *,
    live_ltp: float,
    now_ist: Optional[datetime] = None,
) -> Tuple[Dict[str, Any], bool]:
    """Evaluate one live LTP tick for +1% transition & intrabar stop breach.

    Does NOT recompute EMA5/EMA9 (they remain anchored to completed 1m candles).
    Returns ``(updated_trade_dict, changed_persist_worthy)``.
    """
    out = dict(trade)
    if out.get("status") != TRADE_STATUS_ACTIVE:
        return out, False
    ltp = float(live_ltp)
    if ltp <= 0:
        return out, False

    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    side_u = str(out.get("side") or "").upper()
    entry = float(out["entry_price"])
    changed = False
    out["last_ltp"] = round(ltp, 4)

    # 1. Update peak favourable price & check +1.0% threshold from execution price.
    prev_peak = out.get("peak_favorable_price")
    profit_1pct = bool(out.get("profit_1pct_reached"))
    if side_u == "BUY":
        new_peak = max(float(prev_peak), ltp) if prev_peak is not None else ltp
        if prev_peak is None or new_peak > float(prev_peak):
            out["peak_favorable_price"] = round(new_peak, 4)
        if not profit_1pct and ltp >= entry * (1.0 + PROFIT_TRAIL_SWITCH_PCT):
            profit_1pct = True
            out["profit_1pct_reached"] = True
            out["profit_1pct_at"] = now
            out["trailing_mode"] = TRAIL_EMA9
            # Permanently switch stop to MAX(prev_stop, completed_ema_9) — never loosens.
            new_stop, stop_src = compute_monotonic_stop(
                side="BUY",
                prev_stop=out.get("active_stop"),
                ema_5=out.get("last_ema_5"),
                ema_9=out.get("last_ema_9"),
                prev_completed_1m_low=out.get("last_prev_1m_low"),
                prev_completed_1m_high=out.get("last_prev_1m_high"),
                profit_1pct_reached=True,
            )
            out["active_stop"] = new_stop
            out["stop_source"] = stop_src
            changed = True
    elif side_u == "SELL":
        new_peak = min(float(prev_peak), ltp) if prev_peak is not None else ltp
        if prev_peak is None or new_peak < float(prev_peak):
            out["peak_favorable_price"] = round(new_peak, 4)
        if not profit_1pct and ltp <= entry * (1.0 - PROFIT_TRAIL_SWITCH_PCT):
            profit_1pct = True
            out["profit_1pct_reached"] = True
            out["profit_1pct_at"] = now
            out["trailing_mode"] = TRAIL_EMA9
            new_stop, stop_src = compute_monotonic_stop(
                side="SELL",
                prev_stop=out.get("active_stop"),
                ema_5=out.get("last_ema_5"),
                ema_9=out.get("last_ema_9"),
                prev_completed_1m_low=out.get("last_prev_1m_low"),
                prev_completed_1m_high=out.get("last_prev_1m_high"),
                profit_1pct_reached=True,
            )
            out["active_stop"] = new_stop
            out["stop_source"] = stop_src
            changed = True

    # 2. Intrabar stop breach check (monitoring alert only; no automated broker exit).
    active_stop = out.get("active_stop")
    if active_stop is not None:
        stop_f = float(active_stop)
        breached = (side_u == "BUY" and ltp <= stop_f) or (side_u == "SELL" and ltp >= stop_f)
        if breached:
            src = out.get("stop_source") or (TRAIL_EMA9 if profit_1pct else TRAIL_EMA5_PREV)
            out["status"] = TRADE_STATUS_STOP_BREACHED
            out["breach_price"] = round(ltp, 4)
            out["breach_at"] = now
            out["exit_reason"] = f"INTRABAR_{src}_BREACH ({ltp:.2f} vs stop {stop_f:.2f})"
            changed = True

    return out, changed


# ---------------------------------------------------------------------------
# Legacy Stage 2 evaluator (preserved intact for existing regression tests)
# ---------------------------------------------------------------------------

def evaluate_1m_momentum(
    bias: str,
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: Optional[datetime] = None,
    existing_state: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Legacy evaluator preserved for backwards compatibility with existing tests."""
    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)

    prev = existing_state or {}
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
            "signal_stage": prev.get("signal_stage") or STAGE_WATCHING,
            "armed_at": _to_ist(prev.get("armed_at")),
            "ready_at": _to_ist(prev.get("ready_at")),
            "ready_time_hhmm": prev.get("ready_time_hhmm"),
            "ready_trigger_close": prev.get("ready_trigger_close"),
            "last_bar_time": last_bar_time,
        }

    o, h, l, c = first_bar["open"], first_bar["high"], first_bar["low"], first_bar["close"]
    color = "GREEN" if c > o else ("RED" if c < o else "DOJI")
    armed = (bias == BIAS_BULLISH and c > o) or (bias == BIAS_BEARISH and c < o)

    if not armed:
        return {
            "first_1m_open": o,
            "first_1m_high": h,
            "first_1m_low": l,
            "first_1m_close": c,
            "first_1m_color": color,
            "signal_stage": STAGE_INVALID,
            "armed_at": None,
            "ready_at": None,
            "ready_time_hhmm": None,
            "ready_trigger_close": None,
            "last_bar_time": last_bar_time,
        }

    armed_at = _to_ist(prev.get("armed_at")) or first_bar["bar_end"]
    if prev.get("signal_stage") in (STAGE_READY_BUY, STAGE_READY_SELL) and prev.get("ready_at"):
        return {
            "first_1m_open": o,
            "first_1m_high": h,
            "first_1m_low": l,
            "first_1m_close": c,
            "first_1m_color": color,
            "signal_stage": prev["signal_stage"],
            "armed_at": armed_at,
            "ready_at": _to_ist(prev.get("ready_at")),
            "ready_time_hhmm": prev.get("ready_time_hhmm"),
            "ready_trigger_close": prev.get("ready_trigger_close"),
            "last_bar_time": last_bar_time,
        }

    for b in bars:
        if b["minute_start"] <= first_bar["minute_start"]:
            continue
        if bias == BIAS_BULLISH and b["close"] > h:
            return {
                "first_1m_open": o,
                "first_1m_high": h,
                "first_1m_low": l,
                "first_1m_close": c,
                "first_1m_color": color,
                "signal_stage": STAGE_READY_BUY,
                "armed_at": armed_at,
                "ready_at": b["bar_end"],
                "ready_time_hhmm": b["bar_end"].strftime("%H:%M"),
                "ready_trigger_close": b["close"],
                "last_bar_time": last_bar_time,
            }
        if bias == BIAS_BEARISH and b["close"] < l:
            return {
                "first_1m_open": o,
                "first_1m_high": h,
                "first_1m_low": l,
                "first_1m_close": c,
                "first_1m_color": color,
                "signal_stage": STAGE_READY_SELL,
                "armed_at": armed_at,
                "ready_at": b["bar_end"],
                "ready_time_hhmm": b["bar_end"].strftime("%H:%M"),
                "ready_trigger_close": b["close"],
                "last_bar_time": last_bar_time,
            }

    return {
        "first_1m_open": o,
        "first_1m_high": h,
        "first_1m_low": l,
        "first_1m_close": c,
        "first_1m_color": color,
        "signal_stage": STAGE_ARMED,
        "armed_at": armed_at,
        "ready_at": None,
        "ready_time_hhmm": None,
        "ready_trigger_close": None,
        "last_bar_time": last_bar_time,
    }
