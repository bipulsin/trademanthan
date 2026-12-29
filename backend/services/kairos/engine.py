"""Pure Stage 2 live opening-momentum & monotonic exit engine for TWCTO Kairos.

Stage 2 four-confirmation rules (Stage 1 output is consumed as-is):
  Confirmation 1 — Pre-open % change sign (Stage 1 bias / pct_change).
  Confirmation 2 — Pre-open bid/ask imbalance (Stage 1 qty_ratio qualification).
  Confirmation 3 — First completed 5-minute candle colour (GREEN for Bullish, RED for Bearish).
  Confirmation 4 — Second completed 5-minute close at/above first high (Bullish) or at/below first low (Bearish).

Opening Candle Strength (Open=Low / Open=High) is a quality indicator only.

Exit methodology (PAPER / ACTUAL monitoring only — no broker orders):
  - Favourable completed candle trail (BUY green low / SELL red high) never loosens.
  - EMA5 before +1% favourable move; EMA9 after +1% (existing protection retained).
  - Active stop = tighter of structural candle trail and EMA stop.
  - Breach detection is intrabar via live LTP.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pytz

from backend.services.kairos.config import (
    ACC_ACCEPTED,
    ACC_PENDING,
    ACC_REJECTED,
    BIAS_BEARISH,
    BIAS_BULLISH,
    C3_CANDLE_MINUTE,
    C3_READY_HHMM,
    C4_DETECTION_GRACE_SEC,
    C4_INCOMPLETE_HHMM,
    CANDLE_INTERVAL_MINUTES,
    CONF4_CANDLE_MINUTES,
    DEFAULT_FUT_TICK,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    OFFICIAL_CANDLE_SOURCES,
    OPEN_STRENGTH_NONE,
    OPEN_STRENGTH_OPEN_EQ_HIGH,
    OPEN_STRENGTH_OPEN_EQ_LOW,
    PROFIT_TRAIL_SWITCH_PCT,
    S2_AWAITING_STATES,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_CONFIRMED_STATES,
    S2_DATA_INCOMPLETE,
    S2_DROPPED_CONFIRMATION_3,
    S2_DROPPED_CONFIRMATION_4,
    S2_FROZEN,
    S2_OPENING_CANDLE_QUALIFIED,
    S2_PREOPEN_QUALIFIED,
    S2_WAITING_FOR_CONFIRMATION_4,
    STAGE2_FREEZE_HHMM,
    STAGE_ARMED,
    STAGE_INVALID,
    STAGE_READY_BUY,
    STAGE_READY_SELL,
    STAGE_WATCHING,
    TICK_SAMPLED_CANDLE_SOURCES,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_STOP_BREACHED,
    TRAIL_EMA5_PREV,
    TRAIL_EMA9,
    TRAIL_FAVOURABLE_CANDLE,
    VOL_MODERATE,
    VOL_PENDING,
    VOL_STRONG,
    VOL_UNAVAILABLE,
    VOL_WEAK,
)

IST = pytz.timezone("Asia/Kolkata")


def candle_source_of(raw: Dict[str, Any]) -> str:
    """Normalize candle_source / source field to a lowercase token."""
    return str(raw.get("candle_source") or raw.get("source") or "").strip().lower()


def is_official_complete_candle(
    raw: Dict[str, Any],
    *,
    allow_untagged_fixture: bool = False,
) -> bool:
    """True when a bar is eligible for C3/C4 OHLC decisions.

    Production fail-closed rules:
      - ``candle_complete`` must not be False.
      - ``candle_source`` / ``source`` must be an explicitly approved official token
        (``i1``, ``ws_i1``, ``rest_v3``, …).
      - Missing, unknown, or tick-sampled sources never qualify.

    ``allow_untagged_fixture=True`` is reserved for synthetic unit-test helpers that
    intentionally omit a source tag. Production merge/REST/WS paths always tag
    sources and never pass this flag.
    """
    if raw.get("candle_complete") is False:
        return False
    src = candle_source_of(raw)
    if not src:
        return bool(allow_untagged_fixture)
    if src in TICK_SAMPLED_CANDLE_SOURCES:
        return False
    if any(tok in src for tok in ("ltp_vtt", "ltp_ltq", "tick", "sampled")):
        return False
    if src in OFFICIAL_CANDLE_SOURCES:
        return True
    # Unknown / unrecognised source — fail closed (never treat as official).
    return False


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


def _lag_ms(candle_close: Any, detected: Any) -> Optional[int]:
    a, b = _to_ist(candle_close), _to_ist(detected)
    if a is None or b is None:
        return None
    return int(round((b - a).total_seconds() * 1000))


def _round_opt(v: Optional[float], digits: int = 4) -> Optional[float]:
    if v is None:
        return None
    try:
        return round(float(v), digits)
    except (TypeError, ValueError):
        return None


def prices_equal(a: float, b: float, *, tick: float = DEFAULT_FUT_TICK) -> bool:
    """Tick-aware equality for OPEN=LOW / OPEN=HIGH (avoids float comparison noise)."""
    try:
        t = abs(float(tick)) if tick is not None else DEFAULT_FUT_TICK
    except (TypeError, ValueError):
        t = DEFAULT_FUT_TICK
    if t <= 0:
        t = DEFAULT_FUT_TICK
    return abs(float(a) - float(b)) <= (t / 2.0 + 1e-9)


def rank_stage1_candidates(
    rows: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Assign absolute Stage 1 ranks to ALL Bullish / Bearish rows (reserve pool included).

    Stage 1 ranking order is preserved: qty_ratio_infinite DESC, qty_ratio DESC, symbol ASC.
    Never mutates Stage 1 qualification fields.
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
    )
    bears = sorted(
        [dict(r) for r in rows if r.get("bias") == BIAS_BEARISH],
        key=_rank_key,
    )
    for i, r in enumerate(bulls, start=1):
        r["stage1_rank"] = i
    for i, r in enumerate(bears, start=1):
        r["stage1_rank"] = i
    return bulls, bears


def select_stage2_candidates_from_rows(
    rows: Sequence[Dict[str, Any]],
    *,
    max_per_side: int = MAX_STAGE2_CANDIDATES_PER_SIDE,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Select top-N Bullish and top-N Bearish Stage 1 rows using Stage 1 ranking order.

    Assigns absolute ``stage1_rank`` within each direction and marks selected rows with
    ``stage2_selected=True`` and ``displayed_rank`` 1..N.
    """
    bulls_all, bears_all = rank_stage1_candidates(rows)
    bulls = bulls_all[: max(0, int(max_per_side))]
    bears = bears_all[: max(0, int(max_per_side))]

    for i, r in enumerate(bulls, start=1):
        r["stage2_selected"] = True
        r["displayed_rank"] = i
        r["initial_displayed_rank"] = i
        r["stage2_active"] = True
        r["promoted"] = False
        r["stage2_state"] = S2_PREOPEN_QUALIFIED
    for i, r in enumerate(bears, start=1):
        r["stage2_selected"] = True
        r["displayed_rank"] = i
        r["initial_displayed_rank"] = i
        r["stage2_active"] = True
        r["promoted"] = False
        r["stage2_state"] = S2_PREOPEN_QUALIFIED
    return bulls, bears


def next_reserve_candidates(
    ranked_side_rows: Sequence[Dict[str, Any]],
    *,
    already_selected_symbols: Sequence[str],
    limit: int = 1,
) -> List[Dict[str, Any]]:
    """Return the next Stage 1-ranked reserve candidates not yet selected (deterministic)."""
    selected = {str(s).upper() for s in already_selected_symbols}
    out: List[Dict[str, Any]] = []
    for r in ranked_side_rows:
        sym = str(r.get("symbol") or "").upper()
        if not sym or sym in selected:
            continue
        # Confirmation 1+2 already encoded in Stage 1 bias classification.
        if r.get("bias") not in (BIAS_BULLISH, BIAS_BEARISH):
            continue
        out.append(dict(r))
        if len(out) >= max(0, int(limit)):
            break
    return out


def fill_stage2_display_slots(
    ranked_side_rows: Sequence[Dict[str, Any]],
    *,
    c3_outcome: Dict[str, str],
    max_per_side: int = MAX_STAGE2_CANDIDATES_PER_SIDE,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Walk Stage 1 order to fill up to ``max_per_side`` display slots after C3.

    ``c3_outcome`` maps SYMBOL → ``PASS`` / ``FAIL`` / ``WAITING``.
    C3 FAIL never occupies a slot (replenish from the next Stage 1 reserve).
    C3 PASS and WAITING occupy a slot. Never duplicates; never exceeds max.
    Returns ``(displayed, dropped_c3)``.
    """
    displayed: List[Dict[str, Any]] = []
    dropped: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for r in ranked_side_rows:
        if len(displayed) >= max(0, int(max_per_side)):
            break
        sym = str(r.get("symbol") or "").upper()
        if not sym or sym in seen:
            continue
        if r.get("bias") not in (BIAS_BULLISH, BIAS_BEARISH):
            continue
        seen.add(sym)
        outcome = str(c3_outcome.get(sym) or "WAITING").upper()
        item = dict(r)
        item["symbol"] = sym
        if outcome == "FAIL":
            item["stage2_state"] = S2_DROPPED_CONFIRMATION_3
            item["confirmation_3"] = "FAIL"
            item["stage2_active"] = False
            item["promoted"] = bool(len(displayed) + len(dropped) >= int(max_per_side))
            dropped.append(item)
            continue
        item["displayed_rank"] = len(displayed) + 1
        item["stage2_active"] = True
        item["confirmation_3"] = "PASS" if outcome == "PASS" else "WAITING"
        item["promoted"] = bool(item.get("stage1_rank") and int(item["stage1_rank"]) > int(max_per_side))
        displayed.append(item)
    return displayed, dropped


def _normalize_closed_1m_bars(
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
    cutoff_ist: Optional[datetime] = None,
    official_only: bool = False,
    expected_instrument_key: Optional[str] = None,
    allow_untagged_fixture: bool = False,
) -> List[Dict[str, Any]]:
    """Filter to unique, chronological, completed 1m session bars (>= 09:15 IST).

    When ``official_only=True``, only approved complete broker candles qualify for
    C3/C4. Tick-sampled / missing / unknown sources are excluded. When both
    official and tick bars exist for the same minute, the official bar always wins.

    ``expected_instrument_key`` (when set) drops bars tagged with a different
    ``instrument_key`` / ``fut_instrument_key``.
    """
    by_minute: Dict[datetime, Dict[str, Any]] = {}
    eff_end = now_ist if cutoff_ist is None else min(now_ist, cutoff_ist)
    want_ik = str(expected_instrument_key or "").strip().replace(":", "|") or None
    for raw in candles_1m or []:
        if not isinstance(raw, dict):
            continue
        if want_ik:
            bar_ik = str(
                raw.get("instrument_key") or raw.get("fut_instrument_key") or ""
            ).strip().replace(":", "|")
            if bar_ik and bar_ik != want_ik:
                continue
        official = is_official_complete_candle(
            raw, allow_untagged_fixture=allow_untagged_fixture
        )
        if official_only and not official:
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
        # Forming / incomplete relative to evaluation clock — never qualify.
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
        src = candle_source_of(raw) or ("fixture" if allow_untagged_fixture and official else "unknown")
        candidate = {
            "minute_start": ms,
            "bar_end": bar_end,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": vol,
            "candle_source": src,
            "candle_complete": bool(official),
            "instrument_key": raw.get("instrument_key") or raw.get("fut_instrument_key"),
            "_official": official,
        }
        existing = by_minute.get(ms)
        if existing is None:
            by_minute[ms] = candidate
        elif official and not existing.get("_official"):
            by_minute[ms] = candidate
        elif official == bool(existing.get("_official")):
            # Prefer later ingest / REST overwrite of same class.
            by_minute[ms] = candidate
    out: List[Dict[str, Any]] = []
    for k in sorted(by_minute.keys()):
        row = {kk: vv for kk, vv in by_minute[k].items() if not str(kk).startswith("_")}
        out.append(row)
    return out


def _align_5m_start(ts: datetime) -> datetime:
    """Floor an IST timestamp onto the NSE 5-minute grid (09:15, 09:20, ...)."""
    minute = (ts.minute // CANDLE_INTERVAL_MINUTES) * CANDLE_INTERVAL_MINUTES
    return ts.replace(minute=minute, second=0, microsecond=0)


def _normalize_closed_5m_bars(
    candles_5m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
    cutoff_ist: Optional[datetime] = None,
    official_only: bool = False,
    expected_instrument_key: Optional[str] = None,
    allow_untagged_fixture: bool = False,
) -> List[Dict[str, Any]]:
    """Filter to unique, chronological, completed 5m session bars (>= 09:15 IST)."""
    by_start: Dict[datetime, Dict[str, Any]] = {}
    eff_end = now_ist if cutoff_ist is None else min(now_ist, cutoff_ist)
    want_ik = str(expected_instrument_key or "").strip().replace(":", "|") or None
    for raw in candles_5m or []:
        if not isinstance(raw, dict):
            continue
        if want_ik:
            bar_ik = str(
                raw.get("instrument_key") or raw.get("fut_instrument_key") or ""
            ).strip().replace(":", "|")
            if bar_ik and bar_ik != want_ik:
                continue
        official = is_official_complete_candle(
            raw, allow_untagged_fixture=allow_untagged_fixture
        )
        if official_only and not official:
            continue
        ts = _to_ist(raw.get("timestamp") or raw.get("candle_time") or raw.get("minute_start"))
        if ts is None:
            continue
        ms = _align_5m_start(ts)
        if ms.date() != session_date:
            continue
        if (ms.hour, ms.minute) < (9, 15) or (ms.hour, ms.minute) >= (15, 30):
            continue
        # Reject 1-minute bars that are not already on the 5-minute grid.
        if ts.minute % CANDLE_INTERVAL_MINUTES != 0:
            continue
        bar_end = ms + timedelta(minutes=CANDLE_INTERVAL_MINUTES)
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
        src = candle_source_of(raw) or ("fixture" if allow_untagged_fixture and official else "unknown")
        candidate = {
            "minute_start": ms,
            "bar_end": bar_end,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": vol,
            "candle_source": src,
            "candle_complete": bool(official),
            "instrument_key": raw.get("instrument_key") or raw.get("fut_instrument_key"),
            "_official": official,
        }
        existing = by_start.get(ms)
        if existing is None:
            by_start[ms] = candidate
        elif official and not existing.get("_official"):
            by_start[ms] = candidate
        elif official == bool(existing.get("_official")):
            by_start[ms] = candidate
    out: List[Dict[str, Any]] = []
    for k in sorted(by_start.keys()):
        row = {kk: vv for kk, vv in by_start[k].items() if not str(kk).startswith("_")}
        out.append(row)
    return out


def aggregate_1m_to_5m_bars(
    candles_1m: Sequence[Dict[str, Any]],
    *,
    session_date: date,
) -> List[Dict[str, Any]]:
    """Build NSE 5-minute OHLCV bars from 1-minute session bars.

    Used by historical replay fixtures. Live C3/C4 consume native 5-minute candles.
    """
    buckets: Dict[datetime, Dict[str, Any]] = {}
    for raw in candles_1m or []:
        if not isinstance(raw, dict):
            continue
        ts = _to_ist(raw.get("timestamp") or raw.get("candle_time") or raw.get("minute_start"))
        if ts is None or ts.date() != session_date:
            continue
        start = _align_5m_start(ts)
        if (start.hour, start.minute) < (9, 15) or (start.hour, start.minute) >= (15, 30):
            continue
        try:
            o = float(raw["open"])
            h = float(raw["high"])
            l = float(raw["low"])
            c = float(raw["close"])
        except (KeyError, TypeError, ValueError):
            continue
        vol = raw.get("volume")
        try:
            vol_f = float(vol) if vol is not None else None
        except (TypeError, ValueError):
            vol_f = None
        existing = buckets.get(start)
        if existing is None:
            buckets[start] = {
                "timestamp": start.isoformat(),
                "minute_start": start,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": vol_f,
                "candle_source": raw.get("candle_source") or raw.get("source") or "rest_v3",
                "candle_complete": bool(raw.get("candle_complete", True)),
                "instrument_key": raw.get("instrument_key") or raw.get("fut_instrument_key"),
                "_first_ts": ts,
                "_last_ts": ts,
            }
            continue
        if ts < existing["_first_ts"]:
            existing["open"] = o
            existing["_first_ts"] = ts
        if ts >= existing["_last_ts"]:
            existing["close"] = c
            existing["_last_ts"] = ts
            if raw.get("candle_source") or raw.get("source"):
                existing["candle_source"] = raw.get("candle_source") or raw.get("source")
        existing["high"] = max(float(existing["high"]), h)
        existing["low"] = min(float(existing["low"]), l)
        if vol_f is not None:
            existing["volume"] = float(existing.get("volume") or 0.0) + vol_f
        existing["candle_complete"] = bool(existing.get("candle_complete")) and bool(
            raw.get("candle_complete", True)
        )
    out: List[Dict[str, Any]] = []
    for key in sorted(buckets.keys()):
        row = {kk: vv for kk, vv in buckets[key].items() if not str(kk).startswith("_")}
        out.append(row)
    return out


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
    """Classify individual completed 1-minute breakout volume (diagnostic display only)."""
    ratio_or: Optional[float] = None
    if breakout_vol is not None and or_vol is not None and float(or_vol) > 0:
        ratio_or = float(breakout_vol) / float(or_vol)

    if breakout_vol is None:
        return VOL_UNAVAILABLE, None, None, None

    bv = float(breakout_vol)
    if bv <= 0:
        return VOL_WEAK, 0.0, ratio_or, None

    valid_all = [float(v) for v in preceding_vols if v is not None and float(v) >= 0]
    post_open_pos = [float(v) for v in preceding_vols[1:] if v is not None and float(v) > 0]

    if post_open_pos:
        avg_prev = sum(post_open_pos) / len(post_open_pos)
        ratio_prev = bv / avg_prev
        if ratio_prev >= 1.0:
            return VOL_STRONG, ratio_prev, ratio_or, avg_prev
        if ratio_prev >= 0.50:
            return VOL_MODERATE, ratio_prev, ratio_or, avg_prev
        return VOL_WEAK, ratio_prev, ratio_or, avg_prev

    if or_vol is not None and float(or_vol) > 0:
        avg_prev = float(or_vol)
        ratio_prev = bv / avg_prev
        if ratio_prev >= 0.75:
            return VOL_STRONG, ratio_prev, ratio_or, avg_prev
        if ratio_prev >= 0.35:
            return VOL_MODERATE, ratio_prev, ratio_or, avg_prev
        return VOL_WEAK, ratio_prev, ratio_or, avg_prev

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


def opening_candle_strength(
    *,
    bias: str,
    open_px: float,
    high_px: float,
    low_px: float,
    tick: float = DEFAULT_FUT_TICK,
) -> str:
    """Quality indicator only: Bullish Open=Low / Bearish Open=High."""
    if bias == BIAS_BULLISH and prices_equal(open_px, low_px, tick=tick):
        return OPEN_STRENGTH_OPEN_EQ_LOW
    if bias == BIAS_BEARISH and prices_equal(open_px, high_px, tick=tick):
        return OPEN_STRENGTH_OPEN_EQ_HIGH
    return OPEN_STRENGTH_NONE


def occupies_stage2_display_slot(row: Dict[str, Any]) -> bool:
    """True when the row should occupy one of the max-6 display slots.

    Confirmation-3 drops free the slot (replenished). Confirmation-4 drops keep
    the slot (grey, with reason). DATA_INCOMPLETE and Frozen awaiting names stay visible.
    """
    st = str(row.get("stage2_state") or S2_PREOPEN_QUALIFIED).upper()
    if st == S2_DROPPED_CONFIRMATION_3:
        return False
    if st == S2_DROPPED_CONFIRMATION_4:
        return True
    if st in (S2_FROZEN, S2_DATA_INCOMPLETE):
        return True
    if row.get("stage2_active") is False:
        return False
    return True


def _legacy_stage_from_s2(s2_state: str, *, has_0915: bool) -> str:
    """Map Stage 2 state cleanly to legacy signal_stage column for compatibility."""
    if s2_state == S2_CONFIRMED_BUY:
        return STAGE_READY_BUY
    if s2_state == S2_CONFIRMED_SELL:
        return STAGE_READY_SELL
    if s2_state in (S2_DROPPED_CONFIRMATION_3, S2_DROPPED_CONFIRMATION_4):
        return STAGE_INVALID
    if s2_state in (S2_FROZEN, S2_DATA_INCOMPLETE):
        return STAGE_WATCHING
    if s2_state in (S2_OPENING_CANDLE_QUALIFIED, S2_WAITING_FOR_CONFIRMATION_4):
        return STAGE_ARMED
    return STAGE_ARMED if has_0915 else STAGE_WATCHING


def _normalize_existing_state(prev: Dict[str, Any]) -> str:
    """Map legacy persisted states onto the four-confirmation state machine."""
    raw = str(prev.get("stage2_state") or S2_PREOPEN_QUALIFIED).upper()
    legacy_map = {
        "WAITING": S2_PREOPEN_QUALIFIED,
        "BREAKOUT_DETECTED": S2_WAITING_FOR_CONFIRMATION_4,
        "VOLUME_CONFIRMED": S2_WAITING_FOR_CONFIRMATION_4,
        "FAILED_BREAKOUT": S2_DROPPED_CONFIRMATION_4,
        "INVALIDATED": S2_DROPPED_CONFIRMATION_3,
    }
    return legacy_map.get(raw, raw)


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
    tick: float = DEFAULT_FUT_TICK,
    allow_new_confirmations: bool = True,
    evaluated_at: Optional[datetime] = None,
    expected_instrument_key: Optional[str] = None,
    allow_untagged_fixture: bool = False,
) -> Dict[str, Any]:
    """Evaluate Stage 2 four-confirmation opening-momentum on completed 5m NSE_FO candles.

    - Strictly enforces ``cutoff_hhmm`` (default 09:45:00 IST).
    - When ``frozen=True``, preserves classification verbatim (EMA/VWAP still refresh).
    - Confirmation 3 uses the first completed 5-minute candle (09:15–09:20).
    - Confirmation 4 uses the second completed 5-minute candle (09:20–09:25).
    - Bullish C4: second close >= first high. Bearish C4: second close <= first low.
    - C3/C4 use official complete candles only (never ``ltp_vtt`` / untagged / unknown).
    - When ``allow_new_confirmations=False`` (late/missed freeze recovery), awaiting
      candidates are frozen/incomplete without new CONFIRMED transitions.
    - ``allow_untagged_fixture`` is for synthetic unit tests only — production never sets it.
    """
    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    eval_at = evaluated_at or datetime.now(IST)
    eval_at = IST.localize(eval_at) if eval_at.tzinfo is None else eval_at.astimezone(IST)
    prev = existing_state or {}
    snap = live_snapshot or {}
    expect_ik = expected_instrument_key or (prev.get("fut_instrument_key") if prev else None)

    all_completed = _normalize_closed_5m_bars(
        candles_1m,
        session_date=session_date,
        now_ist=now,
        cutoff_ist=None,
        official_only=False,
        expected_instrument_key=expect_ik,
        allow_untagged_fixture=allow_untagged_fixture,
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

    def _base_fields(**extra: Any) -> Dict[str, Any]:
        out = {
            "current_1m_volume": curr_1m_vol,
            "current_1m_vol_complete": curr_1m_vol_complete,
            "vwap": _round_opt(eff_live_vwap, 4),
            "ema_5": _round_opt(latest_ema5, 4),
            "ema_9": _round_opt(latest_ema9, 4),
            "prev_1m_low": latest_bar["low"] if latest_bar else prev.get("prev_1m_low"),
            "prev_1m_high": latest_bar["high"] if latest_bar else prev.get("prev_1m_high"),
            "last_bar_time": latest_bar["minute_start"] if latest_bar else _to_ist(prev.get("last_bar_time")),
        }
        out.update(extra)
        return out

    def _audit_fields(**extra: Any) -> Dict[str, Any]:
        # Detection timing is carried forward unchanged unless a NEW confirmation is detected now,
        # so TERMINAL / FROZEN re-evaluations can never make a late signal look on time.
        base = {
            "evaluated_at": eval_at,
            "candle_source": None,
            "candle_complete": None,
            "evaluation_status": None,
            "signal_late": bool(prev.get("signal_late")),
            "detected_at": _to_ist(prev.get("detected_at")),
            "c4_candle_close_at": _to_ist(prev.get("c4_candle_close_at")),
            "detection_lag_ms": prev.get("detection_lag_ms"),
            "tradable": prev.get("tradable"),
        }
        base.update(extra)
        return base

    if frozen or prev.get("stage2_frozen"):
        preserved_s2 = _normalize_existing_state(prev)
        frozen_reason = prev.get("stage2_reason")
        if preserved_s2 in S2_AWAITING_STATES:
            preserved_s2 = S2_FROZEN
            frozen_reason = "DAILY SCAN COMPLETED — FROZEN AT 09:45 AM"
        return _base_fields(
            **_audit_fields(
                candle_source=prev.get("candle_source"),
                candle_complete=prev.get("candle_complete"),
                evaluation_status="FROZEN",
            ),
            first_1m_open=prev.get("first_1m_open"),
            first_1m_high=prev.get("first_1m_high"),
            first_1m_low=prev.get("first_1m_low"),
            first_1m_close=prev.get("first_1m_close"),
            first_1m_color=prev.get("first_1m_color"),
            first_1m_volume=prev.get("first_1m_volume"),
            breakout_level=prev.get("breakout_level"),
            breakout_at=_to_ist(prev.get("breakout_at")),
            breakout_volume=prev.get("breakout_volume"),
            vol_confirm_status=prev.get("vol_confirm_status") or VOL_PENDING,
            vol_ratio_prev=prev.get("vol_ratio_prev"),
            vol_ratio_or=prev.get("vol_ratio_or"),
            acceptance_status=prev.get("acceptance_status") or ACC_PENDING,
            stage2_state=preserved_s2,
            stage2_reason=frozen_reason,
            signal_at=_to_ist(prev.get("signal_at")),
            stage2_frozen=True,
            confirmation_3=prev.get("confirmation_3"),
            confirmation_4=prev.get("confirmation_4"),
            opening_strength=prev.get("opening_strength") or OPEN_STRENGTH_NONE,
            opening_strength_label=prev.get("opening_strength_label"),
            displayed_rank=prev.get("displayed_rank"),
            initial_displayed_rank=prev.get("initial_displayed_rank"),
            promoted=bool(prev.get("promoted")),
            promoted_at=_to_ist(prev.get("promoted_at")),
            stage2_active=bool(prev.get("stage2_active", True)),
            signal_stage=prev.get("signal_stage")
            or _legacy_stage_from_s2(preserved_s2, has_0915=prev.get("first_1m_open") is not None),
            armed_at=_to_ist(prev.get("armed_at")),
            ready_at=_to_ist(prev.get("ready_at")),
            ready_time_hhmm=prev.get("ready_time_hhmm"),
            ready_trigger_close=prev.get("ready_trigger_close"),
            events=[],
        )

    # Late/missed freeze recovery: never mint new CONFIRMED/DROPPED from historical bars.
    if not allow_new_confirmations:
        preserved_s2 = _normalize_existing_state(prev)
        if preserved_s2 in S2_CONFIRMED_STATES or preserved_s2 in (
            S2_DROPPED_CONFIRMATION_3,
            S2_DROPPED_CONFIRMATION_4,
            S2_FROZEN,
        ):
            locked = preserved_s2
            reason = prev.get("stage2_reason")
        else:
            locked = S2_DATA_INCOMPLETE
            reason = (
                "DATA INCOMPLETE — late freeze recovery; no retrospective C3/C4 confirmation"
            )
        return _base_fields(
            **_audit_fields(
                candle_source=prev.get("candle_source"),
                candle_complete=False,
                evaluation_status="LATE_FREEZE_NO_RETRO",
                signal_late=True if locked == S2_DATA_INCOMPLETE else bool(prev.get("signal_late")),
            ),
            first_1m_open=prev.get("first_1m_open"),
            first_1m_high=prev.get("first_1m_high"),
            first_1m_low=prev.get("first_1m_low"),
            first_1m_close=prev.get("first_1m_close"),
            first_1m_color=prev.get("first_1m_color"),
            first_1m_volume=prev.get("first_1m_volume"),
            breakout_level=prev.get("breakout_level"),
            breakout_at=_to_ist(prev.get("breakout_at")),
            breakout_volume=prev.get("breakout_volume"),
            vol_confirm_status=prev.get("vol_confirm_status") or VOL_PENDING,
            vol_ratio_prev=prev.get("vol_ratio_prev"),
            vol_ratio_or=prev.get("vol_ratio_or"),
            acceptance_status=prev.get("acceptance_status") or ACC_PENDING,
            stage2_state=locked,
            stage2_reason=reason,
            signal_at=_to_ist(prev.get("signal_at")),
            stage2_frozen=False,
            confirmation_3=prev.get("confirmation_3") or "WAITING",
            confirmation_4=prev.get("confirmation_4") or "WAITING",
            opening_strength=prev.get("opening_strength") or OPEN_STRENGTH_NONE,
            opening_strength_label=prev.get("opening_strength_label"),
            displayed_rank=prev.get("displayed_rank"),
            initial_displayed_rank=prev.get("initial_displayed_rank"),
            promoted=bool(prev.get("promoted")),
            promoted_at=_to_ist(prev.get("promoted_at")),
            stage2_active=True,
            signal_stage=STAGE_WATCHING,
            armed_at=_to_ist(prev.get("armed_at")),
            ready_at=_to_ist(prev.get("ready_at")),
            ready_time_hhmm=prev.get("ready_time_hhmm"),
            ready_trigger_close=prev.get("ready_trigger_close"),
            events=[],
        )

    cutoff_ist = IST.localize(
        datetime(session_date.year, session_date.month, session_date.day, cutoff_hhmm[0], cutoff_hhmm[1], 0)
    )
    # EMA/VWAP may use all bars; C3/C4 scan uses official complete 5m candles only.
    scan_bars = _normalize_closed_5m_bars(
        candles_1m,
        session_date=session_date,
        now_ist=now,
        cutoff_ist=cutoff_ist,
        official_only=True,
        expected_instrument_key=expect_ik,
        allow_untagged_fixture=allow_untagged_fixture,
    )
    scan_vwap = compute_vwap_series(scan_bars)
    c3_ready = IST.localize(
        datetime(session_date.year, session_date.month, session_date.day, C3_READY_HHMM[0], C3_READY_HHMM[1], 0)
    )
    c4_deadline = IST.localize(
        datetime(
            session_date.year,
            session_date.month,
            session_date.day,
            C4_INCOMPLETE_HHMM[0],
            C4_INCOMPLETE_HHMM[1],
            0,
        )
    )

    first_idx = next(
        (
            i
            for i, b in enumerate(scan_bars)
            if b["minute_start"].hour == 9 and b["minute_start"].minute == C3_CANDLE_MINUTE
        ),
        None,
    )

    is_bull = bias == BIAS_BULLISH
    is_bear = bias == BIAS_BEARISH
    events: List[Dict[str, Any]] = []

    # Terminal states stay locked (idempotent across restarts / reconnects).
    prior_state = _normalize_existing_state(prev)
    if prior_state in (
        S2_CONFIRMED_BUY,
        S2_CONFIRMED_SELL,
        S2_DROPPED_CONFIRMATION_3,
        S2_DROPPED_CONFIRMATION_4,
        S2_FROZEN,
    ):
        return _base_fields(
            **_audit_fields(
                candle_source=prev.get("candle_source"),
                candle_complete=prev.get("candle_complete"),
                evaluation_status="TERMINAL",
            ),
            first_1m_open=prev.get("first_1m_open"),
            first_1m_high=prev.get("first_1m_high"),
            first_1m_low=prev.get("first_1m_low"),
            first_1m_close=prev.get("first_1m_close"),
            first_1m_color=prev.get("first_1m_color"),
            first_1m_volume=prev.get("first_1m_volume"),
            breakout_level=prev.get("breakout_level"),
            breakout_at=_to_ist(prev.get("breakout_at")),
            breakout_volume=prev.get("breakout_volume"),
            vol_confirm_status=prev.get("vol_confirm_status") or VOL_PENDING,
            vol_ratio_prev=prev.get("vol_ratio_prev"),
            vol_ratio_or=prev.get("vol_ratio_or"),
            acceptance_status=prev.get("acceptance_status") or ACC_PENDING,
            stage2_state=prior_state,
            stage2_reason=prev.get("stage2_reason"),
            signal_at=_to_ist(prev.get("signal_at")),
            stage2_frozen=False,
            confirmation_3=prev.get("confirmation_3"),
            confirmation_4=prev.get("confirmation_4"),
            opening_strength=prev.get("opening_strength") or OPEN_STRENGTH_NONE,
            opening_strength_label=prev.get("opening_strength_label"),
            displayed_rank=prev.get("displayed_rank"),
            initial_displayed_rank=prev.get("initial_displayed_rank"),
            promoted=bool(prev.get("promoted")),
            promoted_at=_to_ist(prev.get("promoted_at")),
            stage2_active=bool(prev.get("stage2_active", prior_state in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL))),
            signal_stage=prev.get("signal_stage")
            or _legacy_stage_from_s2(prior_state, has_0915=prev.get("first_1m_open") is not None),
            armed_at=_to_ist(prev.get("armed_at")),
            ready_at=_to_ist(prev.get("ready_at")),
            ready_time_hhmm=prev.get("ready_time_hhmm"),
            ready_trigger_close=prev.get("ready_trigger_close"),
            events=[],
        )

    if first_idx is None:
        # After C4 window, missing official 09:15 is DATA INCOMPLETE (never confirm on ticks).
        if now >= c4_deadline:
            reason = "DATA INCOMPLETE — official first 5-minute futures candle unavailable for C3/C4"
            return _base_fields(
                **_audit_fields(
                    candle_source=None,
                    candle_complete=False,
                    evaluation_status="DATA_INCOMPLETE",
                ),
                first_1m_open=None,
                first_1m_high=None,
                first_1m_low=None,
                first_1m_close=None,
                first_1m_color=None,
                first_1m_volume=None,
                breakout_level=None,
                breakout_at=None,
                breakout_volume=None,
                vol_confirm_status=VOL_PENDING,
                vol_ratio_prev=None,
                vol_ratio_or=None,
                acceptance_status=ACC_PENDING,
                stage2_state=S2_DATA_INCOMPLETE,
                stage2_reason=reason,
                signal_at=None,
                stage2_frozen=False,
                confirmation_3="WAITING",
                confirmation_4="WAITING",
                opening_strength=OPEN_STRENGTH_NONE,
                opening_strength_label=None,
                displayed_rank=prev.get("displayed_rank"),
                initial_displayed_rank=prev.get("initial_displayed_rank"),
                promoted=bool(prev.get("promoted")),
                promoted_at=_to_ist(prev.get("promoted_at")),
                stage2_active=True,
                signal_stage=STAGE_WATCHING,
                armed_at=None,
                ready_at=None,
                ready_time_hhmm=None,
                ready_trigger_close=None,
                events=[],
            )
        reason = (
            "DATA DELAYED — awaiting official first 5-minute futures candle (tick samples ignored)"
            if now >= c3_ready
            else "Awaiting first 5-minute opening candle close (Confirmation 3)"
        )
        return _base_fields(
            **_audit_fields(
                candle_source=None,
                candle_complete=False,
                evaluation_status="WAITING_OFFICIAL_0915",
            ),
            first_1m_open=None,
            first_1m_high=None,
            first_1m_low=None,
            first_1m_close=None,
            first_1m_color=None,
            first_1m_volume=None,
            breakout_level=None,
            breakout_at=None,
            breakout_volume=None,
            vol_confirm_status=VOL_PENDING,
            vol_ratio_prev=None,
            vol_ratio_or=None,
            acceptance_status=ACC_PENDING,
            stage2_state=S2_PREOPEN_QUALIFIED,
            stage2_reason=reason,
            signal_at=None,
            stage2_frozen=False,
            confirmation_3="WAITING",
            confirmation_4="WAITING",
            opening_strength=OPEN_STRENGTH_NONE,
            opening_strength_label=None,
            displayed_rank=prev.get("displayed_rank"),
            initial_displayed_rank=prev.get("initial_displayed_rank"),
            promoted=bool(prev.get("promoted")),
            promoted_at=_to_ist(prev.get("promoted_at")),
            stage2_active=True if prev.get("stage2_active") is None else bool(prev.get("stage2_active")),
            signal_stage=STAGE_WATCHING,
            armed_at=None,
            ready_at=None,
            ready_time_hhmm=None,
            ready_trigger_close=None,
            events=[],
        )

    or_bar = scan_bars[first_idx]
    or_high = float(or_bar["high"])
    or_low = float(or_bar["low"])
    or_open = float(or_bar["open"])
    or_close = float(or_bar["close"])
    or_vol = or_bar.get("volume")
    or_color = "GREEN" if or_close > or_open else ("RED" if or_close < or_open else "NEUTRAL")
    strength = opening_candle_strength(
        bias=bias, open_px=or_open, high_px=or_high, low_px=or_low, tick=tick
    )
    strength_label = None
    if strength == OPEN_STRENGTH_OPEN_EQ_LOW:
        strength_label = "STRONG OPEN — OPEN = LOW"
    elif strength == OPEN_STRENGTH_OPEN_EQ_HIGH:
        strength_label = "STRONG OPEN — OPEN = HIGH"

    breakout_level = or_high if is_bull else (or_low if is_bear else None)

    state = S2_PREOPEN_QUALIFIED
    conf3 = "WAITING"
    conf4 = "WAITING"
    vol_status = VOL_PENDING
    vol_ratio_prev: Optional[float] = None
    vol_ratio_or: Optional[float] = None
    acc_status = ACC_PENDING
    breakout_at: Optional[datetime] = None
    breakout_vol: Optional[float] = None
    signal_at: Optional[datetime] = None
    ready_trigger_close: Optional[float] = None
    stage2_active = True if prev.get("stage2_active") is None else bool(prev.get("stage2_active"))
    reason = (
        f"C1+C2 OK · first 5m {or_color} O={or_open:.2f} H={or_high:.2f} L={or_low:.2f} C={or_close:.2f}"
        + (f" · {strength_label}" if strength_label else "")
    )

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
                "detected_at": eval_at,
                "detection_lag_ms": _lag_ms(bar["bar_end"], eval_at),
            }
        )
        state = new_state
        reason = msg

    # ---- Confirmation 3: first completed 5-minute candle colour ----
    c3_pass = (is_bull and or_close > or_open) or (is_bear and or_close < or_open)
    if c3_pass:
        conf3 = "PASS"
        msg = (
            f"Confirmation 3 PASS: first 5-minute {'green' if is_bull else 'red'} candle "
            f"(O={or_open:.2f} H={or_high:.2f} L={or_low:.2f} C={or_close:.2f})"
            + (f" · {strength_label}" if strength_label else "")
        )
        _transition(S2_OPENING_CANDLE_QUALIFIED, or_bar, scan_vwap[first_idx], msg)
        _transition(
            S2_WAITING_FOR_CONFIRMATION_4,
            or_bar,
            scan_vwap[first_idx],
            f"Waiting Confirmation 4: second 5-minute close "
            f"{'>= ' + f'{or_high:.2f}' if is_bull else '<= ' + f'{or_low:.2f}'}",
        )
    else:
        conf3 = "FAIL"
        drop_msg = (
            "Dropped: first 5-minute candle not green."
            if is_bull
            else "Dropped: first 5-minute candle not red."
            if is_bear
            else f"Dropped: first 5-minute candle neutral ({or_color})."
        )
        if or_color == "NEUTRAL" and is_bull:
            drop_msg = "Dropped: first 5-minute candle not green."
        elif or_color == "NEUTRAL" and is_bear:
            drop_msg = "Dropped: first 5-minute candle not red."
        elif is_bull and or_color == "RED":
            drop_msg = "Dropped: first 5-minute candle not green."
        elif is_bear and or_color == "GREEN":
            drop_msg = "Dropped: first 5-minute candle not red."
        _transition(S2_DROPPED_CONFIRMATION_3, or_bar, scan_vwap[first_idx], drop_msg)
        stage2_active = False
        acc_status = ACC_REJECTED

    # ---- Confirmation 4: second completed 5-minute close at/beyond first high/low ----
    or_candle_source = or_bar.get("candle_source")
    or_candle_complete = bool(or_bar.get("candle_complete", True))
    if state == S2_WAITING_FOR_CONFIRMATION_4:
        bars_by_minute = {
            b["minute_start"].minute: (idx, b)
            for idx, b in enumerate(scan_bars)
            if b["minute_start"].hour == 9
        }
        second_mm = CONF4_CANDLE_MINUTES[0]
        item = bars_by_minute.get(second_mm)
        if item is None:
            if now >= c4_deadline:
                conf4 = "WAITING"
                state = S2_DATA_INCOMPLETE
                reason = "DATA INCOMPLETE — official second 5-minute candle unavailable after C4 window"
                stage2_active = True
                acc_status = ACC_PENDING
            else:
                conf4 = "WAITING"
                reason = (
                    f"Waiting Confirmation 4: second 5-minute close "
                    f"{'>= ' + f'{or_high:.2f}' if is_bull else '<= ' + f'{or_low:.2f}'}"
                )
        else:
            idx, bar = item
            bar_vwap = scan_vwap[idx]
            c = float(bar["close"])
            hm = bar["minute_start"].strftime("%H:%M")
            passed = (
                is_bull and (c > or_high or prices_equal(c, or_high, tick=tick))
            ) or (is_bear and (c < or_low or prices_equal(c, or_low, tick=tick)))
            if passed:
                preceding_vols = [b.get("volume") for b in scan_bars[first_idx:idx]]
                vol_status, vol_ratio_prev, vol_ratio_or, _avg = classify_breakout_volume(
                    bar.get("volume"), preceding_vols, or_vol
                )
                breakout_at = bar["bar_end"]
                breakout_vol = bar.get("volume")
                signal_at = bar["bar_end"]
                ready_trigger_close = c
                conf4 = "PASS"
                acc_status = ACC_ACCEPTED
                or_candle_source = bar.get("candle_source") or or_candle_source
                target = S2_CONFIRMED_BUY if is_bull else S2_CONFIRMED_SELL
                side_msg = (
                    f"{hm} closed equal or above first 5-minute high ({or_high:.2f})"
                    if is_bull
                    else f"{hm} closed equal or below first 5-minute low ({or_low:.2f})"
                )
                _transition(
                    target,
                    bar,
                    bar_vwap,
                    f"Confirmation 4 PASS: {side_msg}",
                )
            else:
                conf4 = "FAIL"
                acc_status = ACC_REJECTED
                stage2_active = True
                drop_msg = (
                    "Dropped: second 5-minute candle failed to close equal or above first high."
                    if is_bull
                    else "Dropped: second 5-minute candle failed to close equal or below first low."
                )
                _transition(S2_DROPPED_CONFIRMATION_4, bar, bar_vwap, drop_msg)
                stage2_active = True

    if prev.get("stage2_state") in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL) and prev.get("signal_at"):
        signal_at = _to_ist(prev["signal_at"]) or signal_at

    ready_hhmm = signal_at.strftime("%H:%M") if signal_at else None
    timing: Dict[str, Any] = {}
    if state in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL) and signal_at is not None:
        # Candle close (signal_at) and detection wall clock (eval_at) are stored separately.
        # The C4 rule outcome is unchanged; a confirmation detected late is never tradable.
        detected_at = _to_ist(prev.get("detected_at")) or eval_at
        lag_ms = _lag_ms(signal_at, detected_at)
        signal_late = bool(lag_ms is not None and lag_ms > C4_DETECTION_GRACE_SEC * 1000)
        timing = {
            "detected_at": detected_at,
            "c4_candle_close_at": signal_at,
            "detection_lag_ms": lag_ms,
            "tradable": not signal_late,
        }
    else:
        signal_late = bool(signal_at and eval_at and (eval_at - signal_at) > timedelta(seconds=C4_DETECTION_GRACE_SEC))
    eval_status = (
        "CONFIRMED"
        if state in (S2_CONFIRMED_BUY, S2_CONFIRMED_SELL)
        else "DROPPED_C3"
        if state == S2_DROPPED_CONFIRMATION_3
        else "DROPPED_C4"
        if state == S2_DROPPED_CONFIRMATION_4
        else "DATA_INCOMPLETE"
        if state == S2_DATA_INCOMPLETE
        else "WAITING_C4"
        if state == S2_WAITING_FOR_CONFIRMATION_4
        else "WAITING"
    )

    return _base_fields(
        **_audit_fields(
            candle_source=or_candle_source,
            candle_complete=or_candle_complete,
            evaluation_status=eval_status,
            signal_late=signal_late,
            **timing,
        ),
        first_1m_open=or_open,
        first_1m_high=or_high,
        first_1m_low=or_low,
        first_1m_close=or_close,
        first_1m_color=or_color,
        first_1m_volume=or_vol,
        breakout_level=breakout_level,
        breakout_at=breakout_at,
        breakout_volume=breakout_vol,
        vol_confirm_status=vol_status,
        vol_ratio_prev=_round_opt(vol_ratio_prev, 3),
        vol_ratio_or=_round_opt(vol_ratio_or, 3),
        acceptance_status=acc_status,
        stage2_state=state,
        stage2_reason=reason,
        signal_at=signal_at,
        stage2_frozen=False,
        confirmation_3=conf3,
        confirmation_4=conf4,
        opening_strength=strength,
        opening_strength_label=strength_label,
        displayed_rank=prev.get("displayed_rank"),
        initial_displayed_rank=prev.get("initial_displayed_rank"),
        promoted=bool(prev.get("promoted")),
        promoted_at=_to_ist(prev.get("promoted_at")),
        stage2_active=stage2_active,
        signal_stage=_legacy_stage_from_s2(state, has_0915=True),
        armed_at=or_bar["bar_end"] if conf3 == "PASS" else None,
        ready_at=signal_at,
        ready_time_hhmm=ready_hhmm,
        ready_trigger_close=ready_trigger_close,
        events=events,
    )


# ---------------------------------------------------------------------------
# Monotonic Trailing-Stop & Intrabar Breach Monitor (PAPER / ACTUAL trades)
# ---------------------------------------------------------------------------

def favourable_candle_structural_stop(
    *,
    side: str,
    bar_open: Optional[float],
    bar_high: Optional[float],
    bar_low: Optional[float],
    bar_close: Optional[float],
) -> Optional[float]:
    """Return structural trail from a favourable completed candle, else None.

    BUY favourable = green (close > open) → trail LOW.
    SELL favourable = red (close < open) → trail HIGH.
    Unfavourable candles do NOT change the structural stop and do NOT exit.
    """
    if bar_open is None or bar_close is None:
        return None
    side_u = str(side or "").strip().upper()
    o = float(bar_open)
    c = float(bar_close)
    if side_u == "BUY" and c > o and bar_low is not None:
        return float(bar_low)
    if side_u == "SELL" and c < o and bar_high is not None:
        return float(bar_high)
    return None


def compute_monotonic_stop(
    *,
    side: str,
    prev_stop: Optional[float],
    ema_5: Optional[float],
    ema_9: Optional[float],
    prev_completed_1m_low: Optional[float],
    prev_completed_1m_high: Optional[float],
    profit_1pct_reached: bool,
    favourable_candle_stop: Optional[float] = None,
) -> Tuple[Optional[float], Optional[str]]:
    """Compute monotonic protective/trailing stop (stops NEVER loosen).

    - Before +1% favourable move:
        * BUY:  MAX(prev_stop, EMA5, favourable_candle_low, prev_completed_1m_low)
        * SELL: MIN(prev_stop, EMA5, favourable_candle_high, prev_completed_1m_high)
    - After +1% favourable move:
        * BUY:  MAX(prev_stop, EMA9, favourable_candle_low)
        * SELL: MIN(prev_stop, EMA9, favourable_candle_high)
    Active stop is always the tighter valid stop across EMA and candle trail.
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

    if favourable_candle_stop is not None:
        candidates.append((float(favourable_candle_stop), TRAIL_FAVOURABLE_CANDLE))

    if not candidates:
        return None, None

    if side_u == "BUY":
        best_val, best_src = max(candidates, key=lambda x: x[0])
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
    completed_bar_open: Optional[float] = None,
    completed_bar_close: Optional[float] = None,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Update completed-bar EMAs & tighten monotonic stop for an ACTIVE trade.

    EMA5/EMA9 ONLY change here (completed 1m candles), never on intrabar ticks.
    Favourable candle trail updates only on green (BUY) / red (SELL) completed candles.
    """
    out = dict(trade)
    if out.get("status") != TRADE_STATUS_ACTIVE:
        return out

    now = now_ist or datetime.now(IST)
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    side_u = str(out.get("side") or "").upper()
    entry = float(out["entry_price"])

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

    # Structural favourable-candle trail (monotonic; unfavourable candles ignored).
    fav_stop = favourable_candle_structural_stop(
        side=side_u,
        bar_open=completed_bar_open,
        bar_high=completed_bar_high,
        bar_low=completed_bar_low,
        bar_close=completed_bar_close,
    )
    struct_low = out.get("last_prev_1m_low")
    struct_high = out.get("last_prev_1m_high")
    if side_u == "BUY":
        if fav_stop is not None:
            struct_low = max(float(struct_low), fav_stop) if struct_low is not None else fav_stop
        elif prev_completed_1m_low is not None and not profit_1pct:
            # Fallback: retain prior prev-bar low behaviour when OHLC incomplete.
            struct_low = (
                max(float(struct_low), float(prev_completed_1m_low))
                if struct_low is not None
                else float(prev_completed_1m_low)
            )
    elif side_u == "SELL":
        if fav_stop is not None:
            struct_high = min(float(struct_high), fav_stop) if struct_high is not None else fav_stop
        elif prev_completed_1m_high is not None and not profit_1pct:
            struct_high = (
                min(float(struct_high), float(prev_completed_1m_high))
                if struct_high is not None
                else float(prev_completed_1m_high)
            )

    out["peak_favorable_price"] = _round_opt(peak, 4)
    out["profit_1pct_reached"] = profit_1pct
    out["trailing_mode"] = TRAIL_EMA9 if profit_1pct else TRAIL_EMA5_PREV
    out["last_ema_5"] = _round_opt(ema_5, 4)
    out["last_ema_9"] = _round_opt(ema_9, 4)
    out["last_prev_1m_low"] = _round_opt(struct_low, 4)
    out["last_prev_1m_high"] = _round_opt(struct_high, 4)

    new_stop, stop_src = compute_monotonic_stop(
        side=side_u,
        prev_stop=out.get("active_stop"),
        ema_5=ema_5,
        ema_9=ema_9,
        prev_completed_1m_low=struct_low,
        prev_completed_1m_high=struct_high,
        profit_1pct_reached=profit_1pct,
        favourable_candle_stop=fav_stop if fav_stop is not None else (
            struct_low if side_u == "BUY" else struct_high
        ),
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
            new_stop, stop_src = compute_monotonic_stop(
                side="BUY",
                prev_stop=out.get("active_stop"),
                ema_5=out.get("last_ema_5"),
                ema_9=out.get("last_ema_9"),
                prev_completed_1m_low=out.get("last_prev_1m_low"),
                prev_completed_1m_high=out.get("last_prev_1m_high"),
                profit_1pct_reached=True,
                favourable_candle_stop=out.get("last_prev_1m_low"),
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
                favourable_candle_stop=out.get("last_prev_1m_high"),
            )
            out["active_stop"] = new_stop
            out["stop_source"] = stop_src
            changed = True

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
