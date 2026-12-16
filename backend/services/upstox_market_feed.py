"""
Upstox Market Data Feed v3 — WebSocket + protobuf for live OI and LTP.

REST GET /v2/market-quote/quotes often returns oi=0 for F&O; the streaming feed
(mode ``full``) includes ``MarketFullFeed.oi`` and last trade price.

Flow (official sample):
  GET https://api.upstox.com/v3/feed/market-data-feed/authorize  -> wss URL
  Connect WebSocket -> JSON subscribe { method: sub, data: { mode: full, instrumentKeys: [...] } }
  Receive binary protobuf FeedResponse messages.

See: https://upstox.com/developer/api-documentation/get-market-data-feed
"""
from __future__ import annotations

import asyncio
import collections
import json
import logging
import ssl
import threading
import time
import uuid
from datetime import datetime, timedelta, time as dt_time
from typing import Any, Dict, List, Optional, Tuple

import pytz
import requests
import websockets
from google.protobuf.json_format import MessageToDict
from sqlalchemy import text

from backend.config import settings
from backend.database import SessionLocal
from backend.services.upstox_proto import MarketDataFeedV3_pb2 as feed_pb
from backend.services.upstox_service import UpstoxService

logger = logging.getLogger(__name__)

_CACHE_LOCK = threading.Lock()
_OI_LTP_BY_KEY: Dict[str, Dict[str, Any]] = {}
_FEED_THREAD: Optional[threading.Thread] = None
_STOP_EVENT = threading.Event()
# Last subscribed universe (base callers + named providers).
_LAST_KEYS_SIG: Optional[Tuple[str, ...]] = None
# Last base universe from ensure_market_feed_running (excludes sidecar providers).
_BASE_KEYS_SIG: Optional[Tuple[str, ...]] = None
# Named sidecar key sets (e.g. stock_option_executed) merged into every subscribe.
_PROVIDER_KEYS: Dict[str, Tuple[str, ...]] = {}
# Highest-priority WS providers (always placed at index 0 of chunk 0 ahead of all other algos).
_PRIORITY_PROVIDERS: Tuple[str, ...] = ("kairos",)
_PRIORITY_LOCK_PROVIDER: Optional[str] = None
_PRIORITY_LOCK_UNTIL_MONO: float = 0.0
_FEED_LAST_ERROR: Optional[str] = None
# KAIROS exclusive window (09:10–09:25): one owner for subscription changes.
_EXCLUSIVE_WS_ACTIVE: bool = False
_EXCLUSIVE_WS_OWNER: Optional[str] = None
_EXCLUSIVE_FULL_UNIVERSE: Optional[Tuple[str, ...]] = None
_EXCLUSIVE_DEFERRED_CHANGES: int = 0
ESSENTIAL_FEED_PROVIDERS: Tuple[str, ...] = ("kairos", "open_low_high")

_CHUNK = 100
_CANDLE_LOCK = threading.Lock()
_WS_1M_STATE: Dict[Tuple[str, str], Dict[str, Any]] = {}
_WS_1M_KEYS_BY_IK: Dict[str, set] = {}
_WS_1M_LAST_FLUSH: Dict[Tuple[str, str], float] = {}
# Feed generation: bumped on every full restart; frames from an older generation are dropped.
_FEED_GEN = 0
_FEED_THREAD_STOP: Optional[threading.Event] = None
# Live connection handle for incremental sub/unsub: {"gen", "loop", "ws", "subscribed": set}.
_FEED_CONN: Dict[str, Any] = {}
_FEED_CONN_LOCK = threading.Lock()
_FEED_METRICS: Dict[str, Any] = {}
_FEED_METRICS_LOCK = threading.Lock()
# Per-minute sum of last-traded quantities (ltq) when I1 bar volume is absent.
_MINUTE_LTQ_VOL: Dict[Tuple[str, str], int] = {}
# Per-minute opening cumulative exchange volume (vtt) for exact forming-candle delta volume.
# Value is None when the feed joined mid-minute (prevents substituting cumulative vtt).
_MINUTE_VTT_OPEN: Dict[Tuple[str, str], Optional[int]] = {}
# Last seen (minute_iso, vtt) per instrument key for clean minute rollover baselines.
_LAST_VTT_BY_KEY: Dict[str, Tuple[str, int]] = {}
# Per-IST-minute tick counts by segment (EQ / INDEX / FUT / OTHER) for OLH diagnosis.
_SEG_TICK_LOCK = threading.Lock()
_SEG_TICK_MINUTE: Optional[str] = None  # "HH:MM" IST
_SEG_TICK_COUNTS: Dict[str, int] = {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0}
_SEG_TICK_KEYS: Dict[str, set] = {"EQ": set(), "INDEX": set(), "FUT": set(), "OTHER": set()}
# Rolling tick timestamps (mono) per segment for last-60s canary.
_SEG_TICK_RECENT: Dict[str, List[float]] = {"EQ": [], "INDEX": [], "FUT": [], "OTHER": []}
_SEG_TICK_RECENT_MAX = 5000
IST = pytz.timezone("Asia/Kolkata")


def _nullable_int(v: Any) -> Optional[int]:
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _ltt_to_ist(ltt: Any, fallback: Optional[datetime] = None) -> datetime:
    """Parse Upstox LTPC ``ltt`` (epoch ms or sec) → tz-aware IST."""
    fb = fallback or datetime.now(IST)
    if fb.tzinfo is None:
        fb = IST.localize(fb)
    else:
        fb = fb.astimezone(IST)
    if ltt is None:
        return fb
    try:
        raw = float(ltt)
    except (TypeError, ValueError):
        return fb
    if raw <= 0:
        return fb
    # Heuristic: ms vs sec
    if raw > 1e12:
        epoch = raw / 1000.0
    elif raw > 1e10:
        epoch = raw / 1000.0
    else:
        epoch = raw
    try:
        return datetime.fromtimestamp(epoch, tz=IST)
    except (OSError, OverflowError, ValueError):
        return fb


def _on_closed_1m_persist(candle: Any) -> None:
    """Persist closed (or PARTIAL-closed) 1m from the shared candle builder."""
    from backend.services.open_low_high.candle_builder import Candle1m

    if not isinstance(candle, Candle1m):
        return
    if candle.tick_count < 1 and candle.candle_source != "i1":
        return  # ≥1 valid LTP required (I1 seed allowed)
    minute_iso = candle.minute_start.isoformat()
    _submit_ws_1m(candle.instrument_key, minute_iso, candle.to_persist_dict())
    # Official-open cross-check when both tick-built and I1 present on 09:15.
    if (
        candle.minute_start.hour == 9
        and candle.minute_start.minute == 15
        and candle.i1_open is not None
        and candle.tick_count >= 1
    ):
        try:
            from backend.services.open_low_high.candle_builder import compare_official_open
            from backend.services.open_low_high.config import OFFICIAL_OPEN_TOLERANCE_PCT

            compare_official_open(
                {"open": candle.open, "high": candle.high, "low": candle.low},
                {"open": candle.i1_open, "high": candle.i1_high, "low": candle.i1_low},
                tolerance_pct=float(OFFICIAL_OPEN_TOLERANCE_PCT),
                label=f"{candle.instrument_key}@09:15",
            )
        except Exception:
            logger.debug("official_open cross-check skipped", exc_info=True)


def _builder():
    from backend.services.open_low_high.candle_builder import get_global_builder, set_global_on_closed

    b = get_global_builder()
    if b._on_closed is None:
        set_global_on_closed(_on_closed_1m_persist)
    return b


def get_segment_tick_counts_last_sec(window_sec: int = 60) -> Dict[str, int]:
    """Live tick counts per segment within the last ``window_sec`` (monotonic clock)."""
    now = time.monotonic()
    cutoff = now - float(window_sec)
    with _SEG_TICK_LOCK:
        out: Dict[str, int] = {}
        for seg, stamps in _SEG_TICK_RECENT.items():
            # Prune while counting
            kept = [t for t in stamps if t >= cutoff]
            _SEG_TICK_RECENT[seg] = kept[-_SEG_TICK_RECENT_MAX:]
            out[seg] = len(kept)
        return out


def mark_olh_1m_partial_on_reconnect() -> int:
    """After WS reconnect, mark in-progress 1m bars PARTIAL and resume."""
    try:
        touched = _builder().mark_partial_on_reconnect()
        return len(touched)
    except Exception:
        logger.debug("mark_olh_1m_partial_on_reconnect failed", exc_info=True)
        return 0


def _segment_of_ik(ik: str) -> str:
    u = (ik or "").upper()
    if u.startswith("NSE_EQ|") or u.startswith("NSE_EQ:"):
        return "EQ"
    if u.startswith("NSE_INDEX|") or u.startswith("NSE_INDEX:"):
        return "INDEX"
    if u.startswith("NSE_FO|") or u.startswith("NSE_FO:"):
        return "FUT"
    return "OTHER"


def _record_segment_tick(ik: str, now_ist: Optional[datetime] = None) -> None:
    """Count live ticks per segment; flush prior minute to host-persisted OHL log (09:00–09:30)."""
    global _SEG_TICK_MINUTE, _SEG_TICK_COUNTS, _SEG_TICK_KEYS
    t = now_ist or datetime.now(IST)
    if t.tzinfo is None:
        t = IST.localize(t)
    else:
        t = t.astimezone(IST)
    minute_key = t.strftime("%H:%M")
    seg = _segment_of_ik(ik)
    flush_payload: Optional[Dict[str, Any]] = None
    with _SEG_TICK_LOCK:
        if _SEG_TICK_MINUTE is None:
            _SEG_TICK_MINUTE = minute_key
        elif minute_key != _SEG_TICK_MINUTE:
            flush_payload = {
                "minute": _SEG_TICK_MINUTE,
                "counts": dict(_SEG_TICK_COUNTS),
                "keys": {k: len(v) for k, v in _SEG_TICK_KEYS.items()},
                "day": t.strftime("%Y-%m-%d"),
            }
            _SEG_TICK_MINUTE = minute_key
            _SEG_TICK_COUNTS = {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0}
            _SEG_TICK_KEYS = {"EQ": set(), "INDEX": set(), "FUT": set(), "OTHER": set()}
        _SEG_TICK_COUNTS[seg] = int(_SEG_TICK_COUNTS.get(seg, 0)) + 1
        _SEG_TICK_KEYS.setdefault(seg, set()).add(ik)
        recent = _SEG_TICK_RECENT.setdefault(seg, [])
        recent.append(time.monotonic())
        if len(recent) > _SEG_TICK_RECENT_MAX:
            del recent[: len(recent) - _SEG_TICK_RECENT_MAX]
    if flush_payload:
        _flush_segment_tick_minute(flush_payload)


def _flush_segment_tick_minute(payload: Dict[str, Any]) -> None:
    """Persist one minute's segment tick counts outside the ephemeral container FS when possible."""
    minute = str(payload.get("minute") or "")
    counts = payload.get("counts") or {}
    keys = payload.get("keys") or {}
    detail = (
        f"minute={minute} EQ_ticks={counts.get('EQ', 0)} EQ_keys={keys.get('EQ', 0)} "
        f"INDEX_ticks={counts.get('INDEX', 0)} INDEX_keys={keys.get('INDEX', 0)} "
        f"FUT_ticks={counts.get('FUT', 0)} FUT_keys={keys.get('FUT', 0)} "
        f"OTHER_ticks={counts.get('OTHER', 0)}"
    )
    logger.info("upstox_market_feed seg_ticks %s", detail)
    # Host-persist only for the OLH morning window 09:00–09:30 IST.
    try:
        hh, mm = (int(x) for x in minute.split(":", 1))
    except Exception:
        return
    if hh != 9 or mm > 30:
        return
    try:
        from backend.services.open_low_high.ohl_log import ohl_log, ohl_logs_dir, ohl_log_filename

        ohl_log("success", action="ws_seg_ticks", source="ws", detail=detail)
        # Extra durable file next to OHL_Log (same host-mounted dir).
        base = ohl_log_filename()
        seg_name = (
            f"WS_SegTicks_{base[len('OHL_Log_'):]}"
            if base.startswith("OHL_Log_")
            else f"WS_SegTicks_{base}.txt"
        )
        path = ohl_logs_dir() / seg_name
        with path.open("a", encoding="utf-8") as fh:
            fh.write(f"{datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S IST')} | {detail}\n")
    except Exception:
        logger.debug("seg_ticks host persist skipped", exc_info=True)


def flush_zero_tick_minute_if_needed(now: Optional[datetime] = None) -> bool:
    """Write a WS_SegTicks row for the *previous* minute even when ticks=0.

    ``_record_segment_tick`` only flushes on the next tick; a silent morning
    left no ``WS_SegTicks_25Nov2026``. Scheduler pulses this each minute 09:00–09:30.
    """
    global _SEG_TICK_MINUTE, _SEG_TICK_COUNTS, _SEG_TICK_KEYS
    t = now or datetime.now(IST)
    if t.tzinfo is None:
        t = IST.localize(t)
    else:
        t = t.astimezone(IST)
    if t.hour != 9 or t.minute > 30:
        return False
    cur = t.strftime("%H:%M")
    # Flush the prior minute (e.g. at 09:16:02 flush 09:15).
    prior = t.replace(second=0, microsecond=0) - timedelta(minutes=1)
    prior_key = prior.strftime("%H:%M")
    if prior.hour != 9 or prior.minute > 30:
        return False
    with _SEG_TICK_LOCK:
        # If we already advanced past prior via real ticks, nothing to do.
        if _SEG_TICK_MINUTE is not None and _SEG_TICK_MINUTE != prior_key and _SEG_TICK_MINUTE != cur:
            # Already flushed earlier minutes.
            pass
        if _SEG_TICK_MINUTE == prior_key:
            payload = {
                "minute": prior_key,
                "counts": dict(_SEG_TICK_COUNTS),
                "keys": {k: len(v) for k, v in _SEG_TICK_KEYS.items()},
                "day": t.strftime("%Y-%m-%d"),
            }
            _SEG_TICK_MINUTE = cur
            _SEG_TICK_COUNTS = {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0}
            _SEG_TICK_KEYS = {"EQ": set(), "INDEX": set(), "FUT": set(), "OTHER": set()}
        elif _SEG_TICK_MINUTE is None or _SEG_TICK_MINUTE == cur:
            # No ticks all minute — synthesize a zero row for prior.
            payload = {
                "minute": prior_key,
                "counts": {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0},
                "keys": {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0},
                "day": t.strftime("%Y-%m-%d"),
            }
            _SEG_TICK_MINUTE = cur
            _SEG_TICK_COUNTS = {"EQ": 0, "INDEX": 0, "FUT": 0, "OTHER": 0}
            _SEG_TICK_KEYS = {"EQ": set(), "INDEX": set(), "FUT": set(), "OTHER": set()}
        else:
            return False
    _flush_segment_tick_minute(payload)
    return True


def _flush_debounce_sec() -> float:
    return float(getattr(settings, "UPSTOX_WS_1M_FLUSH_DEBOUNCE_SEC", 2.0) or 2.0)


def _ltq_from_mff(mff: Optional[Dict[str, Any]]) -> int:
    if not isinstance(mff, dict):
        return 0
    ltpc = mff.get("ltpc")
    if not isinstance(ltpc, dict):
        return 0
    try:
        return int(float(ltpc.get("ltq") or 0))
    except (TypeError, ValueError):
        return 0


def _accumulate_ltq_volume(ik: str, minute_iso: str, ltq: int) -> int:
    """Sum ltq per instrument-minute as bar volume when I1 vol is missing."""
    if ltq <= 0:
        k = (ik, minute_iso)
        return int(_MINUTE_LTQ_VOL.get(k, 0))
    k = (ik, minute_iso)
    _MINUTE_LTQ_VOL[k] = int(_MINUTE_LTQ_VOL.get(k, 0)) + int(ltq)
    return _MINUTE_LTQ_VOL[k]


def _reset_ltq_volume_caches_if_new_ist_day() -> None:
    global _MINUTE_LTQ_VOL, _MINUTE_VTT_OPEN, _LAST_VTT_BY_KEY
    now = datetime.now(IST)
    day_key = now.strftime("%Y-%m-%d")
    if getattr(_reset_ltq_volume_caches_if_new_ist_day, "_day", None) == day_key:
        return
    _MINUTE_LTQ_VOL = {}
    _MINUTE_VTT_OPEN = {}
    _LAST_VTT_BY_KEY = {}
    _reset_ltq_volume_caches_if_new_ist_day._day = day_key  # type: ignore[attr-defined]


def _compute_vtt_delta_volume(
    ik: str,
    minute_start: datetime,
    vtt: Optional[int],
) -> Tuple[Optional[int], bool]:
    """Compute exact forming 1-minute candle volume via cumulative exchange vtt delta.

    Returns ``(delta_volume, is_complete)``:
      - At 09:15 IST, session volume starts at 0 so ``vtt`` IS the exact 09:15 bar volume.
      - On clean minute rollover (prev minute was immediately preceding minute),
        baseline = last vtt of preceding minute -> exact forming candle volume.
      - On mid-minute join/reconnect, baseline is unknown -> returns ``(None, False)``
        so cumulative session vtt is NEVER silently substituted as individual candle volume.
    """
    if vtt is None or vtt < 0:
        return None, False
    minute_iso = minute_start.isoformat()
    key = (ik, minute_iso)
    prev_seen = _LAST_VTT_BY_KEY.get(ik)

    if key not in _MINUTE_VTT_OPEN:
        if minute_start.hour == 9 and minute_start.minute == 15:
            _MINUTE_VTT_OPEN[key] = 0
        elif prev_seen is not None:
            prev_min_iso, prev_vtt = prev_seen
            try:
                prev_dt = datetime.fromisoformat(prev_min_iso)
                if prev_dt.tzinfo is None:
                    prev_dt = IST.localize(prev_dt)
                else:
                    prev_dt = prev_dt.astimezone(IST)
                # Adjacent minute (or small quiet gap with zero trades between prev and curr):
                # prev_vtt is the exact cumulative volume at the start of this minute.
                if prev_dt.date() == minute_start.date() and prev_dt < minute_start:
                    _MINUTE_VTT_OPEN[key] = int(prev_vtt)
                else:
                    _MINUTE_VTT_OPEN[key] = None
            except ValueError:
                _MINUTE_VTT_OPEN[key] = None
        else:
            # First tick ever seen for this key after 09:15 (mid-minute join / WS reconnect).
            _MINUTE_VTT_OPEN[key] = None

    _LAST_VTT_BY_KEY[ik] = (minute_iso, int(vtt))
    baseline = _MINUTE_VTT_OPEN.get(key)
    if baseline is None:
        return None, False
    delta = int(vtt) - int(baseline)
    return (max(0, delta), True)


def _parse_i1_timestamp(ts_raw: Any) -> Optional[datetime]:
    """Parse Upstox marketOHLC I1 timestamp (epoch ms/sec string/int or ISO-8601) -> IST."""
    if ts_raw is None:
        return None
    s = str(ts_raw).strip()
    if not s:
        return None
    # Upstox V3 protobuf sends epoch milliseconds as a numeric string, e.g. "1796895540000".
    try:
        n = float(s)
        if n > 1e11:
            n = n / 1000.0
        if n > 1e8:
            return datetime.fromtimestamp(n, tz=IST)
    except (TypeError, ValueError, OSError, OverflowError):
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return IST.localize(dt) if dt.tzinfo is None else dt.astimezone(IST)
    except ValueError:
        return None


_WS_1M_UPSERT_SQL = """
INSERT INTO upstox_ws_intraday_1m (
    instrument_key, candle_time, open, high, low, close,
    oi_open, oi_high, oi_low, oi_close, volume,
    bid_depth_qty, ask_depth_qty, tbq, tsq, candle_source, updated_at
)
VALUES (
    :ik, :candle_time, :open, :high, :low, :close,
    :oi_open, :oi_high, :oi_low, :oi_close, :volume,
    :bid_q, :ask_q, :tbq, :tsq, :source, NOW()
)
ON CONFLICT (instrument_key, candle_time)
DO UPDATE SET
    high = GREATEST(upstox_ws_intraday_1m.high, EXCLUDED.high),
    low = LEAST(upstox_ws_intraday_1m.low, EXCLUDED.low),
    close = EXCLUDED.close,
    oi_open = COALESCE(upstox_ws_intraday_1m.oi_open, EXCLUDED.oi_open),
    oi_high = CASE
        WHEN EXCLUDED.oi_high IS NULL THEN upstox_ws_intraday_1m.oi_high
        WHEN upstox_ws_intraday_1m.oi_high IS NULL THEN EXCLUDED.oi_high
        ELSE GREATEST(upstox_ws_intraday_1m.oi_high, EXCLUDED.oi_high)
    END,
    oi_low = CASE
        WHEN EXCLUDED.oi_low IS NULL THEN upstox_ws_intraday_1m.oi_low
        WHEN upstox_ws_intraday_1m.oi_low IS NULL THEN EXCLUDED.oi_low
        ELSE LEAST(upstox_ws_intraday_1m.oi_low, EXCLUDED.oi_low)
    END,
    oi_close = COALESCE(EXCLUDED.oi_close, upstox_ws_intraday_1m.oi_close),
    volume = CASE
        WHEN EXCLUDED.volume IS NULL THEN upstox_ws_intraday_1m.volume
        WHEN upstox_ws_intraday_1m.volume IS NULL THEN EXCLUDED.volume
        ELSE GREATEST(upstox_ws_intraday_1m.volume, EXCLUDED.volume)
    END,
    bid_depth_qty = COALESCE(EXCLUDED.bid_depth_qty, upstox_ws_intraday_1m.bid_depth_qty),
    ask_depth_qty = COALESCE(EXCLUDED.ask_depth_qty, upstox_ws_intraday_1m.ask_depth_qty),
    tbq = COALESCE(EXCLUDED.tbq, upstox_ws_intraday_1m.tbq),
    tsq = COALESCE(EXCLUDED.tsq, upstox_ws_intraday_1m.tsq),
    candle_source = EXCLUDED.candle_source,
    updated_at = NOW()
WHERE
    EXCLUDED.high > upstox_ws_intraday_1m.high
    OR EXCLUDED.low < upstox_ws_intraday_1m.low
    OR EXCLUDED.close IS DISTINCT FROM upstox_ws_intraday_1m.close
    OR (upstox_ws_intraday_1m.oi_open IS NULL AND EXCLUDED.oi_open IS NOT NULL)
    OR (EXCLUDED.oi_high IS NOT NULL AND (upstox_ws_intraday_1m.oi_high IS NULL OR EXCLUDED.oi_high > upstox_ws_intraday_1m.oi_high))
    OR (EXCLUDED.oi_low IS NOT NULL AND (upstox_ws_intraday_1m.oi_low IS NULL OR EXCLUDED.oi_low < upstox_ws_intraday_1m.oi_low))
    OR (EXCLUDED.oi_close IS NOT NULL AND EXCLUDED.oi_close IS DISTINCT FROM upstox_ws_intraday_1m.oi_close)
    OR (EXCLUDED.volume IS NOT NULL AND (upstox_ws_intraday_1m.volume IS NULL OR EXCLUDED.volume > upstox_ws_intraday_1m.volume))
    OR (EXCLUDED.bid_depth_qty IS NOT NULL AND EXCLUDED.bid_depth_qty IS DISTINCT FROM upstox_ws_intraday_1m.bid_depth_qty)
    OR (EXCLUDED.ask_depth_qty IS NOT NULL AND EXCLUDED.ask_depth_qty IS DISTINCT FROM upstox_ws_intraday_1m.ask_depth_qty)
    OR (EXCLUDED.tbq IS NOT NULL AND EXCLUDED.tbq IS DISTINCT FROM upstox_ws_intraday_1m.tbq)
    OR (EXCLUDED.tsq IS NOT NULL AND EXCLUDED.tsq IS DISTINCT FROM upstox_ws_intraday_1m.tsq)
    OR EXCLUDED.candle_source IS DISTINCT FROM upstox_ws_intraday_1m.candle_source
"""

_ORDERFLOW_1M_UPSERT_SQL = """
INSERT INTO upstox_ws_orderflow_1m (
    instrument_key, bucket_time, oi, oi_change,
    bid_depth_qty, ask_depth_qty, depth_imbalance_ratio,
    tbq, tsq, pressure_ratio, ltp, updated_at
) VALUES (
    :ik, :bt, :oi, :oic, :bid, :ask, :dr, :tbq, :tsq, :pr, :ltp, NOW()
)
ON CONFLICT (instrument_key, bucket_time)
DO UPDATE SET
    oi = EXCLUDED.oi,
    oi_change = EXCLUDED.oi_change,
    bid_depth_qty = EXCLUDED.bid_depth_qty,
    ask_depth_qty = EXCLUDED.ask_depth_qty,
    depth_imbalance_ratio = EXCLUDED.depth_imbalance_ratio,
    tbq = EXCLUDED.tbq,
    tsq = EXCLUDED.tsq,
    pressure_ratio = EXCLUDED.pressure_ratio,
    ltp = EXCLUDED.ltp,
    updated_at = NOW()
WHERE
    (upstox_ws_orderflow_1m.oi, upstox_ws_orderflow_1m.oi_change, upstox_ws_orderflow_1m.bid_depth_qty,
     upstox_ws_orderflow_1m.ask_depth_qty, upstox_ws_orderflow_1m.depth_imbalance_ratio, upstox_ws_orderflow_1m.tbq,
     upstox_ws_orderflow_1m.tsq, upstox_ws_orderflow_1m.pressure_ratio, upstox_ws_orderflow_1m.ltp)
    IS DISTINCT FROM
    (EXCLUDED.oi, EXCLUDED.oi_change, EXCLUDED.bid_depth_qty, EXCLUDED.ask_depth_qty, EXCLUDED.depth_imbalance_ratio,
     EXCLUDED.tbq, EXCLUDED.tsq, EXCLUDED.pressure_ratio, EXCLUDED.ltp)
"""

_ORDERFLOW_LATEST_UPSERT_SQL = """
INSERT INTO upstox_ws_orderflow_latest (
    instrument_key, bid_depth_qty, ask_depth_qty, depth_imbalance_ratio,
    tbq, tsq, pressure_ratio, oi, ltp, oi_change, updated_at
) VALUES (
    :ik, :bid, :ask, :dr, :tbq, :tsq, :pr, :oi, :ltp, :oic, NOW()
)
ON CONFLICT (instrument_key) DO UPDATE SET
    bid_depth_qty = EXCLUDED.bid_depth_qty,
    ask_depth_qty = EXCLUDED.ask_depth_qty,
    depth_imbalance_ratio = EXCLUDED.depth_imbalance_ratio,
    tbq = EXCLUDED.tbq,
    tsq = EXCLUDED.tsq,
    pressure_ratio = EXCLUDED.pressure_ratio,
    oi = EXCLUDED.oi,
    ltp = EXCLUDED.ltp,
    oi_change = EXCLUDED.oi_change,
    updated_at = NOW()
WHERE
    (upstox_ws_orderflow_latest.bid_depth_qty, upstox_ws_orderflow_latest.ask_depth_qty,
     upstox_ws_orderflow_latest.depth_imbalance_ratio, upstox_ws_orderflow_latest.tbq, upstox_ws_orderflow_latest.tsq,
     upstox_ws_orderflow_latest.pressure_ratio, upstox_ws_orderflow_latest.oi, upstox_ws_orderflow_latest.ltp,
     upstox_ws_orderflow_latest.oi_change)
    IS DISTINCT FROM
    (EXCLUDED.bid_depth_qty, EXCLUDED.ask_depth_qty, EXCLUDED.depth_imbalance_ratio, EXCLUDED.tbq, EXCLUDED.tsq,
     EXCLUDED.pressure_ratio, EXCLUDED.oi, EXCLUDED.ltp, EXCLUDED.oi_change)
"""


def _ws_1m_params(ik: str, minute_iso: str, candle: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "ik": ik,
        "candle_time": minute_iso,
        "open": float(candle["open"]),
        "high": float(candle["high"]),
        "low": float(candle["low"]),
        "close": float(candle["close"]),
        "oi_open": _nullable_int(candle.get("oi_open")),
        "oi_high": _nullable_int(candle.get("oi_high")),
        "oi_low": _nullable_int(candle.get("oi_low")),
        "oi_close": _nullable_int(candle.get("oi_close")),
        "volume": _nullable_int(candle.get("volume")),
        "bid_q": _nullable_int(candle.get("bid_depth_qty")),
        "ask_q": _nullable_int(candle.get("ask_depth_qty")),
        "tbq": _nullable_int(candle.get("tbq")),
        "tsq": _nullable_int(candle.get("tsq")),
        "source": str(candle.get("candle_source") or "ltp_tick"),
    }


def _orderflow_1m_params(ik: str, minute_iso: str, candle: Dict[str, Any]) -> Dict[str, Any]:
    bid = int(candle.get("bid_depth_qty") or 0)
    ask = int(candle.get("ask_depth_qty") or 0)
    tbq = int(candle.get("tbq") or 0)
    tsq = int(candle.get("tsq") or 0)
    oi_close = int(candle.get("oi_close") or 0)
    oi_open = int(candle.get("oi_open") or oi_close)
    return {
        "ik": ik,
        "bt": minute_iso,
        "oi": oi_close,
        "oic": oi_close - oi_open,
        "bid": bid,
        "ask": ask,
        "dr": bid / max(ask, 1),
        "tbq": tbq,
        "tsq": tsq,
        "pr": tbq / max(tsq, 1),
        "ltp": float(candle.get("close") or 0),
    }


def _orderflow_latest_params(ik: str, fields: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "ik": ik,
        "bid": int(fields.get("bid_depth_qty") or 0),
        "ask": int(fields.get("ask_depth_qty") or 0),
        "dr": float(fields.get("depth_imbalance_ratio") or 1.0),
        "tbq": int(fields.get("tbq") or 0),
        "tsq": int(fields.get("tsq") or 0),
        "pr": float(fields.get("pressure_ratio") or 1.0),
        "oi": fields.get("oi"),
        "ltp": fields.get("ltp"),
        "oic": int(fields.get("oi_change") or 0),
    }


def _persist_ws_1m_candle(ik: str, minute_iso: str, candle: Dict[str, Any]) -> None:
    """Synchronous single-row persist (tests / tooling). Live feed uses ``_submit_ws_1m``."""
    params = _ws_1m_params(ik, minute_iso, candle)
    db = SessionLocal()
    try:
        db.execute(text(_WS_1M_UPSERT_SQL), params)
        db.commit()
    except Exception as e:
        db.rollback()
        logger.debug("upstox_market_feed: ws 1m persist failed for %s %s: %s", ik, minute_iso, e)
    finally:
        db.close()
    # Orderflow archive only when OI/depth present (futures); never required for EQ/INDEX.
    if params["oi_close"] is not None or params["oi_open"] is not None:
        _persist_orderflow_1m(ik, minute_iso, candle)


def _persist_orderflow_1m(ik: str, minute_iso: str, candle: Dict[str, Any]) -> None:
    """1-minute order-flow archive (OI, depth, TBQ/TSQ) for backtest / silent accumulation."""
    db = SessionLocal()
    try:
        db.execute(text(_ORDERFLOW_1M_UPSERT_SQL), _orderflow_1m_params(ik, minute_iso, candle))
        db.commit()
    except Exception as e:
        db.rollback()
        logger.debug("upstox_market_feed: orderflow 1m persist failed %s %s: %s", ik, minute_iso, e)
    finally:
        db.close()


def _persist_orderflow_latest(ik: str, fields: Dict[str, Any]) -> None:
    """Synchronous single-row persist (tests / tooling). Live feed uses ``_submit_orderflow_latest``."""
    db = SessionLocal()
    try:
        db.execute(text(_ORDERFLOW_LATEST_UPSERT_SQL), _orderflow_latest_params(ik, fields))
        db.commit()
    except Exception as e:
        db.rollback()
        logger.debug("upstox_market_feed: orderflow persist failed %s: %s", ik, e)
    finally:
        db.close()


_BATCH_SQL = {
    "ws_1m": _WS_1M_UPSERT_SQL,
    "orderflow_1m": _ORDERFLOW_1M_UPSERT_SQL,
    "orderflow_latest": _ORDERFLOW_LATEST_UPSERT_SQL,
}


def _batch_write(db: Any, kind: str, rows: List[Dict[str, Any]]) -> None:
    """One executemany per kind; the writer commits once per batch."""
    db.execute(text(_BATCH_SQL[kind]), rows)


def _writer():
    """Process-wide batched candle writer (started lazily, single thread)."""
    from backend.services import ws_candle_writer as wcw

    w = wcw.get_or_create_writer(
        lambda: wcw.WsCandleWriter(
            session_factory=lambda: SessionLocal(),
            batch_write_fn=_batch_write,
            max_batch=int(getattr(settings, "WS_WRITER_MAX_BATCH", 500) or 500),
            flush_interval_sec=float(getattr(settings, "WS_WRITER_FLUSH_INTERVAL_SEC", 0.25) or 0.25),
        )
    )
    if not w.is_alive() and not getattr(w, "_feed_hooks_installed", False):
        w.add_periodic("builder_flush_closed", _periodic_flush_closed, 1.0)
        w.add_periodic("day_roll", _maybe_day_roll, 30.0)
        w.add_periodic("safeguards", _run_write_safeguards, 15.0)
        w._feed_hooks_installed = True  # type: ignore[attr-defined]
    if getattr(w, "_session_factory", None) is not None:
        w.ensure_started()
    return w


def _submit_ws_1m(ik: str, minute_iso: str, candle: Dict[str, Any]) -> bool:
    """Queue a 1m row (and its orderflow archive) — no DB I/O on the caller's thread."""
    params = _ws_1m_params(ik, minute_iso, candle)
    w = _writer()
    queued = w.submit("ws_1m", (ik, minute_iso), params)
    if params["oi_close"] is not None or params["oi_open"] is not None:
        w.submit("orderflow_1m", (ik, minute_iso), _orderflow_1m_params(ik, minute_iso, candle))
    return queued


def _submit_orderflow_latest(ik: str, fields: Dict[str, Any]) -> bool:
    return _writer().submit("orderflow_latest", ik, _orderflow_latest_params(ik, fields))


def _update_ws_1m_candle(
    ik: str,
    ltp: float,
    oi: Optional[int],
    now_mono: float,
    *,
    exchange_ts: Optional[datetime] = None,
    volume: Optional[int] = None,
    bid_depth_qty: Optional[int] = None,
    ask_depth_qty: Optional[int] = None,
    tbq: Optional[int] = None,
    tsq: Optional[int] = None,
    candle_source: str = "ltp_tick",
) -> None:
    """Build 1m from LTP + exchange ts. OI/volume optional — never gate persist."""
    from backend.services.open_low_high.candle_builder import TickEvent

    ts = exchange_ts or datetime.now(IST)
    if ts.tzinfo is None:
        ts = IST.localize(ts)
    else:
        ts = ts.astimezone(IST)
    minute_start = ts.replace(second=0, microsecond=0)
    minute_iso = minute_start.isoformat()

    vol_n = _nullable_int(volume)
    if vol_n is not None and vol_n <= 0:
        vol_n = None  # absent / unknown — never store fake zero as "volume present"
    builder = _builder()
    candle = builder.ingest_tick(
        TickEvent(
            instrument_key=ik,
            ltp=float(ltp),
            exchange_ts=ts,
            oi=_nullable_int(oi),
            volume=vol_n,
            bid_depth_qty=_nullable_int(bid_depth_qty),
            ask_depth_qty=_nullable_int(ask_depth_qty),
            tbq=_nullable_int(tbq),
            tsq=_nullable_int(tsq),
            candle_source=candle_source,
        )
    )
    # Closing of ended bars happens once per frame (feed) / per second (writer), never per tick.
    if candle is None or candle.state == "CLOSED":
        return  # CLOSED bars are immutable; their single persist went through on_closed.
    c = candle.to_persist_dict()
    k = (ik, minute_iso)
    with _CANDLE_LOCK:
        _ws_state_put(ik, minute_iso, c)
        # Persist open bars (IN_PROGRESS / PARTIAL) debounced; unchanged content is skipped by the writer.
        last_flush = float(_WS_1M_LAST_FLUSH.get(k) or 0.0)
        if now_mono - last_flush >= _flush_debounce_sec():
            _submit_ws_1m(ik, minute_iso, c)
            _WS_1M_LAST_FLUSH[k] = now_mono


def _ws_state_put(ik: str, minute_iso: str, c: Dict[str, Any]) -> None:
    """Caller holds ``_CANDLE_LOCK``."""
    _WS_1M_STATE[(ik, minute_iso)] = c
    _WS_1M_KEYS_BY_IK.setdefault(ik, set()).add(minute_iso)


def _periodic_flush_closed() -> None:
    """Close ended bars even when no frames arrive (after close / quiet symbols)."""
    _builder().flush_closed()


def _maybe_day_roll() -> None:
    """Daily reset: drop previous-day bars from memory (DB is the store of record)."""
    global _WS_1M_STATE, _WS_1M_LAST_FLUSH, _WS_1M_KEYS_BY_IK
    today = datetime.now(IST).date()
    if _FEED_METRICS.get("day") == today.isoformat():
        return
    day_start = IST.localize(datetime(today.year, today.month, today.day))
    evicted = _builder().evict_before(day_start)
    prefix = today.isoformat()
    with _CANDLE_LOCK:
        _WS_1M_STATE = {k: v for k, v in _WS_1M_STATE.items() if k[1].startswith(prefix)}
        _WS_1M_LAST_FLUSH = {k: v for k, v in _WS_1M_LAST_FLUSH.items() if k[1].startswith(prefix)}
        idx: Dict[str, set] = {}
        for ik_, miso in _WS_1M_STATE:
            idx.setdefault(ik_, set()).add(miso)
        _WS_1M_KEYS_BY_IK = idx
    _FEED_METRICS["day"] = today.isoformat()
    logger.info("upstox_market_feed: day roll %s evicted_builder_bars=%s", today, evicted)


def _market_hours_now() -> bool:
    t = datetime.now(IST)
    return t.weekday() < 5 and dt_time(9, 0) <= t.time() <= dt_time(15, 40)


def _feed_threads_alive() -> int:
    return sum(1 for t in threading.enumerate() if t.name == "upstox-market-feed-v3" and t.is_alive())


def _run_write_safeguards() -> None:
    from backend.services import ws_candle_writer as wcw

    w = wcw.get_writer()
    if w is None:
        return
    fm = feed_metrics()
    wcw.evaluate_safeguards(
        w,
        builder_stats=_builder().stats(),
        feed_metrics=fm,
        thresholds=wcw.thresholds_from_settings(settings),
        market_hours=_market_hours_now(),
    )


def _record_frame_metrics(ingest_ms: float, n_keys: int, latencies: List[Tuple[str, float]]) -> None:
    with _FEED_METRICS_LOCK:
        _FEED_METRICS["frames"] = int(_FEED_METRICS.get("frames") or 0) + 1
        _FEED_METRICS["last_frame_ingest_ms"] = round(ingest_ms, 2)
        _FEED_METRICS["last_frame_keys"] = n_keys
        _FEED_METRICS["last_frame_at"] = datetime.now(IST).isoformat()
        win = _FEED_METRICS.setdefault("frame_ms_window", collections.deque(maxlen=500))
        win.append(ingest_ms)
        lat_win = _FEED_METRICS.setdefault("latency_window", collections.deque(maxlen=5000))
        per = _FEED_METRICS.setdefault("per_symbol_latency", {})
        for ik_, lat in latencies:
            lat_win.append(lat)
            per[ik_] = round(lat, 3)


def _pctl(values: List[float], q: float) -> Optional[float]:
    if not values:
        return None
    vs = sorted(values)
    idx = min(len(vs) - 1, max(0, int(round(q * (len(vs) - 1)))))
    return round(vs[idx], 3)


def feed_metrics() -> Dict[str, Any]:
    """Feed-thread ingest metrics (no locks shared with the ingest loop except a tiny metrics lock)."""
    with _FEED_METRICS_LOCK:
        fw = list(_FEED_METRICS.get("frame_ms_window") or [])
        lw = list(_FEED_METRICS.get("latency_window") or [])
        per = dict(_FEED_METRICS.get("per_symbol_latency") or {})
        out = {
            "frames": int(_FEED_METRICS.get("frames") or 0),
            "last_frame_ingest_ms": _FEED_METRICS.get("last_frame_ingest_ms"),
            "last_frame_keys": _FEED_METRICS.get("last_frame_keys"),
            "last_frame_at": _FEED_METRICS.get("last_frame_at"),
            "stale_generation_frames_dropped": int(_FEED_METRICS.get("stale_generation_frames_dropped") or 0),
            "incremental_resubscribes": int(_FEED_METRICS.get("incremental_resubscribes") or 0),
            "full_restarts": int(_FEED_METRICS.get("full_restarts") or 0),
            "old_thread_join_timeouts": int(_FEED_METRICS.get("old_thread_join_timeouts") or 0),
        }
    out["frame_ingest_ms_p50"] = _pctl(fw, 0.5)
    out["frame_ingest_ms_p95"] = _pctl(fw, 0.95)
    out["exchange_to_ingest_latency_sec_p50"] = _pctl(lw, 0.5)
    out["exchange_to_ingest_latency_sec_p95"] = _pctl(lw, 0.95)
    out["per_symbol_latency_sec_worst10"] = dict(sorted(per.items(), key=lambda kv: -kv[1])[:10])
    out["feed_threads_alive"] = _feed_threads_alive()
    out["feed_generation"] = _FEED_GEN
    return out


def _safe_write_path_metrics() -> Dict[str, Any]:
    try:
        return write_path_metrics()
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


def write_path_metrics() -> Dict[str, Any]:
    """Observability for the candle write path (writer + builder + feed + DB pool)."""
    from backend.services import ws_candle_writer as wcw

    w = wcw.get_writer()
    out: Dict[str, Any] = {
        "writer": w.metrics() if w is not None else {"writer_alive": False, "note": "not started"},
        "builder": _builder().stats(),
        "feed": feed_metrics(),
    }
    try:
        from backend.database import get_db_pool_stats

        out["db_pool"] = get_db_pool_stats()
    except Exception as exc:
        out["db_pool"] = {"error": str(exc)}
    return out


def _stale_after_sec() -> float:
    return float(getattr(settings, "UPSTOX_MARKET_FEED_STALE_SEC", 120.0) or 120.0)


def _normalize_ik(key: str) -> str:
    return (key or "").strip().replace(":", "|")


def _market_ff_from_feed(feed_val: Any) -> Optional[Dict[str, Any]]:
    """Return MarketFullFeed **or** IndexFullFeed (indices use ``indexFF``).

    2026-11-23: INDEX ticks were 0 all morning because only ``marketFF`` was
    parsed — Upstox v3 puts NSE_INDEX under ``fullFeed.indexFF`` (ltpc + ohlc).
    """
    if not isinstance(feed_val, dict):
        return None
    ff = feed_val.get("fullFeed") or feed_val.get("full_feed")
    if not isinstance(ff, dict):
        return None
    mff = ff.get("marketFF") or ff.get("marketFf") or ff.get("market_ff")
    if isinstance(mff, dict):
        return mff
    iff = ff.get("indexFF") or ff.get("indexFf") or ff.get("index_ff")
    return iff if isinstance(iff, dict) else None


def _best_bid_ask(mff: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
    ml = mff.get("marketLevel") or mff.get("market_level") or {}
    quotes = ml.get("bidAskQuote") or ml.get("bid_ask_quote") or []
    if not isinstance(quotes, list) or not quotes:
        return None, None
    q0 = quotes[0] if isinstance(quotes[0], dict) else None
    if not q0:
        return None, None
    bid = ask = None
    try:
        bp = q0.get("bidP") or q0.get("bid_p")
        if bp is not None:
            bid = float(bp)
    except (TypeError, ValueError):
        bid = None
    try:
        ap = q0.get("askP") or q0.get("ask_p")
        if ap is not None:
            ask = float(ap)
    except (TypeError, ValueError):
        ask = None
    return bid, ask


def _depth_from_mff(mff: Dict[str, Any], *, levels: int = 5) -> Tuple[int, int, float]:
    """Sum bid/ask quantity at top N levels; return (bid_qty, ask_qty, imbalance ratio)."""
    ml = mff.get("marketLevel") or mff.get("market_level") or {}
    quotes = ml.get("bidAskQuote") or ml.get("bid_ask_quote") or []
    if not isinstance(quotes, list):
        return 0, 0, 1.0
    bid_q = 0
    ask_q = 0
    for q in quotes[:levels]:
        if not isinstance(q, dict):
            continue
        try:
            bid_q += int(float(q.get("bidQ") or q.get("bid_q") or 0))
            ask_q += int(float(q.get("askQ") or q.get("ask_q") or 0))
        except (TypeError, ValueError):
            continue
    if ask_q <= 0:
        ratio = 2.0 if bid_q > 0 else 1.0
    else:
        ratio = bid_q / ask_q
    return bid_q, ask_q, ratio


def _extract_i1_bars_from_feed_value(feed_val: Any) -> List[Dict[str, Any]]:
    """Parse WS I1 OHLC bars from marketOHLC."""
    mff = _market_ff_from_feed(feed_val)
    if not mff:
        return []
    moh = mff.get("marketOHLC") or mff.get("market_ohlc") or {}
    arr = moh.get("ohlc") if isinstance(moh, dict) else None
    if not isinstance(arr, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in arr:
        if not isinstance(row, dict):
            continue
        interval = str(row.get("interval") or "").strip().upper()
        if interval not in ("I1", "1MIN", "1M"):
            continue
        try:
            o = float(row.get("open") or 0)
            cl = float(row.get("close") or 0)
            vol = int(float(row.get("vol") or row.get("volume") or 0))
        except (TypeError, ValueError):
            continue
        if o <= 0 or cl <= 0:
            continue
        out.append(
            {
                "timestamp": row.get("ts") or row.get("timestamp"),
                "open": o,
                "high": float(row.get("high") or cl),
                "low": float(row.get("low") or o),
                "close": cl,
                "volume": vol,
            }
        )
    return out


def _ltt_from_mff(mff: Optional[Dict[str, Any]]) -> Any:
    if not isinstance(mff, dict):
        return None
    ltpc = mff.get("ltpc")
    if not isinstance(ltpc, dict):
        return None
    return ltpc.get("ltt")


def _extract_feed_fields(feed_val: Any) -> Dict[str, Any]:
    """Parse OI, LTP, LTT, ATP (VWAP), VTT (cum vol), depth, tbq/tsq from one WS feed entry."""
    oi, ltp = _extract_oi_ltp_from_feed_value(feed_val)
    mff = _market_ff_from_feed(feed_val)
    bid_q = ask_q = 0
    depth_ratio = 1.0
    tbq = tsq = 0
    ltq = 0
    ltt = None
    vtt: Optional[int] = None
    atp: Optional[float] = None
    best_bid = best_ask = None
    if mff:
        bid_q, ask_q, depth_ratio = _depth_from_mff(mff)
        ltq = _ltq_from_mff(mff)
        ltt = _ltt_from_mff(mff)
        best_bid, best_ask = _best_bid_ask(mff)
        try:
            tbq = int(float(mff.get("tbq") or 0))
            tsq = int(float(mff.get("tsq") or 0))
        except (TypeError, ValueError):
            tbq = tsq = 0
        if mff.get("vtt") is not None:
            try:
                vtt_val = int(float(mff.get("vtt")))
                if vtt_val >= 0:
                    vtt = vtt_val
            except (TypeError, ValueError):
                vtt = None
        if mff.get("atp") is not None:
            try:
                atp_val = float(mff.get("atp"))
                if atp_val > 0:
                    atp = atp_val
            except (TypeError, ValueError):
                atp = None
    pressure = (tbq / tsq) if tsq > 0 else (2.0 if tbq > 0 else 1.0)
    return {
        "oi": oi,
        "ltp": ltp,
        "ltt": ltt,
        "ltq": ltq,
        "vtt": vtt,
        "atp": atp,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "bid_depth_qty": bid_q,
        "ask_depth_qty": ask_q,
        "depth_imbalance_ratio": depth_ratio,
        "tbq": tbq,
        "tsq": tsq,
        "pressure_ratio": pressure,
        "i1_bars": _extract_i1_bars_from_feed_value(feed_val),
    }


def _extract_oi_ltp_from_feed_value(feed_val: Any) -> Tuple[Optional[int], Optional[float]]:
    """Parse one Feed message dict (from protobuf JSON) for OI and LTP."""
    if not isinstance(feed_val, dict):
        return None, None
    oi: Optional[int] = None
    ltp: Optional[float] = None

    # Prefer shared helper so IndexFullFeed (indexFF) is not skipped.
    mff = _market_ff_from_feed(feed_val)
    if isinstance(mff, dict):
        if mff.get("oi") is not None:
            try:
                oi = int(float(mff["oi"]))
            except (TypeError, ValueError):
                pass
        ltpc = mff.get("ltpc")
        if isinstance(ltpc, dict) and ltpc.get("ltp") is not None:
            try:
                ltp = float(ltpc["ltp"])
            except (TypeError, ValueError):
                pass

    # Top-level ltpc (ltpc-only mode) — rare but valid for index/EQ.
    if ltp is None:
        top = feed_val.get("ltpc")
        if isinstance(top, dict) and top.get("ltp") is not None:
            try:
                ltp = float(top["ltp"])
            except (TypeError, ValueError):
                pass

    if oi is None or ltp is None:
        flg = feed_val.get("firstLevelWithGreeks") or feed_val.get("first_level_with_greeks")
        if isinstance(flg, dict):
            if oi is None and flg.get("oi") is not None:
                try:
                    oi = int(float(flg["oi"]))
                except (TypeError, ValueError):
                    pass
            ltpc = flg.get("ltpc")
            if ltp is None and isinstance(ltpc, dict) and ltpc.get("ltp") is not None:
                try:
                    ltp = float(ltpc["ltp"])
                except (TypeError, ValueError):
                    pass

    return oi, ltp


def _ingest_feed_response_dict(d: Dict[str, Any]) -> None:
    feeds = d.get("feeds")
    if not isinstance(feeds, dict):
        return
    _reset_ltq_volume_caches_if_new_ist_day()
    now = time.monotonic()
    now_ist = datetime.now(IST)
    # Staging: optional raw frame recording 09:00–09:35 + feed-type contract metrics.
    try:
        from backend.services.open_low_high.raw_recording import record_ws_frame

        record_ws_frame(d, now=now_ist)
    except Exception:
        pass
    try:
        from backend.services.open_low_high.feed_contract import note_feed_observation

        sub: set = set()
        try:
            if _LAST_KEYS_SIG:
                sub |= set(_LAST_KEYS_SIG)
            for _pk in _PROVIDER_KEYS.values():
                sub |= set(_pk)
        except Exception:
            sub = set()
        for raw_key, feed_val in feeds.items():
            note_feed_observation(
                _normalize_ik(str(raw_key)),
                feed_val,
                subscribed_keys=sub or None,
                now=now_ist,
            )
    except Exception:
        pass
    t_frame = time.perf_counter()
    frame_latencies: List[Tuple[str, float]] = []
    kairos_ticks: List[Tuple[str, float, datetime]] = []
    try:
        with _CACHE_LOCK:
            _ingest_feeds_locked(feeds, now, now_ist, frame_latencies, kairos_ticks)
        # KAIROS intrabar exit hook may touch the DB (cache reload / trade change): never under _CACHE_LOCK.
        if kairos_ticks:
            try:
                from backend.services.kairos.service import on_kairos_ltp_tick

                for _ik, _ltp, _ts in kairos_ticks:
                    try:
                        on_kairos_ltp_tick(_ik, ltp=_ltp, now=_ts)
                    except Exception as kr_exc:
                        logger.debug("upstox_market_feed: kairos tick skipped %s: %s", _ik, kr_exc)
            except Exception:
                logger.debug("upstox_market_feed: kairos tick hook unavailable", exc_info=True)
    finally:
        # One close pass per frame (O(open bars)); closed bars are enqueued, never written here.
        try:
            _builder().flush_closed()
        except Exception:
            logger.debug("per-frame flush_closed failed", exc_info=True)
        _record_frame_metrics((time.perf_counter() - t_frame) * 1000.0, len(feeds), frame_latencies)


def _ingest_feeds_locked(
    feeds: Dict[str, Any],
    now: float,
    now_ist: datetime,
    frame_latencies: List[Tuple[str, float]],
    kairos_ticks: Optional[List[Tuple[str, float, datetime]]] = None,
) -> None:
    """Per-frame loop; caller holds ``_CACHE_LOCK``. Must not perform DB I/O."""
    for raw_key, feed_val in feeds.items():
        ik = _normalize_ik(str(raw_key))
        parsed = _extract_feed_fields(feed_val)
        oi = parsed.get("oi")
        ltp = parsed.get("ltp")
        if oi is None and ltp is None and not parsed.get("i1_bars"):
            continue
        # Count every accepted feed update (pre-persist) so EQ/INDEX silence is visible.
        _record_segment_tick(ik, now_ist)
        prev = _OI_LTP_BY_KEY.get(ik, {})
        eff_oi = int(oi) if oi is not None else prev.get("oi")
        eff_ltp = float(ltp) if ltp is not None else prev.get("ltp")
        oi_chg_tick = 0
        if eff_oi is not None and prev.get("oi") is not None:
            try:
                oi_chg_tick = int(eff_oi) - int(prev["oi"])
            except (TypeError, ValueError):
                oi_chg_tick = 0
        exch_ts = _ltt_to_ist(parsed.get("ltt"), now_ist)
        # Bucket volume by *exchange* minute (not wall clock).
        exch_minute_start = exch_ts.replace(second=0, microsecond=0)
        exch_minute_iso = exch_minute_start.isoformat()
        eff_vtt = parsed.get("vtt") if parsed.get("vtt") is not None else prev.get("vtt")
        eff_atp = parsed.get("atp") if parsed.get("atp") is not None else prev.get("atp")
        vtt_delta_vol, vtt_delta_complete = _compute_vtt_delta_volume(
            ik, exch_minute_start, parsed.get("vtt")
        )
        row = {
            "oi": eff_oi,
            "ltp": eff_ltp,
            "oi_change": oi_chg_tick,
            "vtt": eff_vtt,
            "atp": eff_atp,
            "ltt": exch_ts.isoformat(),
            "forming_minute_iso": exch_minute_iso,
            "forming_vol": vtt_delta_vol if vtt_delta_complete else None,
            "forming_vol_complete": bool(vtt_delta_complete),
            "bid_depth_qty": parsed.get("bid_depth_qty", prev.get("bid_depth_qty", 0)),
            "ask_depth_qty": parsed.get("ask_depth_qty", prev.get("ask_depth_qty", 0)),
            "depth_imbalance_ratio": parsed.get("depth_imbalance_ratio", prev.get("depth_imbalance_ratio", 1.0)),
            "tbq": parsed.get("tbq", prev.get("tbq", 0)),
            "tsq": parsed.get("tsq", prev.get("tsq", 0)),
            "pressure_ratio": parsed.get("pressure_ratio", prev.get("pressure_ratio", 1.0)),
            "ts_mono": now,
        }
        if row.get("oi") is None and row.get("ltp") is None:
            continue
        _OI_LTP_BY_KEY[ik] = row
        tick_vol = _accumulate_ltq_volume(ik, exch_minute_iso, int(parsed.get("ltq") or 0))
        eff_bar_vol = vtt_delta_vol if vtt_delta_complete else (tick_vol if tick_vol > 0 else None)
        bar_vol_src = (
            "ltp_vtt"
            if vtt_delta_complete
            else ("ltp_ltq" if tick_vol > 0 else "ltp_tick")
        )
        # Persist 1m on LTP alone — EQ/INDEX often have no OI; requiring both
        # previously dropped all cash/index bars (futures-only DB symptom).
        if eff_ltp is not None:
            _update_ws_1m_candle(
                ik,
                float(eff_ltp),
                _nullable_int(eff_oi),  # None for EQ/INDEX — never coerce to 0 gate
                now,
                exchange_ts=exch_ts,
                volume=eff_bar_vol,
                bid_depth_qty=int(row.get("bid_depth_qty") or 0) or None,
                ask_depth_qty=int(row.get("ask_depth_qty") or 0) or None,
                tbq=int(row.get("tbq") or 0) or None,
                tsq=int(row.get("tsq") or 0) or None,
                candle_source=bar_vol_src,
            )
        for i1 in parsed.get("i1_bars") or []:
            ts_raw = i1.get("timestamp")
            if not ts_raw:
                continue
            dt = _parse_i1_timestamp(ts_raw)
            if dt is None:
                continue
            minute_start = dt.replace(second=0, microsecond=0)
            minute_iso = minute_start.isoformat()
            # Store I1 alongside tick-built (does not overwrite tick OHLC).
            try:
                _builder().attach_i1(
                    ik,
                    minute_start,
                    open_=float(i1["open"]),
                    high=float(i1["high"]),
                    low=float(i1["low"]),
                    close=float(i1["close"]),
                    volume=int(i1["volume"]) if i1.get("volume") is not None else None,
                )
            except Exception:
                logger.debug("i1 attach failed %s", ik, exc_info=True)
            oi_val = _nullable_int(eff_oi if eff_oi is not None else prev.get("oi"))
            i1_vol = int(i1["volume"]) if i1.get("volume") is not None else None
            candle = {
                "open": i1["open"],
                "high": i1["high"],
                "low": i1["low"],
                "close": i1["close"],
                "oi_open": oi_val,
                "oi_high": oi_val,
                "oi_low": oi_val,
                "oi_close": oi_val,
                "volume": i1_vol,
                "bid_depth_qty": int(row.get("bid_depth_qty") or 0) or None,
                "ask_depth_qty": int(row.get("ask_depth_qty") or 0) or None,
                "tbq": int(row.get("tbq") or 0) or None,
                "tsq": int(row.get("tsq") or 0) or None,
                "candle_source": "i1",
            }
            # Seed from I1 when absent; when tick-built exists, attach exact exchange I1 volume.
            with _CANDLE_LOCK:
                existing = _WS_1M_STATE.get((ik, minute_iso))
                if existing and existing.get("candle_source") != "i1":
                    existing["i1_open"] = i1["open"]
                    existing["i1_high"] = i1["high"]
                    existing["i1_low"] = i1["low"]
                    existing["i1_close"] = i1["close"]
                    if i1_vol is not None:
                        existing["i1_volume"] = i1_vol
                        existing["volume"] = i1_vol
                        _submit_ws_1m(ik, minute_iso, existing)
                else:
                    _ws_state_put(ik, minute_iso, candle)
                    _submit_ws_1m(ik, minute_iso, candle)
        try:
            _submit_orderflow_latest(ik, {**row, "oi": eff_oi, "ltp": eff_ltp})
        except Exception:
            pass
        if eff_ltp is not None and parsed.get("ltt") is not None:
            frame_latencies.append((ik, max(0.0, (now_ist - exch_ts).total_seconds())))
        if eff_ltp is not None:
            try:
                from backend.services.rocket_ws_live import on_upstox_tick

                on_upstox_tick(
                    ik,
                    ltp=float(eff_ltp),
                    ltq=int(parsed.get("ltq") or 0),
                    best_bid=parsed.get("best_bid"),
                    best_ask=parsed.get("best_ask"),
                    now=now_ist,
                )
            except Exception as rocket_exc:
                logger.debug("upstox_market_feed: rocket tick skipped %s: %s", ik, rocket_exc)
            try:
                from backend.services.stock_option_ws_ltp import on_upstox_option_tick

                on_upstox_option_tick(ik, ltp=float(eff_ltp), now=now_ist)
            except Exception as so_exc:
                logger.debug("upstox_market_feed: stock_option tick skipped %s: %s", ik, so_exc)
            try:
                from backend.services.commodities_div.ws_ltp import on_upstox_commodities_div_tick

                on_upstox_commodities_div_tick(ik, ltp=float(eff_ltp), now=now_ist)
            except Exception as cd_exc:
                logger.debug("upstox_market_feed: commodities_div tick skipped %s: %s", ik, cd_exc)
            if kairos_ticks is not None:
                kairos_ticks.append((ik, float(eff_ltp), exch_ts))
            try:
                from backend.services.multi_leg_ws_ltp import on_upstox_multi_leg_tick

                on_upstox_multi_leg_tick(ik, ltp=float(eff_ltp), now=now_ist)
            except Exception as ml_exc:
                logger.debug("upstox_market_feed: multi_leg tick skipped %s: %s", ik, ml_exc)
            try:
                from backend.services.momentx.ws_ltp import on_upstox_momentx_tick

                on_upstox_momentx_tick(ik, ltp=float(eff_ltp), now=now_ist)
            except Exception as mx_exc:
                logger.debug("upstox_market_feed: momentx tick skipped %s: %s", ik, mx_exc)


def _decode_and_ingest(binary: bytes, gen: Optional[int] = None) -> None:
    if gen is not None and gen != _FEED_GEN:
        # Frame from a superseded feed thread — never let two feeds write the same bars.
        with _FEED_METRICS_LOCK:
            _FEED_METRICS["stale_generation_frames_dropped"] = int(_FEED_METRICS.get("stale_generation_frames_dropped") or 0) + 1
        return
    try:
        fr = feed_pb.FeedResponse()
        fr.ParseFromString(binary)
        d = MessageToDict(fr, preserving_proto_field_name=True)
        _ingest_feed_response_dict(d)
    except Exception as e:
        logger.debug("upstox_market_feed: decode skip: %s", e)


# Last authorize probe (for readiness / forensics).
_LAST_AUTHORIZE: Dict[str, Any] = {}
_AUTH_RECOVERY_ATTEMPTS = 0
_AUTH_RECOVERY_DAY: Optional[str] = None


def last_authorize_info() -> Dict[str, Any]:
    return dict(_LAST_AUTHORIZE)


def _token_last4(token: Optional[str]) -> str:
    t = str(token or "")
    return t[-4:] if len(t) >= 4 else ("****" if t else "none")


def _authorize_ws_url(access_token: str) -> Optional[str]:
    """Authorize Market Data Feed v3. Logs status+body; records token last4."""
    global _FEED_LAST_ERROR, _LAST_AUTHORIZE
    last4 = _token_last4(access_token)
    try:
        r = requests.get(
            "https://api.upstox.com/v3/feed/market-data-feed/authorize",
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {access_token}",
            },
            timeout=20,
        )
        body_text = (r.text or "")[:500]
        try:
            data = r.json() if r.content else {}
        except Exception:
            data = {}
        _LAST_AUTHORIZE = {
            "status_code": r.status_code,
            "body": body_text,
            "token_last4": last4,
            "ok": False,
            "at": datetime.now(IST).isoformat(),
        }
        if r.status_code in (401, 403):
            _FEED_LAST_ERROR = (
                f"authorize {r.status_code} — token may be expired/invalid "
                f"last4={last4} body={body_text[:200]}"
            )
            logger.warning(
                "upstox_market_feed: authorize %s last4=%s body=%s",
                r.status_code,
                last4,
                body_text[:300],
            )
            _LAST_AUTHORIZE["auth_error"] = True
            return None
        if r.status_code != 200 or (data.get("status") or "").lower() != "success":
            _FEED_LAST_ERROR = str(
                data.get("message") or data.get("error") or body_text
            )[:300]
            logger.warning(
                "upstox_market_feed: authorize failed status=%s last4=%s body=%s",
                r.status_code,
                last4,
                _FEED_LAST_ERROR,
            )
            return None
        inner = data.get("data") or {}
        uri = (
            inner.get("authorizedRedirectUri")
            or inner.get("authorized_redirect_uri")
            or inner.get("authorizedRedirectURL")
        )
        if not uri:
            _FEED_LAST_ERROR = "authorize: missing redirect URI"
            return None
        _FEED_LAST_ERROR = None
        _LAST_AUTHORIZE["ok"] = True
        logger.info(
            "upstox_market_feed: authorize ok status=%s last4=%s",
            r.status_code,
            last4,
        )
        return str(uri).strip()
    except Exception as e:
        _FEED_LAST_ERROR = str(e)
        _LAST_AUTHORIZE = {
            "status_code": None,
            "body": str(e)[:300],
            "token_last4": last4,
            "ok": False,
            "at": datetime.now(IST).isoformat(),
        }
        logger.warning("upstox_market_feed: authorize exception: %s", e)
        return None


def _recover_token_after_auth_failure(ux: Any) -> bool:
    """Bounded 401/403 recovery: reload storage + refresh_access_token; alert."""
    global _AUTH_RECOVERY_ATTEMPTS, _AUTH_RECOVERY_DAY
    from backend.services.open_low_high.config import OLH_WS_AUTH_MAX_ATTEMPTS

    day = datetime.now(IST).strftime("%Y-%m-%d")
    if _AUTH_RECOVERY_DAY != day:
        _AUTH_RECOVERY_DAY = day
        _AUTH_RECOVERY_ATTEMPTS = 0
    max_attempts = int(OLH_WS_AUTH_MAX_ATTEMPTS or 5)
    if _AUTH_RECOVERY_ATTEMPTS >= max_attempts:
        logger.warning(
            "upstox_market_feed: auth recovery attempt limit %s reached",
            max_attempts,
        )
        return False
    _AUTH_RECOVERY_ATTEMPTS += 1
    reason = _FEED_LAST_ERROR or "authorize 401/403"
    logger.warning(
        "upstox_market_feed: auth recovery attempt=%s/%s reason=%s",
        _AUTH_RECOVERY_ATTEMPTS,
        max_attempts,
        reason[:160],
    )
    try:
        from backend.services.open_low_high.alerts import send_olh_alert
        from backend.services.open_low_high.ohl_log import ohl_log

        ohl_log(
            "failed",
            action="ws_authorize_recovery",
            source="ws",
            detail=f"attempt={_AUTH_RECOVERY_ATTEMPTS} reason={reason[:120]}",
        )
        send_olh_alert(
            "WS authorize 401/403 recovery",
            f"attempt={_AUTH_RECOVERY_ATTEMPTS}/{max_attempts}\n{reason[:400]}",
            meta={
                "attempt": _AUTH_RECOVERY_ATTEMPTS,
                "token_last4": _token_last4(getattr(ux, "access_token", None)),
            },
        )
    except Exception:
        logger.debug("ws auth recovery alert failed", exc_info=True)

    reloaded = False
    try:
        reloaded = bool(ux.reload_token_from_storage())
    except Exception:
        reloaded = False
    refreshed = None
    try:
        refreshed = ux.refresh_access_token()
    except Exception:
        refreshed = None
    ok = bool(getattr(ux, "access_token", None)) and (reloaded or bool(refreshed))
    logger.info(
        "upstox_market_feed: auth recovery done reloaded=%s refreshed=%s last4=%s",
        reloaded,
        bool(refreshed),
        _token_last4(getattr(ux, "access_token", None)),
    )
    return ok


def _prioritize_subscribe_keys(combined: List[str]) -> List[str]:
    """Order subscribe keys so priority algos (Kairos) always land first in chunk 0,
    followed by NSE_INDEX, NSE_EQ, and FO/other.

    Upstox WS accepts ~100 keys/sub message (``_CHUNK``). Placing priority providers
    at index 0 guarantees their symbols subscribe first with zero starvation.
    """
    combined_set = set(combined)
    priority: List[str] = []
    for pname in _PRIORITY_PROVIDERS:
        for k in _PROVIDER_KEYS.get(pname, ()):
            if k in combined_set:
                priority.append(k)
    priority_set = set(priority)

    index: List[str] = []
    equity: List[str] = []
    other: List[str] = []
    for k in combined:
        if k in priority_set:
            continue
        u = (k or "").upper()
        if u.startswith("NSE_INDEX|") or u.startswith("NSE_INDEX:"):
            index.append(k)
        elif u.startswith("NSE_EQ|") or u.startswith("NSE_EQ:"):
            equity.append(k)
        else:
            other.append(k)
    # Priority providers (Kairos) first, then INDEX, EQ, FO/other — unique.
    return list(dict.fromkeys(priority + index + equity + other))


def _sub_message(method: str, keys: List[str]) -> Dict[str, Any]:
    data: Dict[str, Any] = {"instrumentKeys": keys}
    if method == "sub":
        data["mode"] = "full"
    return {"guid": str(uuid.uuid4()), "method": method, "data": data}


async def _subscribe_and_listen(
    ws_url: str,
    batches: List[List[str]],
    stop_event: Optional[threading.Event] = None,
    gen: Optional[int] = None,
) -> None:
    stop = stop_event or _STOP_EVENT
    ssl_context = ssl.create_default_context()
    async with websockets.connect(
        ws_url,
        ssl=ssl_context,
        max_size=16 * 1024 * 1024,
        ping_interval=20,
        ping_timeout=120,
    ) as ws:
        for bi, batch in enumerate(batches):
            if stop.is_set():
                return
            msg = _sub_message("sub", batch)
            guid = msg["guid"]
            index_in_batch = [
                k
                for k in batch
                if str(k).upper().startswith("NSE_INDEX|")
                or str(k).upper().startswith("NSE_INDEX:")
            ]
            logger.info(
                "upstox_market_feed: subscribe payload chunk=%s/%s n=%s mode=full "
                "guid=%s index_keys=%s sample=%s",
                bi + 1,
                len(batches),
                len(batch),
                guid,
                index_in_batch,
                batch[:3],
            )
            await ws.send(json.dumps(msg).encode("utf-8"))
            # Brief window for sub ack / early ticks (log non-binary text acks).
            try:
                ack_raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
                if isinstance(ack_raw, (bytes, bytearray)):
                    _decode_and_ingest(bytes(ack_raw), gen)
                    logger.info(
                        "upstox_market_feed: subscribe ack chunk=%s binary_len=%s "
                        "(ingested; likely feed not JSON ack)",
                        bi + 1,
                        len(ack_raw),
                    )
                else:
                    text = str(ack_raw)[:500]
                    logger.info(
                        "upstox_market_feed: subscribe ack chunk=%s text=%s",
                        bi + 1,
                        text,
                    )
            except asyncio.TimeoutError:
                logger.info(
                    "upstox_market_feed: subscribe ack chunk=%s none within 0.5s "
                    "(Upstox often silent on sub)",
                    bi + 1,
                )
            await asyncio.sleep(0.15)
        logger.info(
            "upstox_market_feed: subscribed %s chunks (mode=full, ~%s keys/chunk), listening",
            len(batches),
            _CHUNK,
        )
        with _FEED_CONN_LOCK:
            _FEED_CONN.clear()
            _FEED_CONN.update(
                {
                    "gen": gen,
                    "loop": asyncio.get_running_loop(),
                    "ws": ws,
                    "subscribed": {k for b in batches for k in b},
                }
            )
        try:
            while not stop.is_set():
                raw = await asyncio.wait_for(ws.recv(), timeout=180)
                if stop.is_set():
                    return
                if isinstance(raw, bytes):
                    _decode_and_ingest(raw, gen)
        finally:
            with _FEED_CONN_LOCK:
                if _FEED_CONN.get("ws") is ws:
                    _FEED_CONN.clear()


async def _run_connection_loop(
    batches: List[List[str]],
    stop_event: Optional[threading.Event] = None,
    gen: Optional[int] = None,
) -> None:
    stop = stop_event or _STOP_EVENT
    backoff = 2.0
    ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
    ux.reload_token_from_storage()
    if not ux.access_token:
        logger.warning("upstox_market_feed: no Upstox access token; feed disabled")
        return
    while not stop.is_set():
        token = ux.access_token
        if not token:
            logger.warning("upstox_market_feed: missing token, retry in 60s")
            await asyncio.sleep(60)
            ux.reload_token_from_storage()
            continue
        ws_url = _authorize_ws_url(token)
        if not ws_url:
            # 401/403 → bounded refresh + re-authorize (2026-11-25: authorize 401 all morning).
            auth = last_authorize_info()
            if auth.get("auth_error") or (
                isinstance(auth.get("status_code"), int)
                and int(auth["status_code"]) in (401, 403)
            ):
                await asyncio.get_event_loop().run_in_executor(
                    None, lambda: _recover_token_after_auth_failure(ux)
                )
            else:
                ux.reload_token_from_storage()
            await asyncio.sleep(min(backoff, 60.0))
            backoff = min(backoff * 1.5, 120.0)
            continue
        backoff = 2.0
        if stop.is_set() or (gen is not None and gen != _FEED_GEN):
            break
        # Reconnects subscribe the *current* universe (incremental changes included).
        cur = _CURRENT_SUBSCRIBE_ORDER.get(gen) if gen is not None else None
        if cur:
            batches = [cur[i : i + _CHUNK] for i in range(0, len(cur), _CHUNK)]
        try:
            logger.info(
                "upstox_market_feed: websocket connecting last4=%s gen=%s",
                _token_last4(token),
                gen,
            )
            try:
                from backend.services.rocket_ws_live import mark_feed_reconnect

                mark_feed_reconnect()
            except Exception:
                pass
            try:
                n_partial = mark_olh_1m_partial_on_reconnect()
                if n_partial:
                    logger.warning(
                        "upstox_market_feed: reconnect marked %s in-progress 1m PARTIAL",
                        n_partial,
                    )
            except Exception:
                logger.debug("olh reconnect PARTIAL mark skipped", exc_info=True)
            await _subscribe_and_listen(ws_url, batches, stop, gen)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("upstox_market_feed: stream ended: %s", e, exc_info=True)
        if stop.is_set():
            break
        await asyncio.sleep(min(backoff, 30.0))
        backoff = min(backoff * 1.5, 60.0)
        ux.reload_token_from_storage()


def _thread_main(
    batches: List[List[str]],
    stop_event: Optional[threading.Event] = None,
    gen: Optional[int] = None,
) -> None:
    try:
        asyncio.run(_run_connection_loop(batches, stop_event, gen))
    except Exception as e:
        logger.error("upstox_market_feed: thread fatal: %s", e, exc_info=True)


def _provider_key_set() -> set:
    out: set = set()
    for keys in _PROVIDER_KEYS.values():
        out.update(keys)
    return out


def _is_index_key(k: str) -> bool:
    u = str(k or "").upper()
    return u.startswith("NSE_INDEX|") or u.startswith("NSE_INDEX:")


def exclusive_ws_active() -> bool:
    return bool(_EXCLUSIVE_WS_ACTIVE)


def exclusive_subscribe_keys(full_combined: List[str]) -> List[str]:
    """Universe during the KAIROS exclusive window.

    Keep: selected KAIROS FUT keys, NSE_INDEX keys, and OLH provider keys
    (EQ/INDEX/FUT that OLH registered). Drop non-essential sidecar / base F&O
    keys so KAIROS is not competing with the full ~449-key universe.
    Essential consumers are not disconnected: their keys stay subscribed.
    """
    keep: set = set()
    for pname in ESSENTIAL_FEED_PROVIDERS:
        keep.update(_PROVIDER_KEYS.get(pname, ()))
    for k in full_combined:
        if _is_index_key(k):
            keep.add(k)
    return sorted(keep)


def _combined_subscribe_keys(base: List[str]) -> List[str]:
    full = sorted(set(base) | _provider_key_set())
    if _EXCLUSIVE_WS_ACTIVE:
        return exclusive_subscribe_keys(full)
    return full


def exclusive_ws_status() -> Dict[str, Any]:
    kairos_n = len(_PROVIDER_KEYS.get("kairos", ()))
    return {
        "active": bool(_EXCLUSIVE_WS_ACTIVE),
        "owner": _EXCLUSIVE_WS_OWNER,
        "kairos_keys": kairos_n,
        "universe_keys": len(_LAST_KEYS_SIG or ()),
        "full_universe_snapshot": len(_EXCLUSIVE_FULL_UNIVERSE or ()),
        "deferred_changes": int(_EXCLUSIVE_DEFERRED_CHANGES),
        "essential_providers": list(ESSENTIAL_FEED_PROVIDERS),
        "kairos_key_target": 20,
    }


def begin_exclusive_ws_window(*, owner: str = "kairos_exclusive_window") -> Dict[str, Any]:
    """Shrink the shared subscribe set without restarting a live socket when possible."""
    global _EXCLUSIVE_WS_ACTIVE, _EXCLUSIVE_WS_OWNER, _EXCLUSIVE_FULL_UNIVERSE, _EXCLUSIVE_DEFERRED_CHANGES

    full = sorted(set(_BASE_KEYS_SIG or ()) | _provider_key_set())
    if not _EXCLUSIVE_WS_ACTIVE:
        _EXCLUSIVE_FULL_UNIVERSE = tuple(_LAST_KEYS_SIG or tuple(full))
        _EXCLUSIVE_DEFERRED_CHANGES = 0
    _EXCLUSIVE_WS_ACTIVE = True
    _EXCLUSIVE_WS_OWNER = (owner or "kairos_exclusive_window").strip()
    combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
    restarts_before = int((_FEED_METRICS.get("full_restarts") or 0))
    if combined:
        _apply_feed_keys(combined, caller=_EXCLUSIVE_WS_OWNER)
    restarts_after = int((_FEED_METRICS.get("full_restarts") or 0))
    logger.info(
        "upstox_market_feed: exclusive WS window owner=%s universe=%s (full snapshot=%s) restarts_delta=%s",
        _EXCLUSIVE_WS_OWNER,
        len(combined),
        len(_EXCLUSIVE_FULL_UNIVERSE or ()),
        restarts_after - restarts_before,
    )
    return {
        "ok": True,
        "owner": _EXCLUSIVE_WS_OWNER,
        "universe_keys": len(combined),
        "full_snapshot": len(_EXCLUSIVE_FULL_UNIVERSE or ()),
        "restarted": restarts_after > restarts_before,
        "kairos_keys": len(_PROVIDER_KEYS.get("kairos", ())),
    }


def end_exclusive_ws_window(*, apply: bool = True) -> Dict[str, Any]:
    """Restore the pre-window universe via incremental sub/unsub when the socket is live."""
    global _EXCLUSIVE_WS_ACTIVE, _EXCLUSIVE_WS_OWNER, _EXCLUSIVE_FULL_UNIVERSE

    was = bool(_EXCLUSIVE_WS_ACTIVE)
    snapshot = list(_EXCLUSIVE_FULL_UNIVERSE or ())
    _EXCLUSIVE_WS_ACTIVE = False
    _EXCLUSIVE_WS_OWNER = None
    _EXCLUSIVE_FULL_UNIVERSE = None
    combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
    # Prefer the live full merge; snapshot is a floor so we never restore fewer keys
    # than were present at window start if providers have not changed.
    if snapshot:
        combined = sorted(set(combined) | set(snapshot) | _provider_key_set() | set(_BASE_KEYS_SIG or ()))
        if not _EXCLUSIVE_WS_ACTIVE:
            # Recompute without exclusive filter (flag already cleared).
            combined = sorted(set(_BASE_KEYS_SIG or ()) | _provider_key_set() | set(snapshot))
    restarts_before = int((_FEED_METRICS.get("full_restarts") or 0))
    if apply and combined:
        _start_feed_thread(combined)
    restarts_after = int((_FEED_METRICS.get("full_restarts") or 0))
    logger.info(
        "upstox_market_feed: exclusive WS window ended was=%s restored=%s restarts_delta=%s",
        was,
        len(combined),
        restarts_after - restarts_before,
    )
    return {
        "ok": True,
        "was_active": was,
        "universe_keys": len(combined),
        "restarted": restarts_after > restarts_before,
    }


def _apply_feed_keys(combined: List[str], *, caller: Optional[str] = None) -> None:
    """Single owner path for applying a subscribe set. Non-owners defer during exclusive window."""
    global _EXCLUSIVE_DEFERRED_CHANGES

    if _EXCLUSIVE_WS_ACTIVE:
        owner = _EXCLUSIVE_WS_OWNER or "kairos_exclusive_window"
        caller_n = (caller or "").strip()
        essential = caller_n in ESSENTIAL_FEED_PROVIDERS or caller_n == owner or caller_n == "kairos"
        dead = _FEED_THREAD is None or not _FEED_THREAD.is_alive()
        if not essential and not dead:
            _EXCLUSIVE_DEFERRED_CHANGES += 1
            logger.info(
                "upstox_market_feed: exclusive window deferred subscribe change caller=%s owner=%s",
                caller_n or "unknown",
                owner,
            )
            return
        combined = exclusive_subscribe_keys(
            sorted(set(combined) | set(_BASE_KEYS_SIG or ()) | _provider_key_set())
        )
    _start_feed_thread(combined)


# gen -> current ordered subscribe list (updated by incremental sub/unsub).
_CURRENT_SUBSCRIBE_ORDER: Dict[int, List[str]] = {}


def _try_incremental_resubscribe(combined: List[str], *, timeout_sec: float = 5.0) -> bool:
    """Apply a universe change on the live socket (sub/unsub) instead of restarting the feed.

    A full restart reconnects every key and marks every in-progress 1m bar PARTIAL
    (2026-12-16: KAIROS slot replenishment restarted the shared feed at 09:18:31).
    Returns False when there is no healthy live connection to reuse.
    """
    if threading.current_thread() is _FEED_THREAD:
        return False  # cannot block on our own event loop
    with _FEED_CONN_LOCK:
        conn = dict(_FEED_CONN)
    if not conn or conn.get("gen") != _FEED_GEN:
        return False
    if _FEED_THREAD is None or not _FEED_THREAD.is_alive():
        return False
    loop = conn.get("loop")
    ws = conn.get("ws")
    if loop is None or ws is None or loop.is_closed():
        return False
    cur = set(conn.get("subscribed") or ())
    target = set(combined)
    ordered = _prioritize_subscribe_keys(list(combined))
    added = [k for k in ordered if k not in cur]
    removed = sorted(cur - target)
    if not added and not removed:
        _CURRENT_SUBSCRIBE_ORDER[_FEED_GEN] = ordered
        return True
    msgs: List[Dict[str, Any]] = []
    for i in range(0, len(removed), _CHUNK):
        msgs.append(_sub_message("unsub", removed[i : i + _CHUNK]))
    for i in range(0, len(added), _CHUNK):
        msgs.append(_sub_message("sub", added[i : i + _CHUNK]))

    async def _send_all() -> None:
        for m in msgs:
            await ws.send(json.dumps(m).encode("utf-8"))

    try:
        fut = asyncio.run_coroutine_threadsafe(_send_all(), loop)
        fut.result(timeout=timeout_sec)
    except Exception as exc:
        logger.warning("upstox_market_feed: incremental resubscribe failed (%s) — full restart", exc)
        return False
    with _FEED_CONN_LOCK:
        if _FEED_CONN.get("ws") is ws:
            _FEED_CONN["subscribed"] = target
    _CURRENT_SUBSCRIBE_ORDER[_FEED_GEN] = ordered
    with _FEED_METRICS_LOCK:
        _FEED_METRICS["incremental_resubscribes"] = int(_FEED_METRICS.get("incremental_resubscribes") or 0) + 1
    logger.info(
        "upstox_market_feed: incremental resubscribe gen=%s added=%s removed=%s total=%s (no reconnect)",
        _FEED_GEN,
        len(added),
        len(removed),
        len(target),
    )
    return True


def _start_feed_thread(combined: List[str]) -> None:
    """Apply ``combined`` to the shared feed: incremental sub/unsub when live, else (re)start."""
    global _FEED_THREAD, _LAST_KEYS_SIG, _STOP_EVENT, _FEED_GEN, _FEED_THREAD_STOP

    if _EXCLUSIVE_WS_ACTIVE:
        combined = exclusive_subscribe_keys(
            sorted(set(combined) | set(_BASE_KEYS_SIG or ()) | _provider_key_set())
        )
    sig = tuple(combined)
    if _FEED_THREAD is not None and _FEED_THREAD.is_alive() and sig == _LAST_KEYS_SIG:
        return
    if _FEED_THREAD is not None and _FEED_THREAD.is_alive() and _try_incremental_resubscribe(list(combined)):
        _LAST_KEYS_SIG = sig
        return

    # Stop the old thread via ITS OWN event (rebinding a shared global left old threads
    # running forever when join timed out) and fence its frames by generation.
    old_thread = _FEED_THREAD
    old_stop = _FEED_THREAD_STOP or _STOP_EVENT
    old_stop.set()
    _FEED_GEN += 1
    gen = _FEED_GEN
    with _FEED_CONN_LOCK:
        _FEED_CONN.clear()
    if old_thread is not None and old_thread is not threading.current_thread():
        old_thread.join(timeout=3.0)
        if old_thread.is_alive():
            with _FEED_METRICS_LOCK:
                _FEED_METRICS["old_thread_join_timeouts"] = int(_FEED_METRICS.get("old_thread_join_timeouts") or 0) + 1
            logger.warning(
                "upstox_market_feed: previous feed thread still alive after stop (gen<%s); "
                "its frames are dropped by generation fence",
                gen,
            )

    stop = threading.Event()
    _STOP_EVENT = stop
    _FEED_THREAD_STOP = stop
    _LAST_KEYS_SIG = sig
    ordered = _prioritize_subscribe_keys(list(combined))
    _CURRENT_SUBSCRIBE_ORDER.clear()
    _CURRENT_SUBSCRIBE_ORDER[gen] = ordered
    batches = [ordered[i : i + _CHUNK] for i in range(0, len(ordered), _CHUNK)]
    _FEED_THREAD = threading.Thread(
        target=_thread_main,
        args=(batches, stop, gen),
        name="upstox-market-feed-v3",
        daemon=True,
    )
    _FEED_THREAD.start()
    with _FEED_METRICS_LOCK:
        _FEED_METRICS["full_restarts"] = int(_FEED_METRICS.get("full_restarts") or 0) + 1
    logger.info(
        "upstox_market_feed: started WebSocket feed gen=%s for %s instruments in %s chunks "
        "(providers=%s)",
        gen,
        len(combined),
        len(batches),
        {n: len(k) for n, k in _PROVIDER_KEYS.items()},
    )


def is_priority_ws_locked(*, caller_provider: Optional[str] = None) -> bool:
    """True when a priority algo (e.g. Kairos) holds an uninterrupted WS window."""
    if not _PRIORITY_LOCK_PROVIDER:
        return False
    if time.monotonic() >= _PRIORITY_LOCK_UNTIL_MONO:
        return False
    if caller_provider and caller_provider == _PRIORITY_LOCK_PROVIDER:
        return False
    return _FEED_THREAD is not None and _FEED_THREAD.is_alive()


def release_priority_ws_lock(name: str) -> None:
    """Release priority uninterrupted-WS hold and flush any queued non-priority keys."""
    global _PRIORITY_LOCK_PROVIDER, _PRIORITY_LOCK_UNTIL_MONO
    pname = (name or "").strip()
    if _PRIORITY_LOCK_PROVIDER and (not pname or _PRIORITY_LOCK_PROVIDER == pname):
        _PRIORITY_LOCK_PROVIDER = None
        _PRIORITY_LOCK_UNTIL_MONO = 0.0
        combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
        if combined and (_LAST_KEYS_SIG != tuple(combined) or _FEED_THREAD is None or not _FEED_THREAD.is_alive()):
            _apply_feed_keys(combined, caller=pname or "priority_unlock")


def set_priority_feed_provider_keys(
    name: str,
    instrument_keys: List[str],
    *,
    lock_sec: float = 0.0,
) -> Dict[str, Any]:
    """Register a top-priority WS provider (e.g. Kairos) at the head of chunk 0.

    When ``lock_sec > 0``, prevents non-priority algos from restarting/churning the
    WS thread during the priority window while still keeping Kairos updates immediate.
    """
    global _PROVIDER_KEYS, _PRIORITY_PROVIDERS, _PRIORITY_LOCK_PROVIDER, _PRIORITY_LOCK_UNTIL_MONO

    pname = (name or "").strip()
    if not pname:
        return {"ok": False, "reason": "empty provider name"}
    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return {"ok": False, "reason": "ws disabled"}

    if pname not in _PRIORITY_PROVIDERS:
        _PRIORITY_PROVIDERS = (pname,) + _PRIORITY_PROVIDERS

    keys = tuple(
        sorted(
            {
                _normalize_ik(k)
                for k in (instrument_keys or [])
                if (k or "").strip()
            }
        )
    )
    if keys:
        _PROVIDER_KEYS[pname] = keys
    else:
        _PROVIDER_KEYS.pop(pname, None)

    if lock_sec > 0 and keys:
        _PRIORITY_LOCK_PROVIDER = pname
        _PRIORITY_LOCK_UNTIL_MONO = time.monotonic() + float(lock_sec)
    elif not keys and _PRIORITY_LOCK_PROVIDER == pname:
        _PRIORITY_LOCK_PROVIDER = None
        _PRIORITY_LOCK_UNTIL_MONO = 0.0

    combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
    if not combined:
        return {"ok": True, "provider": pname, "keys": 0, "priority_lock": False}

    _apply_feed_keys(combined, caller=pname)
    logger.info(
        "upstox_market_feed: priority provider %s armed keys=%s total=%s lock_sec=%s exclusive=%s",
        pname,
        len(keys),
        len(_LAST_KEYS_SIG or combined),
        round(lock_sec, 1),
        bool(_EXCLUSIVE_WS_ACTIVE),
    )
    return {
        "ok": True,
        "provider": pname,
        "keys": len(keys),
        "total_subscribed": len(_LAST_KEYS_SIG or combined),
        "priority_lock": bool(lock_sec > 0 and keys),
        "exclusive_window": bool(_EXCLUSIVE_WS_ACTIVE),
        "kairos_keys": len(keys),
    }


def set_feed_provider_keys(name: str, instrument_keys: List[str]) -> None:
    """
    Register or replace a named sidecar subscribe set merged into the shared WS.

    Empty ``instrument_keys`` removes the provider (unsubscribe on next rebuild).
    Survives replace-mode ``ensure_market_feed_running`` from Rocket / market_data.
    """
    global _PROVIDER_KEYS

    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return
    pname = (name or "").strip()
    if not pname:
        return

    keys = tuple(
        sorted(
            {
                _normalize_ik(k)
                for k in (instrument_keys or [])
                if (k or "").strip()
            }
        )
    )
    prev = _PROVIDER_KEYS.get(pname)
    if prev == keys:
        # Provider unchanged — still recover a dead thread if we have any universe.
        combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
        if combined and (_FEED_THREAD is None or not _FEED_THREAD.is_alive()):
            _apply_feed_keys(combined, caller=pname)
        return

    if keys:
        _PROVIDER_KEYS[pname] = keys
    else:
        _PROVIDER_KEYS.pop(pname, None)

    combined = _combined_subscribe_keys(list(_BASE_KEYS_SIG or ()))
    if not combined:
        # Nothing left to stream; leave any running thread (base may return later).
        logger.info("upstox_market_feed: provider %s cleared; no keys to subscribe", pname)
        return
    if is_priority_ws_locked(caller_provider=pname):
        logger.info(
            "upstox_market_feed: deferring WS restart for provider %s while priority=%s holds lock",
            pname,
            _PRIORITY_LOCK_PROVIDER,
        )
        return
    _apply_feed_keys(combined, caller=pname)


def ensure_market_feed_running(
    instrument_keys: List[str],
    *,
    union: bool = False,
) -> None:
    """
    Start or restart background WebSocket if instrument universe changed.
    No-op when UPSTOX_MARKET_FEED_ENABLED is false or list empty.

    union=True merges ``instrument_keys`` into the live *base* set without dropping
    existing base keys. Replace (union=False) is unchanged for callers that pass
    a full universe.

    Named providers (``set_feed_provider_keys``) are always re-merged so sidecar
    consumers are not wiped by replace-mode callers.
    """
    global _BASE_KEYS_SIG

    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return
    keys = [_normalize_ik(k) for k in instrument_keys if (k or "").strip()]
    if not keys:
        return

    if union and _BASE_KEYS_SIG:
        base = sorted(set(_BASE_KEYS_SIG) | set(keys))
    elif union and _LAST_KEYS_SIG and not _BASE_KEYS_SIG:
        # First union after process start when only providers may have set keys:
        # keep prior subscribed non-provider keys if any were recorded as last sig.
        prior = set(_LAST_KEYS_SIG) - _provider_key_set()
        base = sorted(prior | set(keys))
    else:
        base = sorted(set(keys))

    _BASE_KEYS_SIG = tuple(base)
    combined = _combined_subscribe_keys(base)
    if is_priority_ws_locked():
        logger.info(
            "upstox_market_feed: deferring base WS restart while priority=%s holds lock",
            _PRIORITY_LOCK_PROVIDER,
        )
        return
    _apply_feed_keys(combined, caller="base_universe")


def get_ws_1m_candles_in_memory(instrument_key: str, session_date=None) -> List[Dict[str, Any]]:
    """Return 1m candles built in memory for ``instrument_key`` on ``session_date``."""
    ik = _normalize_ik(instrument_key)
    if not ik:
        return []
    by_min: Dict[datetime, Dict[str, Any]] = {}
    try:
        # Read-only snapshot: readers never close, emit or persist bars (2026-12-16 storm).
        for row in _builder().snapshot_for(ik, session_date):
            row["source"] = "ws_mem"
            by_min[row["timestamp"]] = row
    except Exception:
        logger.debug("get_ws_1m_candles_in_memory failed %s", ik, exc_info=True)
    # Overlay exact exchange I1 bar volumes captured in _WS_1M_STATE.
    try:
        with _CANDLE_LOCK:
            items = [((ik, m), _WS_1M_STATE.get((ik, m))) for m in list(_WS_1M_KEYS_BY_IK.get(ik) or ())]
        for (k_ik, min_iso), st in items:
            if st is None:
                continue
            dt = _parse_i1_timestamp(min_iso)
            if dt is None:
                continue
            ms_ist = dt.replace(second=0, microsecond=0)
            if session_date is not None and ms_ist.date() != session_date:
                continue
            i1_vol = st.get("i1_volume") if st.get("i1_volume") is not None else st.get("volume")
            if ms_ist in by_min:
                if st.get("candle_source") == "i1" or st.get("i1_volume") is not None:
                    by_min[ms_ist]["volume"] = i1_vol
                    by_min[ms_ist]["source"] = "ws_i1"
            elif st.get("open") and st.get("close"):
                by_min[ms_ist] = {
                    "timestamp": ms_ist,
                    "open": float(st["open"]),
                    "high": float(st["high"]),
                    "low": float(st["low"]),
                    "close": float(st["close"]),
                    "volume": i1_vol,
                    "state": "closed" if st.get("candle_source") == "i1" else "open",
                    "source": "ws_i1" if st.get("candle_source") == "i1" else "ws_state",
                }
    except Exception:
        logger.debug("get_ws_1m_candles_in_memory overlay failed %s", ik, exc_info=True)
    return [by_min[k] for k in sorted(by_min.keys())]


def get_ws_live_snapshot(instrument_key: str) -> Optional[Dict[str, Any]]:
    """Return live LTP, exchange ATP (VWAP), cumulative VTT, and forming 1m volume if fresh."""
    row = get_ws_feed_row(instrument_key)
    if not row:
        return None
    return {
        "ltp": float(row["ltp"]) if row.get("ltp") is not None else None,
        "atp": float(row["atp"]) if row.get("atp") is not None else None,
        "vtt": int(row["vtt"]) if row.get("vtt") is not None else None,
        "ltt": row.get("ltt"),
        "forming_minute_iso": row.get("forming_minute_iso"),
        "forming_vol": int(row["forming_vol"]) if row.get("forming_vol") is not None else None,
        "forming_vol_complete": bool(row.get("forming_vol_complete")),
        "age_sec": row.get("age_sec"),
    }


def get_ws_feed_row(instrument_key: str) -> Optional[Dict[str, Any]]:
    """Latest full WS row (OI/LTP/depth/tbq/tsq) if fresh."""
    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return None
    ik = _normalize_ik(instrument_key)
    with _CACHE_LOCK:
        row = _OI_LTP_BY_KEY.get(ik)
        if not row:
            return None
        ts = float(row.get("ts_mono") or 0)
        age = time.monotonic() - ts
        if age > _stale_after_sec():
            return None
        return dict(row, age_sec=round(age, 2))


def get_ws_quote_for_instrument(instrument_key: str) -> Optional[Dict[str, Any]]:
    """
    Latest OI/LTP from WebSocket cache if fresh (<= ~2 min).
    Returns dict: oi, ltp, age_sec — or None if unavailable/stale/disabled.
    """
    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return None
    ik = _normalize_ik(instrument_key)
    with _CACHE_LOCK:
        row = _OI_LTP_BY_KEY.get(ik)
        if not row:
            return None
        ts = float(row.get("ts_mono") or 0)
        age = time.monotonic() - ts
        if age > _stale_after_sec():
            return None
        oi = row.get("oi")
        ltp = row.get("ltp")
        if oi is None and ltp is None:
            return None
        return {
            "oi": oi,
            "ltp": ltp,
            "oi_change": row.get("oi_change", 0),
            "age_sec": round(age, 2),
        }


def feed_status() -> Dict[str, Any]:
    """Diagnostics for /scan or logs."""
    with _CACHE_LOCK:
        n = len(_OI_LTP_BY_KEY)
    alive = _FEED_THREAD is not None and _FEED_THREAD.is_alive()
    # Upstox Market Data Feed V3: 2 concurrent WS connections per *user*
    # (5 with Upstox Plus). This process keeps a single feed thread.
    return {
        "enabled": getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True),
        "stale_after_sec": _stale_after_sec(),
        "thread_alive": alive,
        "cached_instruments": n,
        "last_error": _FEED_LAST_ERROR,
        "last_authorize": last_authorize_info(),
        "universe_keys": len(_LAST_KEYS_SIG or ()),
        "base_keys": len(_BASE_KEYS_SIG or ()),
        "provider_keys": {n: len(k) for n, k in _PROVIDER_KEYS.items()},
        "priority_providers": list(_PRIORITY_PROVIDERS),
        "priority_lock_provider": _PRIORITY_LOCK_PROVIDER if is_priority_ws_locked() else None,
        "exclusive_ws": exclusive_ws_status(),
        "concurrent_feed_threads": _feed_threads_alive(),
        "write_path": _safe_write_path_metrics(),
        "upstox_ws_connection_limit_per_user": 2,
        "upstox_ws_connection_limit_plus": 5,
        "note": "WS + REST share one Upstox user; limits are per-user not per-app",
    }


def try_oiquote_from_feed_for_gate(stock: str, fut_instrument_key: str):
    """
    Build ``OIQuote`` from WebSocket cache + one REST quote for prev-close / net_change.
    Used when heatmap row is missing or REST OI is zero. Returns None if feed disabled or stale.
    """
    import time as time_mod

    from backend.services.oi_integration import OIQuote

    if not getattr(settings, "UPSTOX_MARKET_FEED_ENABLED", True):
        return None
    if not fut_instrument_key or not str(fut_instrument_key).strip():
        return None
    ik = _normalize_ik(fut_instrument_key)
    wsq = get_ws_quote_for_instrument(ik)
    if not wsq:
        return None
    oi = wsq.get("oi")
    if oi is None or int(oi) <= 0:
        return None
    oi = int(oi)
    oi_chg = int(wsq.get("oi_change") or 0)
    ltp = float(wsq.get("ltp") or 0.0)
    try:
        ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
        ux.reload_token_from_storage()
        q = ux.get_market_quote_by_key(ik) or {}
        if ltp <= 1e-9:
            ltp = float(q.get("last_price") or 0.0)
        net_chg = float(q.get("net_change") or 0)
        ohlc = q.get("ohlc") if isinstance(q.get("ohlc"), dict) else {}
        open_ = float(ohlc.get("open") or 0)
        if abs(net_chg) > 1e-9:
            prev = ltp - net_chg
        elif open_ > 1e-9:
            prev = open_
        else:
            prev = float(ohlc.get("close") or q.get("close_price") or 0)
        prev_oi = max(0, oi - oi_chg)
        return OIQuote(
            symbol=(stock or "").strip().upper(),
            oi=oi,
            change_in_oi=oi_chg,
            last_price=ltp,
            prev_close=float(prev),
            prev_oi=int(prev_oi),
            fetched_at=time_mod.time(),
        )
    except Exception as e:
        logger.debug("upstox_market_feed: OIQuote from feed failed %s: %s", ik, e)
        return None
