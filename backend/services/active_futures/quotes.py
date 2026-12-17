"""Batch Upstox quotes for current-month stock futures (server-side credentials)."""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional, Tuple

from backend.services.upstox_service import upstox_service

logger = logging.getLogger(__name__)

_CHUNK = 80
_CHUNK_PAUSE_SEC = 0.25


def _open_and_ltp(snap: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
    ohlc = snap.get("ohlc") if isinstance(snap.get("ohlc"), dict) else {}
    try:
        op = float(ohlc.get("open") or snap.get("open") or 0)
    except (TypeError, ValueError):
        op = 0.0
    ltp = None
    try:
        lp = snap.get("last_price")
        if lp is not None and float(lp) > 0:
            ltp = float(lp)
    except (TypeError, ValueError):
        ltp = None
    if ltp is None:
        try:
            cl = float(ohlc.get("close") or 0)
            if cl > 0:
                ltp = cl
        except (TypeError, ValueError):
            pass
    open_px = op if op > 0 else None
    return open_px, ltp


def fetch_futures_quotes(instrument_keys: List[str]) -> Dict[str, Dict[str, Any]]:
    """
    Batch quotes keyed by requested instrument_key.
    Each value: {open, ltp}. Missing / zero open keys are omitted.
    """
    keys = [k for k in instrument_keys if k]
    if not keys:
        return {}
    ux = upstox_service
    if ux and not getattr(ux, "access_token", None):
        try:
            ux.reload_token_from_storage()
        except Exception:
            logger.debug("active_futures token reload skipped", exc_info=True)
    if not ux:
        raise RuntimeError("Upstox service unavailable")

    out: Dict[str, Dict[str, Any]] = {}
    errors = 0
    for i in range(0, len(keys), _CHUNK):
        chunk = keys[i : i + _CHUNK]
        try:
            snaps = ux.get_market_quote_snapshots_batch(
                chunk, max_per_request=_CHUNK, request_timeout=20, max_retries=2
            ) or {}
        except Exception:
            logger.exception("active_futures quote chunk failed (%s keys)", len(chunk))
            errors += 1
            snaps = {}
        for ik in chunk:
            snap = None
            try:
                snap = ux.snapshot_for_requested_key(snaps, ik)
            except Exception:
                snap = snaps.get(ik) if isinstance(snaps, dict) else None
            if not isinstance(snap, dict):
                continue
            open_px, ltp = _open_and_ltp(snap)
            if open_px is None or ltp is None:
                continue
            out[ik] = {"open": open_px, "ltp": ltp}
        if i + _CHUNK < len(keys):
            time.sleep(_CHUNK_PAUSE_SEC)

    if not out and errors:
        raise RuntimeError("Upstox batch quotes failed")
    return out
