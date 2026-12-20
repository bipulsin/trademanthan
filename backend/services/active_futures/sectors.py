"""Sector heatmap: each sectoral index's % change vs that index's day open.

Sector list = distinct ``sector_instrument_key`` (fallback ``sector_index``) of the
current-month stock futures in arbitrage_master — the same indices behind the
page's Sector column. Index futures underlyings (NIFTY, BANKNIFTY, …) are excluded.

Cadence: one batch Upstox quote per NSE-aligned 15m bucket (09:15, 09:30, … 15:30),
run after the gainers/losers snapshot is published. Prior-session views (before
09:00 IST, weekends, holidays) use that session's completed daily index candle,
fetched once and kept in the persisted snapshot.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime, time as dt_time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from sqlalchemy import text

from backend.services.active_futures.compute import floor_15m_ist, pct_change_from_open

logger = logging.getLogger(__name__)

SESSION_OPEN = dt_time(9, 15)
SESSION_CLOSE = dt_time(15, 30)
BUCKET_PRIOR = "session"
BUCKET_PRE_OPEN = "pre-open"
# Retry an incomplete heatmap at most this often (rate-limit friendly).
RETRY_SEC = 300
_ENTRIES_TTL_SEC = 3600
_CANDLE_PAUSE_SEC = 0.1

SECTOR_INDEX_NAMES: Dict[str, str] = {
    "NSE_INDEX|Nifty Auto": "Auto",
    "NSE_INDEX|Nifty Bank": "Bank",
    "NSE_INDEX|Nifty Chemicals": "Chemicals",
    "NSE_INDEX|NIFTY CONSR DURBL": "Consumer Durables",
    "NSE_INDEX|Nifty Energy": "Energy",
    "NSE_INDEX|Nifty Fin Service": "Financial Services",
    "NSE_INDEX|Nifty FMCG": "FMCG",
    "NSE_INDEX|NIFTY HEALTHCARE": "Healthcare",
    "NSE_INDEX|Nifty Infra": "Infra",
    "NSE_INDEX|Nifty IT": "IT",
    "NSE_INDEX|Nifty Media": "Media",
    "NSE_INDEX|Nifty Metal": "Metal",
    "NSE_INDEX|Nifty MS IT Telcm": "Telecom",
    "NSE_INDEX|NIFTY OIL AND GAS": "Oil & Gas",
    "NSE_INDEX|Nifty Pharma": "Pharma",
    "NSE_INDEX|Nifty PSU Bank": "PSU Bank",
    "NSE_INDEX|Nifty Pvt Bank": "Private Bank",
    "NSE_INDEX|Nifty Realty": "Realty",
    "NSE_INDEX|Nifty Serv Sector": "Services",
    "NSE_INDEX|Nifty Trans Logis": "Logistics",
}

# Legacy sector_index spellings → Upstox instrument keys.
_KEY_ALIASES: Dict[str, str] = {
    "NSE_INDEX|Nifty Financial Services": "NSE_INDEX|Nifty Fin Service",
    "NSE_INDEX|Nifty Private Bank": "NSE_INDEX|Nifty Pvt Bank",
    "NSE_INDEX|Nifty Consumer Durables": "NSE_INDEX|NIFTY CONSR DURBL",
    "NSE_INDEX|Nifty Logistics": "NSE_INDEX|Nifty Trans Logis",
    "NSE_INDEX|Nifty Services": "NSE_INDEX|Nifty Serv Sector",
    "NSE_INDEX|Nifty Telecom": "NSE_INDEX|Nifty MS IT Telcm",
}

_SYMBOL_KEYS_EMPTY_TTL_SEC = 60

_entries_cache: Dict[str, Any] = {"at": 0.0, "entries": []}
_symbol_keys_cache: Dict[str, Any] = {"at": 0.0, "map": None}
_fill_lock = threading.Lock()


def canonical_index_key(raw: Any) -> str:
    key = str(raw or "").strip()
    return _KEY_ALIASES.get(key, key)


def index_display_name(key: str) -> str:
    """Readable full index name, e.g. ``Nifty Telecom`` for ``NSE_INDEX|Nifty MS IT Telcm``."""
    key = canonical_index_key(key)
    if key in SECTOR_INDEX_NAMES:
        return f"Nifty {SECTOR_INDEX_NAMES[key]}"
    return str(key or "").split("|", 1)[-1].strip()


def clean_sector_name(key: str) -> str:
    """Short heatmap label, e.g. ``NSE_INDEX|Nifty PSU Bank`` → ``PSU Bank``."""
    key = canonical_index_key(key)
    if key in SECTOR_INDEX_NAMES:
        return SECTOR_INDEX_NAMES[key]
    name = index_display_name(key)
    low = name.lower()
    if low.startswith("nifty "):
        name = name[6:].strip()
    return name or key


def sector_index_entries(pairs: Iterable[Tuple[Any, Any]]) -> List[Dict[str, str]]:
    """Dedupe (stock, sector index key) pairs into heatmap entries (index futures excluded)."""
    from backend.services.arbitrage_universe import INDEX_FUT_UNDERLYINGS

    seen: Dict[str, Dict[str, str]] = {}
    for stock, raw_key in pairs:
        sym = str(stock or "").strip().upper()
        if not sym or sym in INDEX_FUT_UNDERLYINGS:
            continue
        key = canonical_index_key(raw_key)
        if not key.upper().startswith("NSE_INDEX|") or key in seen:
            continue
        seen[key] = {
            "key": key,
            "name": clean_sector_name(key),
            "index_name": index_display_name(key),
        }
    return sorted(seen.values(), key=lambda e: e["name"].lower())


def _query_sector_pairs() -> List[Tuple[Any, Any]]:
    from backend.database import SessionLocal

    if SessionLocal is None:
        return []
    queries = (
        """
        SELECT stock,
               COALESCE(NULLIF(TRIM(sector_instrument_key), ''), NULLIF(TRIM(sector_index), ''))
        FROM arbitrage_master
        WHERE currmth_future_instrument_key IS NOT NULL
          AND TRIM(currmth_future_instrument_key) <> ''
        """,
        # Older schemas without sector_instrument_key
        """
        SELECT stock, NULLIF(TRIM(sector_index), '')
        FROM arbitrage_master
        WHERE currmth_future_instrument_key IS NOT NULL
          AND TRIM(currmth_future_instrument_key) <> ''
        """,
    )
    last_exc: Optional[Exception] = None
    for sql in queries:
        db = SessionLocal()
        try:
            return [(r[0], r[1]) for r in db.execute(text(sql)).fetchall()]
        except Exception as exc:
            last_exc = exc
            db.rollback()
        finally:
            db.close()
    if last_exc:
        raise last_exc
    return []


def load_sector_index_entries(*, force: bool = False) -> List[Dict[str, str]]:
    now = time.monotonic()
    cached = _entries_cache.get("entries") or []
    if cached and not force and now - float(_entries_cache.get("at") or 0) < _ENTRIES_TTL_SEC:
        return list(cached)
    entries = sector_index_entries(_query_sector_pairs())
    if entries:
        _entries_cache["entries"] = entries
        _entries_cache["at"] = now
    return entries or list(cached)


def symbol_sector_keys(pairs: Iterable[Tuple[Any, Any]]) -> Dict[str, str]:
    """{SYMBOL: canonical sector index key} — the same ``key`` the heatmap card carries."""
    out: Dict[str, str] = {}
    for stock, raw_key in pairs:
        sym = str(stock or "").strip().upper()
        key = canonical_index_key(raw_key)
        if sym and key.upper().startswith("NSE_INDEX|"):
            out.setdefault(sym, key)
    return out


def load_symbol_sector_keys(*, force: bool = False) -> Dict[str, str]:
    now = time.monotonic()
    cached = _symbol_keys_cache.get("map")
    ttl = _ENTRIES_TTL_SEC if cached else _SYMBOL_KEYS_EMPTY_TTL_SEC
    if cached is not None and not force and now - float(_symbol_keys_cache.get("at") or 0) < ttl:
        return cached
    try:
        mapping = symbol_sector_keys(_query_sector_pairs())
    except Exception:
        logger.warning("active_futures symbol sector keys load failed", exc_info=True)
        mapping = {}
    if mapping or cached is None:
        _symbol_keys_cache["map"] = mapping
    _symbol_keys_cache["at"] = now
    return _symbol_keys_cache["map"] or {}


def tag_rows_with_sector_keys(
    rows: Sequence[Dict[str, Any]], keys: Dict[str, str]
) -> List[Dict[str, Any]]:
    """Copies of *rows* with ``sector_key`` set (None when the stock has no sector index)."""
    out: List[Dict[str, Any]] = []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        sym = str(r.get("symbol") or "").strip().upper()
        out.append(dict(r, sector_key=keys.get(sym) or r.get("sector_key") or None))
    return out


def _pct_or_none(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def sort_sector_items(items: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Highest % first; missing values last; ties by name."""

    def key(it: Dict[str, Any]) -> Tuple[int, float, str]:
        pct = _pct_or_none(it.get("pct_change"))
        return (1 if pct is None else 0, -(pct or 0.0), str(it.get("name") or "").lower())

    return sorted(items, key=key)


def build_sector_items(
    entries: Sequence[Dict[str, str]],
    quotes: Dict[str, Dict[str, Any]],
    *,
    previous: Optional[Sequence[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """One item per entry. Missing quote → previous same-session value, else pct None."""
    prev_by_key = {
        str(p.get("key")): p
        for p in (previous or [])
        if isinstance(p, dict) and _pct_or_none(p.get("pct_change")) is not None
    }
    items: List[Dict[str, Any]] = []
    for e in entries:
        key = e["key"]
        q = quotes.get(key) or {}
        pct = pct_change_from_open(q.get("ltp"), q.get("open")) if q else None
        item: Dict[str, Any] = {
            "key": key,
            "name": e.get("name") or clean_sector_name(key),
            "index_name": e.get("index_name") or index_display_name(key),
            "open": None,
            "ltp": None,
            "pct_change": None,
            "source": None,
        }
        if pct is not None:
            item.update(
                {
                    "open": round(float(q["open"]), 2),
                    "ltp": round(float(q["ltp"]), 2),
                    "pct_change": round(pct, 4),
                    "source": q.get("source") or "quote",
                }
            )
        elif key in prev_by_key:
            p = prev_by_key[key]
            item.update(
                {
                    "open": p.get("open"),
                    "ltp": p.get("ltp"),
                    "pct_change": _pct_or_none(p.get("pct_change")),
                    "source": "carried",
                }
            )
        items.append(item)
    return sort_sector_items(items)


def heatmap_bucket(now: datetime, *, prior_only: bool) -> str:
    """Cache bucket: whole prior session, pre-open, or NSE 15m slot (capped at 15:30)."""
    if prior_only:
        return BUCKET_PRIOR
    if now.time() < SESSION_OPEN:
        return BUCKET_PRE_OPEN
    if now.time() >= SESSION_CLOSE:
        return SESSION_CLOSE.strftime("%H:%M")
    return floor_15m_ist(now).strftime("%H:%M")


def _is_complete(hm: Dict[str, Any]) -> bool:
    items = hm.get("items") or []
    return bool(items) and all(_pct_or_none(i.get("pct_change")) is not None for i in items)


def sector_heatmap_due(
    existing: Optional[Dict[str, Any]],
    *,
    session_iso: str,
    bucket: str,
    now: datetime,
    force: bool = False,
) -> bool:
    if force or not isinstance(existing, dict):
        return True
    if str(existing.get("session_date") or "") != session_iso:
        return True
    if str(existing.get("bucket") or "") != bucket:
        return True
    if bucket == BUCKET_PRE_OPEN or _is_complete(existing):
        return False
    try:
        last = float(existing.get("attempted_epoch") or 0)
    except (TypeError, ValueError):
        last = 0.0
    return now.timestamp() - last >= RETRY_SEC


def fetch_sector_index_quotes(
    keys: Sequence[str],
    *,
    session: date,
    prior_only: bool,
) -> Dict[str, Dict[str, Any]]:
    """{key: {open, ltp, source}}.

    Live session: one batch market quote (single attempt, no retry storm).
    Prior session: that day's completed daily index candle (exact date only); this
    path does not need a live Upstox token.
    """
    from backend.services.active_futures.quotes import _candle_fallback, _ensure_token, _open_and_ltp
    from backend.services.upstox_service import upstox_service as ux

    keys = [k for k in keys if k]
    if not keys or not ux:
        return {}
    _ensure_token(ux)
    out: Dict[str, Dict[str, Any]] = {}
    if prior_only:
        for ik in keys:
            fb = _candle_fallback(ux, ik, session=session)
            if fb:
                out[ik] = fb
            time.sleep(_CANDLE_PAUSE_SEC)
        return out
    try:
        snaps = ux.get_market_quote_snapshots_batch(
            list(keys), max_per_request=100, request_timeout=15, max_retries=1
        ) or {}
    except Exception:
        logger.warning("active_futures sector quote batch failed", exc_info=True)
        snaps = {}
    for ik in keys:
        try:
            snap = ux.snapshot_for_requested_key(snaps, ik)
        except Exception:
            snap = snaps.get(ik) if isinstance(snaps, dict) else None
        if not isinstance(snap, dict):
            continue
        open_px, ltp = _open_and_ltp(snap)
        if open_px is None or ltp is None:
            continue
        out[ik] = {"open": open_px, "ltp": ltp, "source": "quote"}
    return out


def refresh_sector_heatmap(
    payload: Dict[str, Any],
    *,
    session: date,
    now: datetime,
    prior_only: bool,
    force: bool = False,
    entries: Optional[Sequence[Dict[str, str]]] = None,
    fetch: Optional[Callable[..., Dict[str, Dict[str, Any]]]] = None,
) -> bool:
    """Update ``payload["sector_heatmap"]`` in place when due. Returns True if changed."""
    session_iso = session.isoformat()
    bucket = heatmap_bucket(now, prior_only=prior_only)
    existing = payload.get("sector_heatmap")
    if not sector_heatmap_due(existing, session_iso=session_iso, bucket=bucket, now=now, force=force):
        return False
    if entries is None:
        entries = load_sector_index_entries()
    if not entries:
        return False
    previous = (
        existing.get("items")
        if isinstance(existing, dict) and str(existing.get("session_date") or "") == session_iso
        else None
    )
    quotes: Dict[str, Dict[str, Any]] = {}
    if bucket != BUCKET_PRE_OPEN:
        fetcher = fetch or fetch_sector_index_quotes
        try:
            quotes = fetcher([e["key"] for e in entries], session=session, prior_only=prior_only) or {}
        except Exception:
            logger.warning("active_futures sector heatmap fetch failed", exc_info=True)
            quotes = {}
    items = build_sector_items(entries, quotes, previous=previous)
    sources = sorted({str(i["source"]) for i in items if i.get("source")})
    payload["sector_heatmap"] = {
        "session_date": session_iso,
        "bucket": bucket,
        "prior_session": bool(prior_only),
        "updated_hhmm": now.strftime("%H:%M"),
        "attempted_epoch": now.timestamp(),
        "source": ",".join(sources) if sources else None,
        "complete": all(i.get("pct_change") is not None for i in items),
        "available_count": sum(1 for i in items if i.get("pct_change") is not None),
        "items": items,
    }
    return True


def fill_sector_heatmap_async(
    get_payload: Callable[[], Optional[Dict[str, Any]]],
    persist: Callable[[Dict[str, Any]], None],
    *,
    session: date,
    now: datetime,
    prior_only: bool,
) -> bool:
    """Background top-up for a cached snapshot that no refresh will touch (e.g. weekends).

    Cheap due-check on the caller thread; network + save on a daemon thread.
    Returns True when a fill thread was started.
    """
    payload = get_payload()
    if not payload or str(payload.get("session_date") or "") != session.isoformat():
        return False
    bucket = heatmap_bucket(now, prior_only=prior_only)
    if not sector_heatmap_due(
        payload.get("sector_heatmap"), session_iso=session.isoformat(), bucket=bucket, now=now
    ):
        return False
    if not _fill_lock.acquire(blocking=False):
        return False

    def _run() -> None:
        try:
            current = get_payload()
            if not current or str(current.get("session_date") or "") != session.isoformat():
                return
            if refresh_sector_heatmap(current, session=session, now=now, prior_only=prior_only):
                persist(current)
        except Exception:
            logger.warning("active_futures sector heatmap background fill failed", exc_info=True)
        finally:
            _fill_lock.release()

    try:
        threading.Thread(target=_run, daemon=True, name="active_futures_sector_fill").start()
    except Exception:
        _fill_lock.release()
        raise
    return True
