"""Postgres snapshot + daily trend cache for Active Futures."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from typing import Any, Dict, Optional

from sqlalchemy import text

from backend.database import SessionLocal, engine

logger = logging.getLogger(__name__)

_ENSURE_SQL = """
CREATE TABLE IF NOT EXISTS active_futures_snapshot (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    payload JSONB NOT NULL,
    session_date DATE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    stale BOOLEAN NOT NULL DEFAULT FALSE,
    last_error TEXT
);
CREATE TABLE IF NOT EXISTS active_futures_trend_cache (
    symbol TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    last_bar_date DATE,
    source TEXT,
    trend TEXT NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, as_of_date)
);
"""


def ensure_tables() -> None:
    if engine is None:
        return
    with engine.begin() as conn:
        for stmt in _ENSURE_SQL.split(";"):
            s = stmt.strip()
            if s:
                conn.execute(text(s))


def load_snapshot() -> Optional[Dict[str, Any]]:
    if SessionLocal is None:
        return None
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT payload, session_date, updated_at, stale, last_error
                FROM active_futures_snapshot
                WHERE id = 1
                """
            )
        ).fetchone()
        if not row:
            return None
        payload = row[0]
        if isinstance(payload, str):
            payload = json.loads(payload)
        if not isinstance(payload, dict):
            return None
        payload = dict(payload)
        payload["session_date"] = (
            row[1].isoformat() if hasattr(row[1], "isoformat") else (str(row[1]) if row[1] else None)
        )
        updated = row[2]
        if isinstance(updated, datetime):
            payload["updated_at"] = updated.isoformat()
        payload["stale"] = bool(row[3])
        payload["last_error"] = row[4]
        return payload
    except Exception:
        logger.exception("active_futures load_snapshot failed")
        return None
    finally:
        db.close()


def save_snapshot(
    payload: Dict[str, Any],
    *,
    session_date: Optional[date],
    stale: bool = False,
    last_error: Optional[str] = None,
) -> None:
    if SessionLocal is None:
        return
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO active_futures_snapshot (id, payload, session_date, updated_at, stale, last_error)
                VALUES (1, CAST(:payload AS JSONB), :session_date, NOW(), :stale, :last_error)
                ON CONFLICT (id) DO UPDATE SET
                    payload = EXCLUDED.payload,
                    session_date = EXCLUDED.session_date,
                    updated_at = NOW(),
                    stale = EXCLUDED.stale,
                    last_error = EXCLUDED.last_error
                """
            ),
            {
                "payload": json.dumps(payload, default=str),
                "session_date": session_date,
                "stale": stale,
                "last_error": last_error,
            },
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("active_futures save_snapshot failed")
        raise
    finally:
        db.close()


def mark_stale(error: str) -> None:
    if SessionLocal is None:
        return
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                UPDATE active_futures_snapshot
                SET stale = TRUE, last_error = :err
                WHERE id = 1
                """
            ),
            {"err": (error or "")[:500]},
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("active_futures mark_stale failed")
    finally:
        db.close()


def load_trend_cache(symbol: str, as_of: date) -> Optional[Dict[str, Any]]:
    if SessionLocal is None:
        return None
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT trend, details, last_bar_date, source
                FROM active_futures_trend_cache
                WHERE symbol = :symbol AND as_of_date = :as_of
                """
            ),
            {"symbol": symbol, "as_of": as_of},
        ).fetchone()
        if not row:
            return None
        details = row[1]
        if isinstance(details, str):
            details = json.loads(details)
        if not isinstance(details, dict):
            details = {}
        details = dict(details)
        details["trend"] = row[0]
        details["last_bar_date"] = (
            row[2].isoformat() if hasattr(row[2], "isoformat") else (str(row[2]) if row[2] else None)
        )
        details["source"] = row[3]
        return details
    except Exception:
        logger.debug("active_futures trend cache miss/error %s", symbol, exc_info=True)
        return None
    finally:
        db.close()


def save_trend_cache(
    symbol: str,
    as_of: date,
    details: Dict[str, Any],
    *,
    last_bar_date: Optional[date],
    source: str,
) -> None:
    if SessionLocal is None:
        return
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO active_futures_trend_cache
                    (symbol, as_of_date, last_bar_date, source, trend, details, updated_at)
                VALUES
                    (:symbol, :as_of, :last_bar, :source, :trend, CAST(:details AS JSONB), NOW())
                ON CONFLICT (symbol, as_of_date) DO UPDATE SET
                    last_bar_date = EXCLUDED.last_bar_date,
                    source = EXCLUDED.source,
                    trend = EXCLUDED.trend,
                    details = EXCLUDED.details,
                    updated_at = NOW()
                """
            ),
            {
                "symbol": symbol,
                "as_of": as_of,
                "last_bar": last_bar_date,
                "source": source,
                "trend": str(details.get("trend") or "flat"),
                "details": json.dumps(details, default=str),
            },
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("active_futures save_trend_cache failed %s", symbol)
    finally:
        db.close()
