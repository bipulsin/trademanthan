"""PostgreSQL persistence for TWCTO Kairos (Stage 1 uploads + Stage 2 sessions, events, trades).

All Stage 2 schema changes are strictly additive (ALTER TABLE ... ADD COLUMN IF NOT EXISTS
+ new Stage 2 tables). Existing Stage 1 tables and columns are completely untouched.
"""

from __future__ import annotations

import json
import logging
import threading
import time as _time
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

import pytz
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError

from backend.database import SessionLocal
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    PG_LOCK_KAIROS_1M_CYCLE,
    PG_LOCK_KAIROS_DDL,
    PG_LOCK_KAIROS_FREEZE,
    PG_LOCK_KAIROS_UPLOAD_NS,
    S2_PREOPEN_QUALIFIED,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_CLOSED,
    TRAIL_EMA5_PREV,
    UPLOAD_LOCK_TIMEOUT_MS,
    UPLOAD_OUTCOME_CREATED,
    UPLOAD_OUTCOME_IDEMPOTENT,
    UPLOAD_OUTCOME_REPLACED,
    freeze_lock_key,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_DDL = """
CREATE TABLE IF NOT EXISTS kairos_uploads (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    filename TEXT,
    total_rows INTEGER NOT NULL DEFAULT 0,
    bullish_count INTEGER NOT NULL DEFAULT 0,
    bearish_count INTEGER NOT NULL DEFAULT 0,
    uploaded_by INTEGER,
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_kairos_uploads_date ON kairos_uploads(trade_date DESC, id DESC);

CREATE TABLE IF NOT EXISTS kairos_preopen_stocks (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    upload_id INTEGER REFERENCES kairos_uploads(id) ON DELETE SET NULL,
    symbol VARCHAR(64) NOT NULL,
    instrument_key VARCHAR(128),
    prev_close DOUBLE PRECISION,
    best_bid_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
    best_ask_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
    pct_change DOUBLE PRECISION NOT NULL DEFAULT 0,
    qty_ratio DOUBLE PRECISION NOT NULL DEFAULT 0,
    qty_ratio_infinite BOOLEAN NOT NULL DEFAULT FALSE,
    bias VARCHAR(16) NOT NULL DEFAULT 'NONE',
    sector_badge VARCHAR(8),
    sector_label TEXT,
    ltp DOUBLE PRECISION,
    last_price_at TIMESTAMPTZ,
    first_1m_open DOUBLE PRECISION,
    first_1m_high DOUBLE PRECISION,
    first_1m_low DOUBLE PRECISION,
    first_1m_close DOUBLE PRECISION,
    first_1m_color VARCHAR(16),
    signal_stage VARCHAR(24) NOT NULL DEFAULT 'WATCHING',
    armed_at TIMESTAMPTZ,
    ready_at TIMESTAMPTZ,
    ready_time_hhmm VARCHAR(8),
    ready_trigger_close DOUBLE PRECISION,
    last_bar_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (trade_date, symbol)
);
CREATE INDEX IF NOT EXISTS ix_kairos_stocks_date_bias
    ON kairos_preopen_stocks(trade_date, bias, qty_ratio_infinite DESC, qty_ratio DESC);

CREATE TABLE IF NOT EXISTS kairos_stage2_sessions (
    trade_date DATE PRIMARY KEY,
    selected_bullish_count INTEGER NOT NULL DEFAULT 0,
    selected_bearish_count INTEGER NOT NULL DEFAULT 0,
    max_per_side INTEGER NOT NULL DEFAULT 10,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    frozen_at TIMESTAMPTZ,
    final_snapshot JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS kairos_stage2_events (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    prev_state VARCHAR(32),
    new_state VARCHAR(32) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    bar_time TIMESTAMPTZ,
    price DOUBLE PRECISION,
    vwap DOUBLE PRECISION,
    candle_volume DOUBLE PRECISION,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (trade_date, symbol, new_state, bar_time)
);
CREATE INDEX IF NOT EXISTS ix_kairos_s2_events_date_sym
    ON kairos_stage2_events(trade_date, symbol, event_time ASC);

CREATE TABLE IF NOT EXISTS kairos_trades (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    fut_instrument_key VARCHAR(128),
    side VARCHAR(8) NOT NULL,
    trade_type VARCHAR(16) NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE',
    quantity INTEGER,
    broker_order_id VARCHAR(128),
    entry_price DOUBLE PRECISION NOT NULL,
    entry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    peak_favorable_price DOUBLE PRECISION,
    profit_1pct_reached BOOLEAN NOT NULL DEFAULT FALSE,
    profit_1pct_at TIMESTAMPTZ,
    trailing_mode VARCHAR(24) NOT NULL DEFAULT 'EMA5_OR_PREV_BAR',
    active_stop DOUBLE PRECISION,
    stop_source VARCHAR(24),
    last_ema_5 DOUBLE PRECISION,
    last_ema_9 DOUBLE PRECISION,
    last_prev_1m_low DOUBLE PRECISION,
    last_prev_1m_high DOUBLE PRECISION,
    last_ltp DOUBLE PRECISION,
    breach_price DOUBLE PRECISION,
    breach_at TIMESTAMPTZ,
    exit_reason TEXT,
    exit_price DOUBLE PRECISION,
    exit_at TIMESTAMPTZ,
    notes TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_kairos_trades_date_status
    ON kairos_trades(trade_date, status, trade_type);
"""

# Additive Stage 2 columns on kairos_preopen_stocks (Stage 1 columns untouched).
_ADDITIVE_STOCK_COLS = [
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS fut_instrument_key VARCHAR(128)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS fut_symbol VARCHAR(128)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS lot_size INTEGER",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage1_rank INTEGER",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage2_selected BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS first_1m_volume DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS current_1m_volume DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS current_1m_vol_complete BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS breakout_level DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS breakout_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS breakout_volume DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS vwap DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS ema_5 DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS ema_9 DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS prev_1m_low DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS prev_1m_high DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS vol_confirm_status VARCHAR(24)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS vol_ratio_prev DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS vol_ratio_or DOUBLE PRECISION",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS acceptance_status VARCHAR(24)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage2_state VARCHAR(32) NOT NULL DEFAULT 'WAITING'",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage2_reason TEXT",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS signal_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage2_frozen BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS displayed_rank INTEGER",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS initial_displayed_rank INTEGER",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS stage2_active BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS promoted BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS promoted_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS confirmation_3 VARCHAR(16)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS confirmation_4 VARCHAR(16)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS opening_strength VARCHAR(24)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS opening_strength_label TEXT",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS evaluated_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS candle_source VARCHAR(32)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS candle_complete BOOLEAN",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS evaluation_status VARCHAR(32)",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS signal_late BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_trigger VARCHAR(32)",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_reason TEXT",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_on_time BOOLEAN",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS missed_freeze BOOLEAN NOT NULL DEFAULT FALSE",
    # 2026-12-16 incident remediation (additive): honest C4 detection timing + freeze state machine.
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS detected_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS c4_candle_close_at TIMESTAMPTZ",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS detection_lag_ms BIGINT",
    "ALTER TABLE kairos_preopen_stocks ADD COLUMN IF NOT EXISTS tradable BOOLEAN",
    "ALTER TABLE kairos_stage2_events ADD COLUMN IF NOT EXISTS detected_at TIMESTAMPTZ",
    "ALTER TABLE kairos_stage2_events ADD COLUMN IF NOT EXISTS detection_lag_ms BIGINT",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_status VARCHAR(16)",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_started_at TIMESTAMPTZ",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS freeze_failure_reason TEXT",
    "ALTER TABLE kairos_stage2_sessions ADD COLUMN IF NOT EXISTS final_eval_partial BOOLEAN",
    # Morning Setup idempotency (additive): content hash + one active hashed upload per trade_date.
    "ALTER TABLE kairos_uploads ADD COLUMN IF NOT EXISTS csv_sha256 VARCHAR(64)",
    "ALTER TABLE kairos_uploads ADD COLUMN IF NOT EXISTS request_id VARCHAR(64)",
    "ALTER TABLE kairos_uploads ADD COLUMN IF NOT EXISTS superseded BOOLEAN NOT NULL DEFAULT FALSE",
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_kairos_uploads_active_hashed "
    "ON kairos_uploads(trade_date) WHERE csv_sha256 IS NOT NULL AND superseded = FALSE",
]

_STOCK_SELECT_COLS = """
    id, trade_date, upload_id, symbol, instrument_key,
    fut_instrument_key, fut_symbol, lot_size, stage1_rank, stage2_selected,
    displayed_rank, initial_displayed_rank, stage2_active, promoted, promoted_at,
    confirmation_3, confirmation_4, opening_strength, opening_strength_label,
    prev_close, best_bid_qty, best_ask_qty, pct_change,
    qty_ratio, qty_ratio_infinite, bias,
    sector_badge, sector_label,
    ltp, last_price_at,
    first_1m_open, first_1m_high, first_1m_low, first_1m_close, first_1m_color, first_1m_volume,
    current_1m_volume, current_1m_vol_complete,
    breakout_level, breakout_at, breakout_volume,
    vwap, ema_5, ema_9, prev_1m_low, prev_1m_high,
    vol_confirm_status, vol_ratio_prev, vol_ratio_or, acceptance_status,
    stage2_state, stage2_reason, signal_at, stage2_frozen,
    evaluated_at, candle_source, candle_complete, evaluation_status, signal_late,
    detected_at, c4_candle_close_at, detection_lag_ms, tradable,
    signal_stage, armed_at, ready_at, ready_time_hhmm, ready_trigger_close,
    last_bar_time, updated_at
"""

_tables_ready = False
_TABLES_LOCK = __import__("threading").Lock()


def ensure_tables() -> None:
    global _tables_ready
    if _tables_ready:
        return
    with _TABLES_LOCK:
        if _tables_ready:
            return
        _ensure_tables_locked()


def _ensure_tables_locked() -> None:
    global _tables_ready
    db = SessionLocal()
    try:
        db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": PG_LOCK_KAIROS_DDL})
        for stmt in (s.strip() for s in _DDL.split(";") if s.strip()):
            db.execute(text(stmt))
        for alter in _ADDITIVE_STOCK_COLS:
            db.execute(text(alter))
        db.commit()
        _tables_ready = True
    except Exception:
        db.rollback()
        logger.exception("kairos ensure_tables failed")
        raise
    finally:
        db.close()


_TS_FIELDS = (
    "last_price_at",
    "armed_at",
    "ready_at",
    "breakout_at",
    "signal_at",
    "evaluated_at",
    "promoted_at",
    "last_bar_time",
    "updated_at",
    "uploaded_at",
    "frozen_at",
    "created_at",
    "event_time",
    "bar_time",
    "entry_at",
    "profit_1pct_at",
    "breach_at",
    "exit_at",
)


def _serialize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(row)
    for k in ("trade_date",):
        v = out.get(k)
        if isinstance(v, date) and not isinstance(v, datetime):
            out[k] = v.isoformat()
    for k in _TS_FIELDS:
        v = out.get(k)
        if isinstance(v, datetime):
            dt = IST.localize(v) if v.tzinfo is None else v.astimezone(IST)
            out[k] = dt.isoformat()
    return out


# ---------------------------------------------------------------------------
# Stage 1 Uploads (Stage 1 row semantics unchanged; persistence is idempotent and
# never destroys Stage 2 data once it exists)
# ---------------------------------------------------------------------------

_UPLOAD_COLS = """
    id, trade_date, filename, total_rows, bullish_count, bearish_count,
    uploaded_by, uploaded_at, csv_sha256, request_id, superseded
"""


class KairosUploadConflict(Exception):
    """Normal Morning Setup upload refused because it would replace protected day data."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        existing_upload: Optional[Dict[str, Any]] = None,
        evidence: Optional[Dict[str, int]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.existing_upload = existing_upload
        self.evidence = dict(evidence or {})


def _active_upload(db: Any, trade_date: date) -> Optional[Dict[str, Any]]:
    row = db.execute(
        text(
            f"""
            SELECT {_UPLOAD_COLS}
            FROM kairos_uploads
            WHERE trade_date = :td AND superseded = FALSE
            ORDER BY id DESC
            LIMIT 1
            """
        ),
        {"td": trade_date},
    ).mappings().first()
    return dict(row) if row else None


def _stage1_row_count(db: Any, trade_date: date) -> int:
    return int(
        db.execute(
            text("SELECT COUNT(*) FROM kairos_preopen_stocks WHERE trade_date = :td"),
            {"td": trade_date},
        ).scalar()
        or 0
    )


def _stage2_evidence(db: Any, trade_date: date) -> Dict[str, int]:
    """Counts proving Stage 2 has started for ``trade_date`` (any non-zero => protected)."""
    row = db.execute(
        text(
            """
            SELECT
              (SELECT COUNT(*) FROM kairos_stage2_events WHERE trade_date = :td) AS events,
              (SELECT COUNT(*) FROM kairos_trades WHERE trade_date = :td) AS trades,
              (SELECT COUNT(*) FROM kairos_stage2_sessions
                 WHERE trade_date = :td AND frozen = TRUE) AS frozen_sessions,
              (SELECT COUNT(*) FROM kairos_preopen_stocks
                 WHERE trade_date = :td AND (
                       evaluated_at IS NOT NULL
                    OR first_1m_open IS NOT NULL
                    OR promoted = TRUE
                    OR stage2_frozen = TRUE
                    OR COALESCE(confirmation_3, 'WAITING') <> 'WAITING'
                    OR COALESCE(confirmation_4, 'WAITING') <> 'WAITING'
                    OR COALESCE(stage2_state, '') NOT IN ('', 'WAITING', 'PREOPEN_QUALIFIED')
                 )) AS evaluated_rows
            """
        ),
        {"td": trade_date},
    ).mappings().first()
    return {k: int(row[k] or 0) for k in ("events", "trades", "frozen_sessions", "evaluated_rows")}


def stage2_has_started(evidence: Dict[str, int]) -> bool:
    return any(int(v or 0) > 0 for v in (evidence or {}).values())


def inspect_stage1_upload_state(trade_date: date) -> Dict[str, Any]:
    """Read-only snapshot used for the fast idempotency / conflict pre-check."""
    ensure_tables()
    db = SessionLocal()
    try:
        active = _active_upload(db, trade_date)
        return {
            "active_upload": _serialize_row(active) if active else None,
            "stage1_rows": _stage1_row_count(db, trade_date),
            "evidence": _stage2_evidence(db, trade_date),
        }
    finally:
        db.close()


def find_active_upload_by_hash(trade_date: date, csv_sha256: str) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        active = _active_upload(db, trade_date)
        if active and active.get("csv_sha256") == csv_sha256:
            return _serialize_row(active)
        return None
    finally:
        db.close()


_SESSION_UPSERT_SQL = """
    INSERT INTO kairos_stage2_sessions (
        trade_date, selected_bullish_count, selected_bearish_count, max_per_side,
        frozen, updated_at
    ) VALUES (
        :td, :bull, :bear, :mps, FALSE, NOW()
    )
    ON CONFLICT (trade_date) DO UPDATE
    SET selected_bullish_count = CASE
            WHEN kairos_stage2_sessions.frozen THEN kairos_stage2_sessions.selected_bullish_count
            ELSE EXCLUDED.selected_bullish_count
        END,
        selected_bearish_count = CASE
            WHEN kairos_stage2_sessions.frozen THEN kairos_stage2_sessions.selected_bearish_count
            ELSE EXCLUDED.selected_bearish_count
        END,
        updated_at = NOW()
    RETURNING trade_date, selected_bullish_count, selected_bearish_count,
              max_per_side, frozen, frozen_at, final_snapshot, created_at, updated_at
"""


def persist_stage1_upload(
    *,
    trade_date: date,
    filename: str,
    rows: List[Dict[str, Any]],
    csv_sha256: str,
    request_id: Optional[str],
    uploaded_by: Optional[int],
    replace_window_open: bool,
    selected_bullish: int,
    selected_bearish: int,
) -> Dict[str, Any]:
    """Durably persist Stage 1 + the day's Stage 2 session in ONE transaction.

    Serialised per trade_date by a transaction advisory lock. Outcomes:
      * same CSV hash already active  -> IDEMPOTENT_EXISTING (no writes at all)
      * nothing stored for the date   -> CREATED
      * different CSV, Stage 2 not started, replace window open -> REPLACED
      * otherwise                     -> KairosUploadConflict (nothing written)

    Stage 2 events / trades / frozen sessions are never deleted here.
    """
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(text(f"SET LOCAL lock_timeout = '{int(UPLOAD_LOCK_TIMEOUT_MS)}ms'"))
        try:
            db.execute(
                text("SELECT pg_advisory_xact_lock(:ns, :k)"),
                {"ns": PG_LOCK_KAIROS_UPLOAD_NS, "k": trade_date.toordinal()},
            )
        except OperationalError as exc:
            raise KairosUploadConflict(
                "UPLOAD_IN_PROGRESS",
                "Another Morning Setup upload for this trade date is still being processed. "
                "Wait a few seconds and check the dashboard before retrying.",
            ) from exc

        active = _active_upload(db, trade_date)
        if active and active.get("csv_sha256") == csv_sha256:
            db.rollback()
            return {
                "outcome": UPLOAD_OUTCOME_IDEMPOTENT,
                "upload": _serialize_row(active),
                "replaced_upload_id": None,
            }

        evidence = _stage2_evidence(db, trade_date)
        has_existing = bool(active) or _stage1_row_count(db, trade_date) > 0
        existing_ser = _serialize_row(active) if active else None
        if stage2_has_started(evidence):
            raise KairosUploadConflict(
                "STAGE2_STARTED",
                "Stage 2 has already started for this trade date. The existing Stage 1 / "
                "Stage 2 session was kept unchanged; a different CSV cannot replace it.",
                existing_upload=existing_ser,
                evidence=evidence,
            )
        if has_existing and not replace_window_open:
            raise KairosUploadConflict(
                "DIFFERENT_CSV_EXISTS",
                "A different pre-open CSV is already stored for this trade date and the "
                "pre-market replace window (before 09:15 IST) has closed. Existing data kept.",
                existing_upload=existing_ser,
                evidence=evidence,
            )

        outcome = UPLOAD_OUTCOME_CREATED
        if has_existing:
            with _ADVISORY_LOCK_GUARD:
                held_here = any(
                    k in _ADVISORY_LOCK_CONNS
                    for k in (PG_LOCK_KAIROS_1M_CYCLE, PG_LOCK_KAIROS_FREEZE, freeze_lock_key(trade_date))
                )
            if held_here:
                raise KairosUploadConflict(
                    "STAGE2_CYCLE_RUNNING",
                    "A Stage 2 evaluation is running right now; replacement refused. Existing data kept.",
                    existing_upload=existing_ser,
                    evidence=evidence,
                )
            cycle_free = db.execute(
                text("SELECT pg_try_advisory_xact_lock(:k)"), {"k": PG_LOCK_KAIROS_1M_CYCLE}
            ).scalar()
            freeze_free = db.execute(
                text("SELECT pg_try_advisory_xact_lock(:k)"), {"k": PG_LOCK_KAIROS_FREEZE}
            ).scalar()
            day_freeze_free = db.execute(
                text("SELECT pg_try_advisory_xact_lock(:k)"), {"k": freeze_lock_key(trade_date)}
            ).scalar()
            if not (cycle_free and freeze_free and day_freeze_free):
                raise KairosUploadConflict(
                    "STAGE2_CYCLE_RUNNING",
                    "A Stage 2 evaluation is running right now; replacement refused. Existing data kept.",
                    existing_upload=existing_ser,
                    evidence=evidence,
                )
            db.execute(
                text(
                    "UPDATE kairos_uploads SET superseded = TRUE "
                    "WHERE trade_date = :td AND superseded = FALSE"
                ),
                {"td": trade_date},
            )
            db.execute(
                text("DELETE FROM kairos_preopen_stocks WHERE trade_date = :td"),
                {"td": trade_date},
            )
            db.execute(
                text("DELETE FROM kairos_stage2_sessions WHERE trade_date = :td AND frozen = FALSE"),
                {"td": trade_date},
            )
            outcome = UPLOAD_OUTCOME_REPLACED

        bull_n = sum(1 for r in rows if r.get("bias") == BIAS_BULLISH)
        bear_n = sum(1 for r in rows if r.get("bias") == BIAS_BEARISH)
        up = db.execute(
            text(
                f"""
                INSERT INTO kairos_uploads (
                    trade_date, filename, total_rows, bullish_count, bearish_count, uploaded_by,
                    csv_sha256, request_id, superseded
                ) VALUES (
                    :td, :fn, :tot, :bull, :bear, :uid, :sha, :rid, FALSE
                )
                RETURNING {_UPLOAD_COLS}
                """
            ),
            {
                "td": trade_date,
                "fn": (filename or "preopen.csv")[:255],
                "tot": len(rows),
                "bull": bull_n,
                "bear": bear_n,
                "uid": uploaded_by,
                "sha": csv_sha256,
                "rid": (request_id or None) and str(request_id)[:64],
            },
        ).mappings().first()
        _insert_stage1_rows(db, trade_date, int(up["id"]), rows)
        session = db.execute(
            text(_SESSION_UPSERT_SQL),
            {
                "td": trade_date,
                "bull": int(selected_bullish),
                "bear": int(selected_bearish),
                "mps": MAX_STAGE2_CANDIDATES_PER_SIDE,
            },
        ).mappings().first()
        db.commit()
        return {
            "outcome": outcome,
            "upload": _serialize_row(dict(up)),
            "session": _serialize_row(dict(session)) if session else None,
            "replaced_upload_id": int(active["id"]) if (active and outcome == UPLOAD_OUTCOME_REPLACED) else None,
        }
    except KairosUploadConflict:
        db.rollback()
        raise
    except IntegrityError:
        # Concurrent duplicate slipped past the lock (should not happen) — resolve by re-reading.
        db.rollback()
        winner = find_active_upload_by_hash(trade_date, csv_sha256)
        if winner:
            return {"outcome": UPLOAD_OUTCOME_IDEMPOTENT, "upload": winner, "replaced_upload_id": None}
        raise KairosUploadConflict(
            "UPLOAD_IN_PROGRESS",
            "A concurrent Morning Setup upload for this trade date won the race. Check the dashboard.",
        )
    except Exception:
        db.rollback()
        logger.exception("kairos persist_stage1_upload failed")
        raise
    finally:
        db.close()


def _insert_stage1_rows(db: Any, trade_date: date, upload_id: int, rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    db.execute(
        text(
            """
            INSERT INTO kairos_preopen_stocks (
                trade_date, upload_id, symbol, instrument_key,
                fut_instrument_key, fut_symbol, lot_size,
                stage1_rank, stage2_selected,
                displayed_rank, initial_displayed_rank, stage2_active,
                promoted, confirmation_3, confirmation_4, opening_strength,
                prev_close, best_bid_qty, best_ask_qty, pct_change,
                qty_ratio, qty_ratio_infinite, bias,
                sector_badge, sector_label,
                stage2_state, signal_stage, updated_at
            ) VALUES (
                :trade_date, :upload_id, :symbol, :instrument_key,
                :fut_instrument_key, :fut_symbol, :lot_size,
                :stage1_rank, :stage2_selected,
                :displayed_rank, :initial_displayed_rank, :stage2_active,
                :promoted, :confirmation_3, :confirmation_4, :opening_strength,
                :prev_close, :best_bid_qty, :best_ask_qty, :pct_change,
                :qty_ratio, :qty_ratio_infinite, :bias,
                :sector_badge, :sector_label,
                :stage2_state, 'WATCHING', NOW()
            )
            """
        ),
        [
            {
                "trade_date": trade_date,
                "upload_id": upload_id,
                "symbol": r["symbol"],
                "instrument_key": r.get("instrument_key"),
                "fut_instrument_key": r.get("fut_instrument_key"),
                "fut_symbol": r.get("fut_symbol"),
                "lot_size": r.get("lot_size"),
                "stage1_rank": r.get("stage1_rank"),
                "stage2_selected": bool(r.get("stage2_selected")),
                "displayed_rank": r.get("displayed_rank"),
                "initial_displayed_rank": r.get("initial_displayed_rank"),
                "stage2_active": bool(r.get("stage2_active")),
                "promoted": bool(r.get("promoted")),
                "confirmation_3": r.get("confirmation_3"),
                "confirmation_4": r.get("confirmation_4"),
                "opening_strength": r.get("opening_strength"),
                "prev_close": r.get("prev_close"),
                "best_bid_qty": float(r.get("best_bid_qty") or 0.0),
                "best_ask_qty": float(r.get("best_ask_qty") or 0.0),
                "pct_change": float(r.get("pct_change") or 0.0),
                "qty_ratio": float(r.get("qty_ratio") or 0.0),
                "qty_ratio_infinite": bool(r.get("qty_ratio_infinite")),
                "bias": r.get("bias") or "NONE",
                "sector_badge": r.get("sector_badge"),
                "sector_label": r.get("sector_label"),
                "stage2_state": S2_PREOPEN_QUALIFIED,
            }
            for r in rows
        ],
    )


def get_latest_upload(trade_date: date) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                f"""
                SELECT {_UPLOAD_COLS}
                FROM kairos_uploads
                WHERE trade_date = :td
                ORDER BY id DESC
                LIMIT 1
                """
            ),
            {"td": trade_date},
        ).mappings().first()
        return _serialize_row(dict(row)) if row else None
    finally:
        db.close()


def get_latest_trade_date() -> Optional[date]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text("SELECT MAX(trade_date) AS td FROM kairos_uploads")
        ).mappings().first()
        return row["td"] if row and row["td"] else None
    finally:
        db.close()


def list_stocks_for_date(
    trade_date: date,
    *,
    bias: Optional[str] = None,
    filtered_only: bool = False,
    stage2_selected_only: bool = False,
) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        where = ["trade_date = :td"]
        params: Dict[str, Any] = {"td": trade_date}
        if bias:
            where.append("bias = :bias")
            params["bias"] = bias
        elif filtered_only:
            where.append("bias IN ('BULLISH', 'BEARISH')")
        if stage2_selected_only:
            where.append("stage2_selected = TRUE")

        rows = db.execute(
            text(
                f"""
                SELECT {_STOCK_SELECT_COLS}
                FROM kairos_preopen_stocks
                WHERE {' AND '.join(where)}
                ORDER BY qty_ratio_infinite DESC, qty_ratio DESC, symbol ASC
                """
            ),
            params,
        ).mappings().all()
        return [_serialize_row(dict(r)) for r in rows]
    finally:
        db.close()


def list_qualified_trade_log(
    *,
    limit_days: int = 60,
    bias: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Stage 1 qualified symbols (BULLISH/BEARISH only) across recent trade dates.

    Excludes raw CSV rows with bias NONE. Newest trade_date first; within a date,
    infinite qty_ratio first, then qty_ratio DESC.
    """
    ensure_tables()
    days = max(1, min(int(limit_days or 60), 365))
    db = SessionLocal()
    try:
        where = ["bias IN ('BULLISH', 'BEARISH')"]
        params: Dict[str, Any] = {"lim": days}
        if bias in ("BULLISH", "BEARISH"):
            where = ["bias = :bias"]
            params["bias"] = bias

        rows = db.execute(
            text(
                f"""
                SELECT {_STOCK_SELECT_COLS}
                FROM kairos_preopen_stocks
                WHERE {' AND '.join(where)}
                  AND trade_date IN (
                    SELECT DISTINCT trade_date
                    FROM kairos_preopen_stocks
                    WHERE bias IN ('BULLISH', 'BEARISH')
                    ORDER BY trade_date DESC
                    LIMIT :lim
                  )
                ORDER BY trade_date DESC, qty_ratio_infinite DESC, qty_ratio DESC, symbol ASC
                """
            ),
            params,
        ).mappings().all()
        return [_serialize_row(dict(r)) for r in rows]
    finally:
        db.close()


def mark_stage2_selection(
    trade_date: date,
    selected_rows: List[Dict[str, Any]],
) -> None:
    """Persist Stage 2 top-10 Bullish & top-10 Bearish candidate selection."""
    ensure_tables()
    db = SessionLocal()
    try:
        for r in selected_rows:
            db.execute(
                text(
                    """
                    UPDATE kairos_preopen_stocks
                    SET stage1_rank = :rank,
                        stage2_selected = TRUE,
                        displayed_rank = :displayed_rank,
                        initial_displayed_rank = COALESCE(initial_displayed_rank, :initial_displayed_rank),
                        stage2_active = TRUE,
                        stage2_state = COALESCE(NULLIF(stage2_state, ''), :stage2_state),
                        fut_instrument_key = COALESCE(:fut_ik, fut_instrument_key),
                        fut_symbol = COALESCE(:fut_sym, fut_symbol),
                        lot_size = COALESCE(:lot_size, lot_size),
                        updated_at = NOW()
                    WHERE trade_date = :td AND symbol = :sym
                    """
                ),
                {
                    "td": trade_date,
                    "sym": r["symbol"],
                    "rank": int(r["stage1_rank"]),
                    "displayed_rank": r.get("displayed_rank"),
                    "initial_displayed_rank": r.get("initial_displayed_rank") or r.get("displayed_rank"),
                    "stage2_state": r.get("stage2_state") or S2_PREOPEN_QUALIFIED,
                    "fut_ik": r.get("fut_instrument_key"),
                    "fut_sym": r.get("fut_symbol"),
                    "lot_size": r.get("lot_size"),
                },
            )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("kairos mark_stage2_selection failed")
        raise
    finally:
        db.close()


def promote_stage2_candidate(
    trade_date: date,
    *,
    symbol: str,
    stage1_rank: int,
    displayed_rank: int,
    fut_instrument_key: Optional[str] = None,
    fut_symbol: Optional[str] = None,
    lot_size: Optional[int] = None,
    promoted_at: Optional[datetime] = None,
) -> None:
    """Promote one Stage 1 reserve symbol into an active Stage 2 display slot."""
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                UPDATE kairos_preopen_stocks
                SET stage1_rank = :rank,
                    stage2_selected = TRUE,
                    stage2_active = TRUE,
                    displayed_rank = :displayed_rank,
                    initial_displayed_rank = COALESCE(initial_displayed_rank, :displayed_rank),
                    promoted = TRUE,
                    promoted_at = COALESCE(:promoted_at, NOW()),
                    stage2_state = :stage2_state,
                    stage2_reason = :reason,
                    confirmation_3 = 'WAITING',
                    confirmation_4 = 'WAITING',
                    fut_instrument_key = COALESCE(:fut_ik, fut_instrument_key),
                    fut_symbol = COALESCE(:fut_sym, fut_symbol),
                    lot_size = COALESCE(:lot_size, lot_size),
                    updated_at = NOW()
                WHERE trade_date = :td AND symbol = :sym
                """
            ),
            {
                "td": trade_date,
                "sym": symbol,
                "rank": int(stage1_rank),
                "displayed_rank": int(displayed_rank),
                "promoted_at": promoted_at,
                "stage2_state": S2_PREOPEN_QUALIFIED,
                "reason": f"Promoted into top-10 display slot #{int(displayed_rank)} from Stage 1 rank #{int(stage1_rank)}",
                "fut_ik": fut_instrument_key,
                "fut_sym": fut_symbol,
                "lot_size": lot_size,
            },
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("kairos promote_stage2_candidate failed %s", symbol)
        raise
    finally:
        db.close()


def assign_stage1_ranks(
    trade_date: date,
    ranked_rows: List[Dict[str, Any]],
) -> None:
    """Persist absolute Stage 1 ranks for the full reserve pool (selected + unselected)."""
    ensure_tables()
    db = SessionLocal()
    try:
        for r in ranked_rows:
            if r.get("stage1_rank") is None:
                continue
            db.execute(
                text(
                    """
                    UPDATE kairos_preopen_stocks
                    SET stage1_rank = :rank, updated_at = NOW()
                    WHERE trade_date = :td AND symbol = :sym
                    """
                ),
                {
                    "td": trade_date,
                    "sym": r["symbol"],
                    "rank": int(r["stage1_rank"]),
                },
            )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("kairos assign_stage1_ranks failed")
        raise
    finally:
        db.close()


def update_stock_live_states(
    trade_date: date,
    updates: List[Dict[str, Any]],
) -> int:
    """Batch-update live LTP, Stage 2 indicators, classifications, and sector badges."""
    ensure_tables()
    if not updates:
        return 0
    db = SessionLocal()
    try:
        for u in updates:
            db.execute(
                text(
                    """
                    UPDATE kairos_preopen_stocks
                    SET instrument_key = COALESCE(:instrument_key, instrument_key),
                        fut_instrument_key = COALESCE(:fut_instrument_key, fut_instrument_key),
                        fut_symbol = COALESCE(:fut_symbol, fut_symbol),
                        lot_size = COALESCE(:lot_size, lot_size),
                        sector_badge = COALESCE(:sector_badge, sector_badge),
                        sector_label = COALESCE(:sector_label, sector_label),
                        ltp = COALESCE(:ltp, ltp),
                        last_price_at = COALESCE(:last_price_at, last_price_at),
                        first_1m_open = COALESCE(:first_1m_open, first_1m_open),
                        first_1m_high = COALESCE(:first_1m_high, first_1m_high),
                        first_1m_low = COALESCE(:first_1m_low, first_1m_low),
                        first_1m_close = COALESCE(:first_1m_close, first_1m_close),
                        first_1m_color = COALESCE(:first_1m_color, first_1m_color),
                        first_1m_volume = COALESCE(:first_1m_volume, first_1m_volume),
                        current_1m_volume = COALESCE(:current_1m_volume, current_1m_volume),
                        current_1m_vol_complete = COALESCE(:current_1m_vol_complete, current_1m_vol_complete),
                        breakout_level = COALESCE(:breakout_level, breakout_level),
                        breakout_at = COALESCE(:breakout_at, breakout_at),
                        breakout_volume = COALESCE(:breakout_volume, breakout_volume),
                        vwap = COALESCE(:vwap, vwap),
                        ema_5 = COALESCE(:ema_5, ema_5),
                        ema_9 = COALESCE(:ema_9, ema_9),
                        prev_1m_low = COALESCE(:prev_1m_low, prev_1m_low),
                        prev_1m_high = COALESCE(:prev_1m_high, prev_1m_high),
                        vol_confirm_status = COALESCE(:vol_confirm_status, vol_confirm_status),
                        vol_ratio_prev = COALESCE(:vol_ratio_prev, vol_ratio_prev),
                        vol_ratio_or = COALESCE(:vol_ratio_or, vol_ratio_or),
                        acceptance_status = COALESCE(:acceptance_status, acceptance_status),
                        stage2_state = COALESCE(:stage2_state, stage2_state),
                        stage2_reason = COALESCE(:stage2_reason, stage2_reason),
                        signal_at = COALESCE(:signal_at, signal_at),
                        stage2_frozen = COALESCE(:stage2_frozen, stage2_frozen),
                        displayed_rank = COALESCE(:displayed_rank, displayed_rank),
                        initial_displayed_rank = COALESCE(:initial_displayed_rank, initial_displayed_rank),
                        stage2_active = COALESCE(:stage2_active, stage2_active),
                        promoted = COALESCE(:promoted, promoted),
                        promoted_at = COALESCE(:promoted_at, promoted_at),
                        confirmation_3 = COALESCE(:confirmation_3, confirmation_3),
                        confirmation_4 = COALESCE(:confirmation_4, confirmation_4),
                        opening_strength = COALESCE(:opening_strength, opening_strength),
                        opening_strength_label = COALESCE(:opening_strength_label, opening_strength_label),
                        evaluated_at = COALESCE(:evaluated_at, evaluated_at),
                        candle_source = COALESCE(:candle_source, candle_source),
                        candle_complete = COALESCE(:candle_complete, candle_complete),
                        evaluation_status = COALESCE(:evaluation_status, evaluation_status),
                        -- Lateness is monotonic and detection timing is write-once: a later
                        -- re-evaluation (TERMINAL / FROZEN) can never make a late signal look on time.
                        signal_late = signal_late OR COALESCE(:signal_late, FALSE),
                        detected_at = COALESCE(detected_at, :detected_at),
                        c4_candle_close_at = COALESCE(c4_candle_close_at, :c4_candle_close_at),
                        detection_lag_ms = COALESCE(detection_lag_ms, :detection_lag_ms),
                        tradable = CASE
                            WHEN tradable IS NOT NULL THEN tradable AND COALESCE(:tradable, tradable)
                            ELSE :tradable
                        END,
                        signal_stage = COALESCE(:signal_stage, signal_stage),
                        armed_at = COALESCE(:armed_at, armed_at),
                        ready_at = COALESCE(:ready_at, ready_at),
                        ready_time_hhmm = COALESCE(:ready_time_hhmm, ready_time_hhmm),
                        ready_trigger_close = COALESCE(:ready_trigger_close, ready_trigger_close),
                        last_bar_time = COALESCE(:last_bar_time, last_bar_time),
                        updated_at = NOW()
                    WHERE trade_date = :trade_date AND symbol = :symbol
                    """
                ),
                {
                    "trade_date": trade_date,
                    "symbol": u["symbol"],
                    "instrument_key": u.get("instrument_key"),
                    "fut_instrument_key": u.get("fut_instrument_key"),
                    "fut_symbol": u.get("fut_symbol"),
                    "lot_size": u.get("lot_size"),
                    "sector_badge": u.get("sector_badge"),
                    "sector_label": u.get("sector_label"),
                    "ltp": u.get("ltp"),
                    "last_price_at": u.get("last_price_at"),
                    "first_1m_open": u.get("first_1m_open"),
                    "first_1m_high": u.get("first_1m_high"),
                    "first_1m_low": u.get("first_1m_low"),
                    "first_1m_close": u.get("first_1m_close"),
                    "first_1m_color": u.get("first_1m_color"),
                    "first_1m_volume": u.get("first_1m_volume"),
                    "current_1m_volume": u.get("current_1m_volume"),
                    "current_1m_vol_complete": u.get("current_1m_vol_complete"),
                    "breakout_level": u.get("breakout_level"),
                    "breakout_at": u.get("breakout_at"),
                    "breakout_volume": u.get("breakout_volume"),
                    "vwap": u.get("vwap"),
                    "ema_5": u.get("ema_5"),
                    "ema_9": u.get("ema_9"),
                    "prev_1m_low": u.get("prev_1m_low"),
                    "prev_1m_high": u.get("prev_1m_high"),
                    "vol_confirm_status": u.get("vol_confirm_status"),
                    "vol_ratio_prev": u.get("vol_ratio_prev"),
                    "vol_ratio_or": u.get("vol_ratio_or"),
                    "acceptance_status": u.get("acceptance_status"),
                    "stage2_state": u.get("stage2_state"),
                    "stage2_reason": u.get("stage2_reason"),
                    "signal_at": u.get("signal_at"),
                    "stage2_frozen": u.get("stage2_frozen"),
                    "displayed_rank": u.get("displayed_rank"),
                    "initial_displayed_rank": u.get("initial_displayed_rank"),
                    "stage2_active": u.get("stage2_active"),
                    "promoted": u.get("promoted"),
                    "promoted_at": u.get("promoted_at"),
                    "confirmation_3": u.get("confirmation_3"),
                    "confirmation_4": u.get("confirmation_4"),
                    "opening_strength": u.get("opening_strength"),
                    "opening_strength_label": u.get("opening_strength_label"),
                    "evaluated_at": u.get("evaluated_at"),
                    "candle_source": u.get("candle_source"),
                    "candle_complete": u.get("candle_complete"),
                    "evaluation_status": u.get("evaluation_status"),
                    "signal_late": u.get("signal_late"),
                    "detected_at": u.get("detected_at"),
                    "c4_candle_close_at": u.get("c4_candle_close_at"),
                    "detection_lag_ms": u.get("detection_lag_ms"),
                    "tradable": u.get("tradable"),
                    "signal_stage": u.get("signal_stage"),
                    "armed_at": u.get("armed_at"),
                    "ready_at": u.get("ready_at"),
                    "ready_time_hhmm": u.get("ready_time_hhmm"),
                    "ready_trigger_close": u.get("ready_trigger_close"),
                    "last_bar_time": u.get("last_bar_time"),
                },
            )
        db.commit()
        return len(updates)
    except Exception:
        db.rollback()
        logger.exception("kairos update_stock_live_states failed")
        raise
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Stage 2 Daily Session & 09:45 Freeze Persistence
# ---------------------------------------------------------------------------

_SESSION_COLS = """
    trade_date, selected_bullish_count, selected_bearish_count,
    max_per_side, frozen, frozen_at, final_snapshot,
    freeze_trigger, freeze_reason, freeze_on_time, missed_freeze,
    freeze_status, freeze_started_at, freeze_failure_reason, final_eval_partial,
    created_at, updated_at
"""


def get_stage2_session(trade_date: date) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                f"""
                SELECT {_SESSION_COLS}
                FROM kairos_stage2_sessions
                WHERE trade_date = :td
                """
            ),
            {"td": trade_date},
        ).mappings().first()
        return _serialize_row(dict(row)) if row else None
    finally:
        db.close()


# Connections holding session advisory locks, keyed by lock key. They come from a dedicated
# NullPool engine, never the app pool: a session lock returned to a pool is re-entrant for
# whichever request draws that connection next, and unlocking from any other backend is a
# silent no-op. Closing a NullPool connection ends the backend, which always drops its locks.
_ADVISORY_LOCK_CONNS: Dict[int, Any] = {}
_ADVISORY_LOCK_META: Dict[int, Dict[str, Any]] = {}
_ADVISORY_LOCK_GUARD = __import__("threading").Lock()
_ADVISORY_LOCK_ENGINES: Dict[str, Any] = {}


def _advisory_lock_engine() -> Any:
    bind = (getattr(SessionLocal, "kw", None) or {}).get("bind")
    if bind is None:
        probe = SessionLocal()
        try:
            bind = probe.get_bind()
        finally:
            probe.close()
    url_key = bind.url.render_as_string(hide_password=False)
    eng = _ADVISORY_LOCK_ENGINES.get(url_key)
    if eng is None:
        from sqlalchemy import create_engine
        from sqlalchemy.pool import NullPool

        # Connect happens under _ADVISORY_LOCK_GUARD; bound it so a dead DB cannot wedge the guard.
        eng = create_engine(
            bind.url,
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            connect_args={"connect_timeout": 10},
        )
        _ADVISORY_LOCK_ENGINES[url_key] = eng
    return eng


def _close_lock_conn(conn: Any) -> None:
    try:
        conn.close()
    except Exception:
        logger.debug("kairos advisory lock connection close failed", exc_info=True)


def try_advisory_lock(lock_key: int) -> bool:
    """Non-blocking Postgres session advisory lock (multi-worker cycle / freeze guard).

    The lock lives on its own AUTOCOMMIT connection (never ``idle in transaction``, never
    an app-pool slot), held exclusively until ``advisory_unlock``. A key already held in
    this process returns False without a DB round trip.
    """
    key = int(lock_key)
    _reap_abandoned_advisory_lock(key)
    with _ADVISORY_LOCK_GUARD:
        if key in _ADVISORY_LOCK_CONNS:
            return False
        conn = None
        try:
            conn = _advisory_lock_engine().connect()
            got = bool(conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": key}).scalar())
        except Exception:
            logger.warning("kairos try_advisory_lock(%s) failed", key, exc_info=True)
            if conn is not None:
                _close_lock_conn(conn)
            return False
        if not got:
            _close_lock_conn(conn)
            return False
        _ADVISORY_LOCK_CONNS[key] = conn
        _ADVISORY_LOCK_META[key] = {
            "acquired_mono": _time.monotonic(),
            "acquired_at": datetime.now(timezone.utc).isoformat(),
            "thread": threading.current_thread(),
        }
        return True


def advisory_lock_status(lock_key: int) -> Dict[str, Any]:
    """In-process holder info for ``lock_key``: held, age, whether the owning thread is alive."""
    key = int(lock_key)
    with _ADVISORY_LOCK_GUARD:
        held = key in _ADVISORY_LOCK_CONNS
        meta = dict(_ADVISORY_LOCK_META.get(key) or {})
    if not held:
        return {"held": False}
    th = meta.get("thread")
    return {
        "held": True,
        "age_sec": round(_time.monotonic() - float(meta.get("acquired_mono") or _time.monotonic()), 1),
        "acquired_at": meta.get("acquired_at"),
        "owner_thread": getattr(th, "name", None),
        "owner_alive": bool(th is not None and th.is_alive()),
    }


def _reap_abandoned_advisory_lock(key: int) -> bool:
    """Release a lock whose owning thread has died without unlocking (abandoned job recovery)."""
    with _ADVISORY_LOCK_GUARD:
        if key not in _ADVISORY_LOCK_CONNS:
            return False
        th = (_ADVISORY_LOCK_META.get(key) or {}).get("thread")
        if th is None or th.is_alive():
            return False
    logger.error("kairos advisory lock %s abandoned (owner thread %s dead) — releasing", key, getattr(th, "name", None))
    advisory_unlock(key)
    return True


def advisory_unlock(lock_key: int) -> None:
    key = int(lock_key)
    with _ADVISORY_LOCK_GUARD:
        conn = _ADVISORY_LOCK_CONNS.pop(key, None)
        _ADVISORY_LOCK_META.pop(key, None)
    if conn is None:
        return
    try:
        if not conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key}).scalar():
            logger.warning("kairos advisory_unlock(%s): lock was not held by its connection", key)
    except Exception:
        logger.warning("kairos advisory_unlock(%s) failed; closing connection", key, exc_info=True)
    finally:
        _close_lock_conn(conn)


def upsert_stage2_session(
    trade_date: date,
    *,
    selected_bullish_count: int,
    selected_bearish_count: int,
    max_per_side: int = MAX_STAGE2_CANDIDATES_PER_SIDE,
) -> Dict[str, Any]:
    """Create or update non-frozen Stage 2 daily session metadata (idempotent)."""
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(_SESSION_UPSERT_SQL),
            {
                "td": trade_date,
                "bull": int(selected_bullish_count),
                "bear": int(selected_bearish_count),
                "mps": int(max_per_side),
            },
        ).mappings().first()
        db.commit()
        return _serialize_row(dict(row))
    except Exception:
        db.rollback()
        logger.exception("kairos upsert_stage2_session failed")
        raise
    finally:
        db.close()


def persist_stage2_freeze(
    trade_date: date,
    *,
    frozen_at: datetime,
    final_snapshot: List[Dict[str, Any]],
    selected_bullish_count: int,
    selected_bearish_count: int,
    freeze_trigger: str = "scheduled",
    freeze_reason: Optional[str] = None,
    freeze_on_time: bool = True,
    missed_freeze: bool = False,
    freeze_started_at: Optional[datetime] = None,
    final_eval_partial: Optional[bool] = None,
) -> Dict[str, Any]:
    """Atomically & idempotently freeze Stage 2 for ``trade_date``.

    If already frozen, preserves the original ``frozen_at`` and ``final_snapshot``.
    ``frozen_at`` must be the wall clock of this persist (never a scheduled / job-start time).
    """
    ensure_tables()
    db = SessionLocal()
    try:
        existing = db.execute(
            text(f"SELECT {_SESSION_COLS} FROM kairos_stage2_sessions WHERE trade_date = :td"),
            {"td": trade_date},
        ).mappings().first()
        if existing and existing.get("frozen"):
            return _serialize_row(dict(existing))

        snap_json = json.dumps(final_snapshot, default=str)
        reason = freeze_reason or (
            "DAILY SCAN COMPLETED — FROZEN AT 09:45 AM"
            if freeze_on_time
            else "MISSED 09:45 FREEZE — recovered late; no retrospective confirmations"
        )
        row = db.execute(
            text(
                f"""
                INSERT INTO kairos_stage2_sessions (
                    trade_date, selected_bullish_count, selected_bearish_count,
                    max_per_side, frozen, frozen_at, final_snapshot,
                    freeze_trigger, freeze_reason, freeze_on_time, missed_freeze,
                    freeze_status, freeze_started_at, final_eval_partial, updated_at
                ) VALUES (
                    :td, :bull, :bear, :mps, TRUE, :fat, CAST(:snap AS JSONB),
                    :ftrig, :frsn, :fot, :missed,
                    'FROZEN', :fstart, :fpartial, NOW()
                )
                ON CONFLICT (trade_date) DO UPDATE
                SET frozen = TRUE,
                    frozen_at = COALESCE(kairos_stage2_sessions.frozen_at, EXCLUDED.frozen_at),
                    final_snapshot = COALESCE(kairos_stage2_sessions.final_snapshot, EXCLUDED.final_snapshot),
                    freeze_trigger = COALESCE(kairos_stage2_sessions.freeze_trigger, EXCLUDED.freeze_trigger),
                    freeze_reason = COALESCE(kairos_stage2_sessions.freeze_reason, EXCLUDED.freeze_reason),
                    freeze_on_time = COALESCE(kairos_stage2_sessions.freeze_on_time, EXCLUDED.freeze_on_time),
                    missed_freeze = EXCLUDED.missed_freeze OR COALESCE(kairos_stage2_sessions.missed_freeze, FALSE),
                    freeze_status = 'FROZEN',
                    freeze_started_at = COALESCE(kairos_stage2_sessions.freeze_started_at, EXCLUDED.freeze_started_at),
                    final_eval_partial = COALESCE(EXCLUDED.final_eval_partial, kairos_stage2_sessions.final_eval_partial),
                    updated_at = NOW()
                RETURNING {_SESSION_COLS}
                """
            ),
            {
                "td": trade_date,
                "bull": int(selected_bullish_count),
                "bear": int(selected_bearish_count),
                "mps": MAX_STAGE2_CANDIDATES_PER_SIDE,
                "fat": frozen_at,
                "snap": snap_json,
                "ftrig": str(freeze_trigger or "scheduled"),
                "frsn": reason,
                "fot": bool(freeze_on_time),
                "missed": bool(missed_freeze),
                "fstart": freeze_started_at,
                "fpartial": final_eval_partial,
            },
        ).mappings().first()

        freeze_label = reason if not freeze_on_time else "DAILY SCAN COMPLETED — FROZEN AT 09:45 AM"
        db.execute(
            text(
                """
                UPDATE kairos_preopen_stocks
                SET stage2_frozen = TRUE,
                    stage2_state = CASE
                        WHEN stage2_state IN (
                            'CONFIRMED_BUY', 'CONFIRMED_SELL',
                            'DROPPED_CONFIRMATION_3', 'DROPPED_CONFIRMATION_4',
                            'DATA_INCOMPLETE'
                        ) THEN stage2_state
                        ELSE 'FROZEN'
                    END,
                    stage2_reason = CASE
                        WHEN stage2_state IN (
                            'CONFIRMED_BUY', 'CONFIRMED_SELL',
                            'DROPPED_CONFIRMATION_3', 'DROPPED_CONFIRMATION_4',
                            'DATA_INCOMPLETE'
                        ) THEN stage2_reason
                        ELSE :flabel
                    END,
                    updated_at = NOW()
                WHERE trade_date = :td AND stage2_selected = TRUE
                """
            ),
            {"td": trade_date, "flabel": freeze_label},
        )
        db.commit()
        return _serialize_row(dict(row))
    except Exception:
        db.rollback()
        logger.exception("kairos persist_stage2_freeze failed")
        raise
    finally:
        db.close()


def mark_stage2_freeze_status(
    trade_date: date,
    status: str,
    *,
    started_at: Optional[datetime] = None,
    reason: Optional[str] = None,
) -> int:
    """Record freeze progress (IN_PROGRESS / FAILED) on a NOT-yet-frozen session row.

    Never touches a frozen row and never sets ``frozen`` — FROZEN is only written by
    ``persist_stage2_freeze``.
    """
    ensure_tables()
    db = SessionLocal()
    try:
        res = db.execute(
            text(
                """
                UPDATE kairos_stage2_sessions
                SET freeze_status = :st,
                    freeze_started_at = COALESCE(:started, freeze_started_at),
                    freeze_failure_reason = CASE WHEN :st = 'FAILED' THEN :rsn ELSE freeze_failure_reason END,
                    updated_at = NOW()
                WHERE trade_date = :td AND frozen = FALSE
                """
            ),
            {"td": trade_date, "st": str(status), "started": started_at, "rsn": reason},
        )
        db.commit()
        return int(res.rowcount or 0)
    except Exception:
        db.rollback()
        logger.exception("kairos mark_stage2_freeze_status failed")
        return 0
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Stage 2 State Transition Audit Log
# ---------------------------------------------------------------------------

def record_stage2_events(trade_date: date, symbol: str, events: List[Dict[str, Any]]) -> int:
    """Idempotently persist pre-freeze Stage 2 state transitions."""
    ensure_tables()
    if not events:
        return 0
    db = SessionLocal()
    inserted = 0
    try:
        for ev in events:
            res = db.execute(
                text(
                    """
                    INSERT INTO kairos_stage2_events (
                        trade_date, symbol, prev_state, new_state,
                        event_time, bar_time, price, vwap, candle_volume, reason,
                        detected_at, detection_lag_ms
                    ) VALUES (
                        :td, :sym, :prev_st, :new_st,
                        :et, :bt, :px, :vwap, :vol, :rsn,
                        :det, :lag
                    )
                    ON CONFLICT (trade_date, symbol, new_state, bar_time) DO NOTHING
                    """
                ),
                {
                    "td": trade_date,
                    "sym": symbol,
                    "prev_st": ev.get("prev_state"),
                    "new_st": ev["new_state"],
                    "et": ev["event_time"],
                    "bt": ev.get("bar_time"),
                    "px": ev.get("price"),
                    "vwap": ev.get("vwap"),
                    "vol": ev.get("candle_volume"),
                    "rsn": ev.get("reason"),
                    "det": ev.get("detected_at"),
                    "lag": ev.get("detection_lag_ms"),
                },
            )
            if res.rowcount:
                inserted += int(res.rowcount)
        db.commit()
        return inserted
    except Exception:
        db.rollback()
        logger.exception("kairos record_stage2_events failed")
        raise
    finally:
        db.close()


def list_stage2_events(
    trade_date: date,
    *,
    symbol: Optional[str] = None,
) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        where = ["trade_date = :td"]
        params: Dict[str, Any] = {"td": trade_date}
        if symbol:
            where.append("symbol = :sym")
            params["sym"] = str(symbol).strip().upper()
        rows = db.execute(
            text(
                f"""
                SELECT id, trade_date, symbol, prev_state, new_state,
                       event_time, bar_time, price, vwap, candle_volume, reason,
                       detected_at, detection_lag_ms, created_at
                FROM kairos_stage2_events
                WHERE {' AND '.join(where)}
                ORDER BY event_time ASC, id ASC
                """
            ),
            params,
        ).mappings().all()
        return [_serialize_row(dict(r)) for r in rows]
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Separate PAPER & ACTUAL Trade Tracking (Monitoring Only)
# ---------------------------------------------------------------------------

_TRADE_COLS = """
    id, trade_date, symbol, fut_instrument_key, side, trade_type, status,
    quantity, broker_order_id, entry_price, entry_at,
    peak_favorable_price, profit_1pct_reached, profit_1pct_at,
    trailing_mode, active_stop, stop_source,
    last_ema_5, last_ema_9, last_prev_1m_low, last_prev_1m_high, last_ltp,
    breach_price, breach_at, exit_reason, exit_price, exit_at, notes, updated_at
"""


def create_kairos_trade(
    *,
    trade_date: date,
    symbol: str,
    fut_instrument_key: Optional[str],
    side: str,
    trade_type: str,
    entry_price: float,
    quantity: Optional[int] = None,
    broker_order_id: Optional[str] = None,
    active_stop: Optional[float] = None,
    stop_source: Optional[str] = None,
    last_ema_5: Optional[float] = None,
    last_ema_9: Optional[float] = None,
    last_prev_1m_low: Optional[float] = None,
    last_prev_1m_high: Optional[float] = None,
    notes: Optional[str] = None,
    entry_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Create a tracked PAPER or ACTUAL trade (separate from Stage 2 signals)."""
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                f"""
                INSERT INTO kairos_trades (
                    trade_date, symbol, fut_instrument_key, side, trade_type, status,
                    quantity, broker_order_id, entry_price, entry_at,
                    peak_favorable_price, profit_1pct_reached, trailing_mode,
                    active_stop, stop_source,
                    last_ema_5, last_ema_9, last_prev_1m_low, last_prev_1m_high, last_ltp,
                    notes, updated_at
                ) VALUES (
                    :td, :sym, :ik, :side, :tt, :st,
                    :qty, :oid, :ep, COALESCE(:eat, NOW()),
                    :ep, FALSE, :tm,
                    :stop, :src,
                    :e5, :e9, :pl, :ph, :ep,
                    :notes, NOW()
                )
                RETURNING {_TRADE_COLS}
                """
            ),
            {
                "td": trade_date,
                "sym": str(symbol).strip().upper(),
                "ik": fut_instrument_key,
                "side": str(side).strip().upper(),
                "tt": str(trade_type).strip().upper(),
                "st": TRADE_STATUS_ACTIVE,
                "qty": quantity,
                "oid": broker_order_id,
                "ep": float(entry_price),
                "eat": entry_at,
                "tm": TRAIL_EMA5_PREV,
                "stop": active_stop,
                "src": stop_source,
                "e5": last_ema_5,
                "e9": last_ema_9,
                "pl": last_prev_1m_low,
                "ph": last_prev_1m_high,
                "notes": notes,
            },
        ).mappings().first()
        db.commit()
        return _serialize_row(dict(row))
    except Exception:
        db.rollback()
        logger.exception("kairos create_kairos_trade failed")
        raise
    finally:
        db.close()


def list_kairos_trades(
    trade_date: date,
    *,
    active_only: bool = False,
) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        where = ["trade_date = :td"]
        if active_only:
            where.append("status = 'ACTIVE'")
        rows = db.execute(
            text(
                f"""
                SELECT {_TRADE_COLS}
                FROM kairos_trades
                WHERE {' AND '.join(where)}
                ORDER BY id DESC
                """
            ),
            {"td": trade_date},
        ).mappings().all()
        return [_serialize_row(dict(r)) for r in rows]
    finally:
        db.close()


def get_kairos_trade(trade_id: int) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(f"SELECT {_TRADE_COLS} FROM kairos_trades WHERE id = :tid"),
            {"tid": int(trade_id)},
        ).mappings().first()
        return _serialize_row(dict(row)) if row else None
    finally:
        db.close()


def update_kairos_trade_state(trade: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Persist updated trailing stop, +1% switch, or intrabar stop breach."""
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                f"""
                UPDATE kairos_trades
                SET status = :status,
                    peak_favorable_price = :peak,
                    profit_1pct_reached = :p1,
                    profit_1pct_at = COALESCE(:p1_at, profit_1pct_at),
                    trailing_mode = :tm,
                    active_stop = :stop,
                    stop_source = :src,
                    last_ema_5 = COALESCE(:e5, last_ema_5),
                    last_ema_9 = COALESCE(:e9, last_ema_9),
                    last_prev_1m_low = COALESCE(:pl, last_prev_1m_low),
                    last_prev_1m_high = COALESCE(:ph, last_prev_1m_high),
                    last_ltp = COALESCE(:ltp, last_ltp),
                    breach_price = COALESCE(:bp, breach_price),
                    breach_at = COALESCE(:bat, breach_at),
                    exit_reason = COALESCE(:er, exit_reason),
                    updated_at = NOW()
                WHERE id = :tid
                RETURNING {_TRADE_COLS}
                """
            ),
            {
                "tid": int(trade["id"]),
                "status": trade["status"],
                "peak": trade.get("peak_favorable_price"),
                "p1": bool(trade.get("profit_1pct_reached")),
                "p1_at": trade.get("profit_1pct_at"),
                "tm": trade.get("trailing_mode") or TRAIL_EMA5_PREV,
                "stop": trade.get("active_stop"),
                "src": trade.get("stop_source"),
                "e5": trade.get("last_ema_5"),
                "e9": trade.get("last_ema_9"),
                "pl": trade.get("last_prev_1m_low"),
                "ph": trade.get("last_prev_1m_high"),
                "ltp": trade.get("last_ltp"),
                "bp": trade.get("breach_price"),
                "bat": trade.get("breach_at"),
                "er": trade.get("exit_reason"),
            },
        ).mappings().first()
        db.commit()
        return _serialize_row(dict(row)) if row else None
    except Exception:
        db.rollback()
        logger.exception("kairos update_kairos_trade_state failed")
        raise
    finally:
        db.close()


def close_kairos_trade(
    trade_id: int,
    *,
    exit_price: Optional[float] = None,
    exit_reason: Optional[str] = None,
    exit_at: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Manually close/acknowledge a tracked PAPER or ACTUAL trade."""
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                f"""
                UPDATE kairos_trades
                SET status = :st,
                    exit_price = COALESCE(:ep, breach_price, last_ltp),
                    exit_at = COALESCE(:eat, NOW()),
                    exit_reason = COALESCE(:er, exit_reason, 'MANUAL_CLOSE'),
                    updated_at = NOW()
                WHERE id = :tid
                RETURNING {_TRADE_COLS}
                """
            ),
            {
                "tid": int(trade_id),
                "st": TRADE_STATUS_CLOSED,
                "ep": exit_price,
                "eat": exit_at,
                "er": exit_reason,
            },
        ).mappings().first()
        db.commit()
        return _serialize_row(dict(row)) if row else None
    except Exception:
        db.rollback()
        logger.exception("kairos close_kairos_trade failed")
        raise
    finally:
        db.close()
