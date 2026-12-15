"""PostgreSQL persistence for TWCTO Kairos (Stage 1 uploads + Stage 2 sessions, events, trades).

All Stage 2 schema changes are strictly additive (ALTER TABLE ... ADD COLUMN IF NOT EXISTS
+ new Stage 2 tables). Existing Stage 1 tables and columns are completely untouched.
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pytz
from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    S2_PREOPEN_QUALIFIED,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_CLOSED,
    TRAIL_EMA5_PREV,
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
    max_per_side INTEGER NOT NULL DEFAULT 6,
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
    signal_stage, armed_at, ready_at, ready_time_hhmm, ready_trigger_close,
    last_bar_time, updated_at
"""

_tables_ready = False


def ensure_tables() -> None:
    global _tables_ready
    if _tables_ready:
        return
    db = SessionLocal()
    try:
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
# Stage 1 Uploads (UNMODIFIED semantics)
# ---------------------------------------------------------------------------

def save_upload_batch(
    *,
    trade_date: date,
    filename: str,
    rows: List[Dict[str, Any]],
    uploaded_by: Optional[int] = None,
) -> Dict[str, Any]:
    """Replace trade_date rows atomically with newly uploaded CSV rows."""
    ensure_tables()
    bull_n = sum(1 for r in rows if r.get("bias") == BIAS_BULLISH)
    bear_n = sum(1 for r in rows if r.get("bias") == BIAS_BEARISH)
    db = SessionLocal()
    try:
        up = db.execute(
            text(
                """
                INSERT INTO kairos_uploads (
                    trade_date, filename, total_rows, bullish_count, bearish_count, uploaded_by
                ) VALUES (
                    :td, :fn, :tot, :bull, :bear, :uid
                )
                RETURNING id, trade_date, filename, total_rows, bullish_count, bearish_count, uploaded_by, uploaded_at
                """
            ),
            {
                "td": trade_date,
                "fn": (filename or "preopen.csv")[:255],
                "tot": len(rows),
                "bull": bull_n,
                "bear": bear_n,
                "uid": uploaded_by,
            },
        ).mappings().first()
        upload_id = int(up["id"])

        db.execute(
            text("DELETE FROM kairos_preopen_stocks WHERE trade_date = :td"),
            {"td": trade_date},
        )
        db.execute(
            text("DELETE FROM kairos_stage2_events WHERE trade_date = :td"),
            {"td": trade_date},
        )
        db.execute(
            text("DELETE FROM kairos_stage2_sessions WHERE trade_date = :td"),
            {"td": trade_date},
        )

        if rows:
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
                        "stage2_state": (
                            S2_PREOPEN_QUALIFIED
                            if r.get("stage2_selected")
                            else S2_PREOPEN_QUALIFIED
                        ),
                    }
                    for r in rows
                ],
            )
        db.commit()
        return _serialize_row(dict(up))
    except Exception:
        db.rollback()
        logger.exception("kairos save_upload_batch failed")
        raise
    finally:
        db.close()


def get_latest_upload(trade_date: date) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT id, trade_date, filename, total_rows, bullish_count, bearish_count,
                       uploaded_by, uploaded_at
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
    """Persist Stage 2 top-6 Bullish & top-6 Bearish candidate selection."""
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
                "reason": f"Promoted into top-6 display slot #{int(displayed_rank)} from Stage 1 rank #{int(stage1_rank)}",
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
                        signal_late = COALESCE(:signal_late, signal_late),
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


# Held DB sessions for advisory locks (must not close until unlock — locks are session-scoped).
_ADVISORY_LOCK_SESSIONS: Dict[int, Any] = {}
_ADVISORY_LOCK_GUARD = __import__("threading").Lock()


def try_advisory_lock(lock_key: int) -> bool:
    """Non-blocking Postgres session advisory lock (multi-worker cycle guard).

    The SQLAlchemy session is retained until ``advisory_unlock`` so the lock is not
    dropped when the connection returns to the pool.

    After a successful acquire we ``commit()`` immediately. Session-level advisory
    locks survive COMMIT, and committing avoids leaving the connection stuck in
    ``idle in transaction`` (which exhausts the app pool and hangs HTTP).
    """
    key = int(lock_key)
    with _ADVISORY_LOCK_GUARD:
        if key in _ADVISORY_LOCK_SESSIONS:
            return False
        db = SessionLocal()
        try:
            row = db.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": key}).scalar()
            if not row:
                db.rollback()
                db.close()
                return False
            # End the transaction; keep the same DBAPI connection/session for unlock.
            db.commit()
            _ADVISORY_LOCK_SESSIONS[key] = db
            return True
        except Exception:
            try:
                db.rollback()
            except Exception:
                pass
            try:
                db.close()
            except Exception:
                pass
            logger.debug("kairos try_advisory_lock failed", exc_info=True)
            return False


def advisory_unlock(lock_key: int) -> None:
    key = int(lock_key)
    with _ADVISORY_LOCK_GUARD:
        db = _ADVISORY_LOCK_SESSIONS.pop(key, None)
    if db is None:
        return
    try:
        db.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key})
        db.commit()
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        logger.debug("kairos advisory_unlock failed", exc_info=True)
    finally:
        try:
            db.close()
        except Exception:
            pass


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
            text(
                """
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
            ),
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
) -> Dict[str, Any]:
    """Atomically & idempotently freeze Stage 2 for ``trade_date``.

    If already frozen, preserves the original ``frozen_at`` and ``final_snapshot``.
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
                    freeze_trigger, freeze_reason, freeze_on_time, missed_freeze, updated_at
                ) VALUES (
                    :td, :bull, :bear, :mps, TRUE, :fat, CAST(:snap AS JSONB),
                    :ftrig, :frsn, :fot, :missed, NOW()
                )
                ON CONFLICT (trade_date) DO UPDATE
                SET frozen = TRUE,
                    frozen_at = COALESCE(kairos_stage2_sessions.frozen_at, EXCLUDED.frozen_at),
                    final_snapshot = COALESCE(kairos_stage2_sessions.final_snapshot, EXCLUDED.final_snapshot),
                    freeze_trigger = COALESCE(kairos_stage2_sessions.freeze_trigger, EXCLUDED.freeze_trigger),
                    freeze_reason = COALESCE(kairos_stage2_sessions.freeze_reason, EXCLUDED.freeze_reason),
                    freeze_on_time = COALESCE(kairos_stage2_sessions.freeze_on_time, EXCLUDED.freeze_on_time),
                    missed_freeze = COALESCE(kairos_stage2_sessions.missed_freeze, EXCLUDED.missed_freeze),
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
                        event_time, bar_time, price, vwap, candle_volume, reason
                    ) VALUES (
                        :td, :sym, :prev_st, :new_st,
                        :et, :bt, :px, :vwap, :vol, :rsn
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
                       event_time, bar_time, price, vwap, candle_volume, reason, created_at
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
