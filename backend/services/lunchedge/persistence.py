"""DDL + CRUD for LunchEdge tables."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.lunchedge.config import LunchEdgeConfig
from backend.services.lunchedge.lot_sizes import ensure_lot_table
from backend.services.lunchedge.pdf_import import UniverseRecord

logger = logging.getLogger(__name__)


def ensure_tables() -> None:
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_universe (
                    id SERIAL PRIMARY KEY,
                    trade_date DATE NOT NULL,
                    symbol VARCHAR(64) NOT NULL,
                    trade_direction VARCHAR(16) NOT NULL,
                    source_file TEXT,
                    source_type VARCHAR(8) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE (trade_date, symbol, trade_direction)
                )
                """
            )
        )
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_config (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(64) NOT NULL UNIQUE DEFAULT 'default',
                    config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_backtest_runs (
                    id SERIAL PRIMARY KEY,
                    run_id VARCHAR(64) NOT NULL UNIQUE,
                    status VARCHAR(32) NOT NULL DEFAULT 'pending',
                    progress NUMERIC(5,2) NOT NULL DEFAULT 0,
                    message TEXT,
                    config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                    import_report JSONB,
                    summary_json JSONB,
                    error TEXT,
                    started_at TIMESTAMPTZ,
                    finished_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_backtest_trades (
                    id SERIAL PRIMARY KEY,
                    run_id VARCHAR(64) NOT NULL,
                    trade_date DATE,
                    symbol VARCHAR(64),
                    direction VARCHAR(16),
                    trade_type VARCHAR(16),
                    entry_date DATE,
                    entry_time TEXT,
                    entry_price NUMERIC,
                    exit_date DATE,
                    exit_time TEXT,
                    exit_price NUMERIC,
                    quantity INTEGER,
                    historical_lot_size INTEGER,
                    reference_high NUMERIC,
                    reference_low NUMERIC,
                    reference_open NUMERIC,
                    reference_close NUMERIC,
                    reference_volume NUMERIC,
                    stop_loss NUMERIC,
                    target NUMERIC,
                    risk_reward NUMERIC,
                    exit_reason TEXT,
                    gross_pnl NUMERIC,
                    charges NUMERIC,
                    net_pnl NUMERIC,
                    net_return_pct NUMERIC,
                    holding_duration_minutes NUMERIC,
                    data_quality_status TEXT,
                    outcome TEXT,
                    payload_json JSONB,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_backtest_metrics (
                    id SERIAL PRIMARY KEY,
                    run_id VARCHAR(64) NOT NULL UNIQUE,
                    metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_universe_date ON lunchedge_universe (trade_date)"))
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_universe_sym ON lunchedge_universe (symbol)"))
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_trades_run ON lunchedge_backtest_trades (run_id)"))
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_trades_sym ON lunchedge_backtest_trades (symbol)"))
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_trades_date ON lunchedge_backtest_trades (trade_date)"))
        db.execute(text("CREATE INDEX IF NOT EXISTS idx_le_runs_status ON lunchedge_backtest_runs (status)"))
        ensure_lot_table(db)
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("lunchedge ensure_tables failed")
        raise
    finally:
        db.close()


def replace_universe(records: List[UniverseRecord], *, clear: bool = True) -> int:
    ensure_tables()
    db = SessionLocal()
    try:
        if clear:
            db.execute(text("DELETE FROM lunchedge_universe"))
        n = 0
        for r in records:
            db.execute(
                text(
                    """
                    INSERT INTO lunchedge_universe
                        (trade_date, symbol, trade_direction, source_file, source_type)
                    VALUES (:td, :sym, :dir, :sf, :st)
                    ON CONFLICT (trade_date, symbol, trade_direction) DO UPDATE SET
                        source_file = EXCLUDED.source_file,
                        source_type = EXCLUDED.source_type
                    """
                ),
                {
                    "td": r.trade_date,
                    "sym": r.symbol,
                    "dir": r.trade_direction,
                    "sf": r.source_file,
                    "st": r.source_type,
                },
            )
            n += 1
        db.commit()
        return n
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def load_universe(
    *,
    direction: Optional[str] = None,
    start: Optional[date] = None,
    end: Optional[date] = None,
) -> List[UniverseRecord]:
    ensure_tables()
    db = SessionLocal()
    try:
        clauses = ["1=1"]
        params: Dict[str, Any] = {}
        if direction:
            clauses.append("trade_direction = :dir")
            params["dir"] = direction.upper()
        if start:
            clauses.append("trade_date >= :start")
            params["start"] = start
        if end:
            clauses.append("trade_date <= :end")
            params["end"] = end
        rows = db.execute(
            text(
                f"""
                SELECT trade_date, symbol, trade_direction, source_file, source_type
                FROM lunchedge_universe
                WHERE {' AND '.join(clauses)}
                ORDER BY trade_date, symbol
                """
            ),
            params,
        ).mappings().all()
        return [
            UniverseRecord(
                trade_date=r["trade_date"],
                symbol=r["symbol"],
                trade_direction=r["trade_direction"],
                source_file=r["source_file"] or "",
                source_type=r["source_type"],
            )
            for r in rows
        ]
    finally:
        db.close()


def universe_summary() -> Dict[str, Any]:
    ensure_tables()
    db = SessionLocal()
    try:
        total = db.execute(text("SELECT COUNT(*) AS c FROM lunchedge_universe")).scalar() or 0
        bull = db.execute(
            text("SELECT COUNT(*) AS c FROM lunchedge_universe WHERE source_type='BULL'")
        ).scalar() or 0
        bear = db.execute(
            text("SELECT COUNT(*) AS c FROM lunchedge_universe WHERE source_type='BEAR'")
        ).scalar() or 0
        symbols = db.execute(text("SELECT COUNT(DISTINCT symbol) FROM lunchedge_universe")).scalar() or 0
        dates = db.execute(text("SELECT COUNT(DISTINCT trade_date) FROM lunchedge_universe")).scalar() or 0
        return {
            "total_records": int(total),
            "bull_records": int(bull),
            "bear_records": int(bear),
            "unique_symbols": int(symbols),
            "unique_trading_dates": int(dates),
            "import_status": "ready" if total else "empty",
        }
    finally:
        db.close()


def get_config(name: str = "default") -> LunchEdgeConfig:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text("SELECT config_json FROM lunchedge_config WHERE name=:n"),
            {"n": name},
        ).mappings().first()
        if not row:
            cfg = LunchEdgeConfig()
            save_config(cfg, name=name)
            return cfg
        raw = row["config_json"]
        if isinstance(raw, str):
            raw = json.loads(raw)
        return LunchEdgeConfig.from_dict(raw or {})
    finally:
        db.close()


def save_config(cfg: LunchEdgeConfig, name: str = "default") -> LunchEdgeConfig:
    ensure_tables()
    db = SessionLocal()
    try:
        payload = json.dumps(cfg.to_dict())
        db.execute(
            text(
                """
                INSERT INTO lunchedge_config (name, config_json, updated_at)
                VALUES (:n, CAST(:j AS jsonb), NOW())
                ON CONFLICT (name) DO UPDATE SET
                    config_json = EXCLUDED.config_json,
                    updated_at = NOW()
                """
            ),
            {"n": name, "j": payload},
        )
        db.commit()
        return cfg
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def create_run(config: LunchEdgeConfig) -> str:
    ensure_tables()
    run_id = f"le_{uuid.uuid4().hex[:16]}"
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO lunchedge_backtest_runs
                    (run_id, status, progress, message, config_json, started_at)
                VALUES (:rid, 'pending', 0, 'Queued', CAST(:cfg AS jsonb), NOW())
                """
            ),
            {"rid": run_id, "cfg": json.dumps(config.to_dict())},
        )
        db.commit()
        return run_id
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def update_run(
    run_id: str,
    *,
    status: Optional[str] = None,
    progress: Optional[float] = None,
    message: Optional[str] = None,
    import_report: Optional[Dict[str, Any]] = None,
    summary_json: Optional[Dict[str, Any]] = None,
    error: Optional[str] = None,
    finished: bool = False,
) -> None:
    db = SessionLocal()
    try:
        sets = ["progress = COALESCE(:progress, progress)"]
        params: Dict[str, Any] = {"rid": run_id, "progress": progress}
        if status is not None:
            sets.append("status = :status")
            params["status"] = status
        if message is not None:
            sets.append("message = :message")
            params["message"] = message
        if import_report is not None:
            sets.append("import_report = CAST(:imp AS jsonb)")
            params["imp"] = json.dumps(import_report)
        if summary_json is not None:
            sets.append("summary_json = CAST(:sum AS jsonb)")
            params["sum"] = json.dumps(summary_json)
        if error is not None:
            sets.append("error = :error")
            params["error"] = error
        if finished:
            sets.append("finished_at = NOW()")
        db.execute(
            text(f"UPDATE lunchedge_backtest_runs SET {', '.join(sets)} WHERE run_id=:rid"),
            params,
        )
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def get_run(run_id: str) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT run_id, status, progress, message, config_json, import_report,
                       summary_json, error, started_at, finished_at, created_at
                FROM lunchedge_backtest_runs WHERE run_id=:rid
                """
            ),
            {"rid": run_id},
        ).mappings().first()
        return dict(row) if row else None
    finally:
        db.close()


def latest_run() -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT run_id, status, progress, message, config_json, import_report,
                       summary_json, error, started_at, finished_at, created_at
                FROM lunchedge_backtest_runs
                ORDER BY created_at DESC
                LIMIT 1
                """
            )
        ).mappings().first()
        return dict(row) if row else None
    finally:
        db.close()


def clear_run_trades(run_id: str) -> None:
    db = SessionLocal()
    try:
        db.execute(text("DELETE FROM lunchedge_backtest_trades WHERE run_id=:rid"), {"rid": run_id})
        db.execute(text("DELETE FROM lunchedge_backtest_metrics WHERE run_id=:rid"), {"rid": run_id})
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def persist_trades(run_id: str, trades: List[Dict[str, Any]]) -> None:
    db = SessionLocal()
    try:
        for t in trades:
            db.execute(
                text(
                    """
                    INSERT INTO lunchedge_backtest_trades (
                        run_id, trade_date, symbol, direction, trade_type,
                        entry_date, entry_time, entry_price,
                        exit_date, exit_time, exit_price,
                        quantity, historical_lot_size,
                        reference_high, reference_low, reference_open, reference_close, reference_volume,
                        stop_loss, target, risk_reward, exit_reason,
                        gross_pnl, charges, net_pnl, net_return_pct,
                        holding_duration_minutes, data_quality_status, outcome, payload_json
                    ) VALUES (
                        :run_id, :trade_date, :symbol, :direction, :trade_type,
                        :entry_date, :entry_time, :entry_price,
                        :exit_date, :exit_time, :exit_price,
                        :quantity, :historical_lot_size,
                        :reference_high, :reference_low, :reference_open, :reference_close, :reference_volume,
                        :stop_loss, :target, :risk_reward, :exit_reason,
                        :gross_pnl, :charges, :net_pnl, :net_return_pct,
                        :holding_duration_minutes, :data_quality_status, :outcome, CAST(:payload AS jsonb)
                    )
                    """
                ),
                {
                    "run_id": run_id,
                    "trade_date": t.get("trade_date"),
                    "symbol": t.get("symbol"),
                    "direction": t.get("direction"),
                    "trade_type": t.get("trade_type"),
                    "entry_date": t.get("entry_date"),
                    "entry_time": t.get("entry_time"),
                    "entry_price": t.get("entry_price"),
                    "exit_date": t.get("exit_date"),
                    "exit_time": t.get("exit_time"),
                    "exit_price": t.get("exit_price"),
                    "quantity": t.get("quantity"),
                    "historical_lot_size": t.get("historical_lot_size") or t.get("quantity"),
                    "reference_high": t.get("reference_high"),
                    "reference_low": t.get("reference_low"),
                    "reference_open": t.get("reference_open"),
                    "reference_close": t.get("reference_close"),
                    "reference_volume": t.get("reference_volume"),
                    "stop_loss": t.get("stop_loss"),
                    "target": t.get("target"),
                    "risk_reward": t.get("risk_reward"),
                    "exit_reason": t.get("exit_reason"),
                    "gross_pnl": t.get("gross_pnl"),
                    "charges": t.get("charges"),
                    "net_pnl": t.get("net_pnl"),
                    "net_return_pct": t.get("net_return_pct"),
                    "holding_duration_minutes": t.get("holding_duration_minutes"),
                    "data_quality_status": t.get("data_quality_status"),
                    "outcome": t.get("outcome"),
                    "payload": json.dumps(t, default=str),
                },
            )
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def save_metrics(run_id: str, metrics: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO lunchedge_backtest_metrics (run_id, metrics_json, updated_at)
                VALUES (:rid, CAST(:m AS jsonb), NOW())
                ON CONFLICT (run_id) DO UPDATE SET
                    metrics_json = EXCLUDED.metrics_json,
                    updated_at = NOW()
                """
            ),
            {"rid": run_id, "m": json.dumps(metrics, default=str)},
        )
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def get_metrics(run_id: str) -> Optional[Dict[str, Any]]:
    db = SessionLocal()
    try:
        row = db.execute(
            text("SELECT metrics_json FROM lunchedge_backtest_metrics WHERE run_id=:rid"),
            {"rid": run_id},
        ).mappings().first()
        if not row:
            return None
        m = row["metrics_json"]
        if isinstance(m, str):
            m = json.loads(m)
        return m
    finally:
        db.close()


def query_trades(
    run_id: str,
    *,
    direction: Optional[str] = None,
    symbol: Optional[str] = None,
    trade_type: Optional[str] = None,
    outcome: Optional[str] = None,
    month: Optional[int] = None,
    year: Optional[int] = None,
    start: Optional[date] = None,
    end: Optional[date] = None,
    page: int = 1,
    page_size: int = 50,
    sort_by: str = "trade_date",
    sort_dir: str = "desc",
) -> Dict[str, Any]:
    ensure_tables()
    allowed_sort = {
        "trade_date",
        "symbol",
        "direction",
        "trade_type",
        "entry_price",
        "exit_price",
        "gross_pnl",
        "net_pnl",
        "net_return_pct",
    }
    if sort_by not in allowed_sort:
        sort_by = "trade_date"
    sort_dir = "ASC" if str(sort_dir).lower() == "asc" else "DESC"

    clauses = ["run_id = :rid"]
    params: Dict[str, Any] = {"rid": run_id}
    if direction and direction.upper() != "ALL":
        clauses.append("direction = :direction")
        params["direction"] = direction.upper()
    if symbol and symbol.upper() != "ALL":
        clauses.append("symbol = :symbol")
        params["symbol"] = symbol.upper()
    if trade_type and trade_type.upper() != "ALL":
        clauses.append("trade_type = :trade_type")
        params["trade_type"] = trade_type.upper()
    if outcome:
        ou = outcome.upper()
        if ou == "PROFITABLE":
            clauses.append("net_pnl > 0")
        elif ou in ("LOSS", "LOSS-MAKING", "LOSS_MAKING"):
            clauses.append("net_pnl < 0")
    if month:
        clauses.append("EXTRACT(MONTH FROM trade_date) = :month")
        params["month"] = int(month)
    if year:
        clauses.append("EXTRACT(YEAR FROM trade_date) = :year")
        params["year"] = int(year)
    if start:
        clauses.append("trade_date >= :start")
        params["start"] = start
    if end:
        clauses.append("trade_date <= :end")
        params["end"] = end

    where = " AND ".join(clauses)
    page = max(1, int(page or 1))
    page_size = max(1, min(500, int(page_size or 50)))
    offset = (page - 1) * page_size

    db = SessionLocal()
    try:
        total = db.execute(
            text(f"SELECT COUNT(*) FROM lunchedge_backtest_trades WHERE {where}"),
            params,
        ).scalar() or 0
        rows = db.execute(
            text(
                f"""
                SELECT *
                FROM lunchedge_backtest_trades
                WHERE {where}
                ORDER BY {sort_by} {sort_dir}, id ASC
                LIMIT :lim OFFSET :off
                """
            ),
            {**params, "lim": page_size, "off": offset},
        ).mappings().all()
        items = []
        for r in rows:
            d = dict(r)
            for k, v in list(d.items()):
                if isinstance(v, (datetime, date)):
                    d[k] = v.isoformat()
                elif hasattr(v, "__float__") and k not in ("id", "quantity", "historical_lot_size"):
                    try:
                        d[k] = float(v) if v is not None else None
                    except Exception:
                        pass
            items.append(d)
        return {
            "total": int(total),
            "page": page,
            "page_size": page_size,
            "items": items,
        }
    finally:
        db.close()


def list_trade_symbols(run_id: str) -> List[str]:
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT DISTINCT symbol FROM lunchedge_backtest_trades
                WHERE run_id=:rid AND symbol IS NOT NULL
                ORDER BY symbol
                """
            ),
            {"rid": run_id},
        ).fetchall()
        return [r[0] for r in rows]
    finally:
        db.close()
