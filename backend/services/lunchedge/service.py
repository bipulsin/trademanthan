"""LunchEdge orchestration: import, backtest runs, analytics."""

from __future__ import annotations

import logging
import traceback
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional

from backend.services.lunchedge.analytics import classify_results, compute_metrics, serialize_trade
from backend.services.lunchedge.config import LunchEdgeConfig, STATUS_EXECUTED
from backend.services.lunchedge.engine import run_universe_backtest, simulate_setup
from backend.services.lunchedge.lot_sizes import resolve_lot_size
from backend.services.lunchedge.pdf_import import parse_universe_pdf, rows_to_records
from backend.services.lunchedge import persistence as db

logger = logging.getLogger(__name__)

DEFAULT_PDF = Path(__file__).resolve().parents[3] / "data" / "lunchedge" / "Backtest_LunchEdge.pdf"


def bootstrap() -> None:
    db.ensure_tables()
    # Auto-import bundled PDF if universe empty.
    summary = db.universe_summary()
    if summary.get("total_records", 0) == 0 and DEFAULT_PDF.exists():
        try:
            import_default_pdf()
        except Exception:
            logger.exception("LunchEdge auto-import of default PDF failed")


def import_default_pdf() -> Dict[str, Any]:
    return import_pdf_path(DEFAULT_PDF)


def import_pdf_path(path: Path | str) -> Dict[str, Any]:
    path = Path(path)
    report = parse_universe_pdf(path)
    records = rows_to_records(report.rows)
    n = db.replace_universe(records, clear=True)
    out = report.as_dict()
    out["persisted"] = n
    out["source_file"] = path.name
    return out


def import_pdf_bytes(raw: bytes, *, filename: str = "upload.pdf") -> Dict[str, Any]:
    report = parse_universe_pdf(raw, source_file=filename)
    records = rows_to_records(report.rows)
    n = db.replace_universe(records, clear=True)
    out = report.as_dict()
    out["persisted"] = n
    out["source_file"] = filename
    return out


def get_overview() -> Dict[str, Any]:
    bootstrap()
    cfg = db.get_config()
    uni = db.universe_summary()
    latest = db.latest_run()
    return {
        "strategy": {
            "name": "LunchEdge",
            "type": "Reversal",
            "universe": "NSE F&O stocks from historical BULL/BEAR CSV/PDF",
            "reference_timeframe": "30 minutes",
            "reference_candle": "1:15 PM – 1:45 PM IST",
            "intraday_entry_cutoff": "3:00 PM IST",
            "intraday_square_off": "3:15 PM IST",
            "btst_exit_default": "11:00 AM IST",
        },
        "config": cfg.to_dict(),
        "universe": uni,
        "latest_run": _serialize_run(latest) if latest else None,
    }


def update_config(payload: Dict[str, Any]) -> Dict[str, Any]:
    bootstrap()
    current = db.get_config().to_dict()
    current.update({k: v for k, v in (payload or {}).items() if v is not None})
    # Default / migrate to Upstox when unset.
    if not current.get("data_provider"):
        current["data_provider"] = "upstox"
    cfg = LunchEdgeConfig.from_dict(current)
    db.save_config(cfg)
    return cfg.to_dict()


def start_backtest(
    *,
    config_overrides: Optional[Dict[str, Any]] = None,
    background_tasks=None,
) -> Dict[str, Any]:
    bootstrap()
    cfg = db.get_config()
    if config_overrides:
        merged = cfg.to_dict()
        merged.update({k: v for k, v in config_overrides.items() if v is not None})
        cfg = LunchEdgeConfig.from_dict(merged)
        db.save_config(cfg)

    run_id = db.create_run(cfg)

    if background_tasks is not None:
        background_tasks.add_task(execute_backtest_run, run_id)
    else:
        execute_backtest_run(run_id)

    return {"run_id": run_id, "status": "pending"}


def execute_backtest_run(run_id: str) -> None:
    try:
        db.update_run(run_id, status="running", progress=1, message="Loading universe…")
        run = db.get_run(run_id)
        cfg_raw = run.get("config_json") if run else {}
        if isinstance(cfg_raw, str):
            import json

            cfg_raw = json.loads(cfg_raw)
        cfg = LunchEdgeConfig.from_dict(cfg_raw or {})

        # Ensure universe present
        uni_sum = db.universe_summary()
        if uni_sum.get("total_records", 0) == 0 and DEFAULT_PDF.exists():
            imp = import_default_pdf()
            db.update_run(run_id, import_report=imp, message="Imported default PDF universe")
        else:
            db.update_run(run_id, import_report=uni_sum)

        rows = db.load_universe()
        universe_dicts = [
            {
                "trade_date": r.trade_date,
                "symbol": r.symbol,
                "trade_direction": r.trade_direction,
                "source_type": r.source_type,
                "source_file": r.source_file,
            }
            for r in rows
        ]

        db.clear_run_trades(run_id)

        def progress_cb(done: int, total: int, sym: str) -> None:
            pct = round((done / max(total, 1)) * 100.0, 2)
            db.update_run(
                run_id,
                progress=pct,
                message=f"Simulating {done}/{total}: {sym}",
            )

        results = run_universe_backtest(
            universe_dicts,
            lot_resolver=resolve_lot_size,
            cfg=cfg.to_dict(),
            progress_cb=progress_cb,
        )

        classification = classify_results(results)
        executed_raw = [r for r in results if r.get("status") == STATUS_EXECUTED]
        # Persist executed trades + non-executed status rows as audit (optional: only executed)
        serialized = [serialize_trade(r) for r in results]
        executed_serialized = [s for s in serialized if s.get("status") == STATUS_EXECUTED]
        db.persist_trades(run_id, executed_serialized)

        metrics = compute_metrics(executed_serialized)
        metrics["import_and_execution"] = {
            **classification,
            "universe_records": len(universe_dicts),
        }
        # Also keep non-executed summary counts
        metrics["setups"] = classification
        db.save_metrics(run_id, metrics)

        summary = {
            "metrics": {
                k: metrics[k]
                for k in metrics
                if k not in ("charts",)
            },
            "setups": classification,
            "executed": len(executed_raw),
        }
        db.update_run(
            run_id,
            status="completed",
            progress=100,
            message=f"Completed: {len(executed_raw)} trades",
            summary_json=summary,
            finished=True,
        )
    except Exception as exc:
        logger.exception("LunchEdge backtest %s failed", run_id)
        db.update_run(
            run_id,
            status="failed",
            message="Backtest failed",
            error=f"{exc}\n{traceback.format_exc()[-2000:]}",
            finished=True,
        )


def get_run_status(run_id: str) -> Dict[str, Any]:
    bootstrap()
    run = db.get_run(run_id)
    if not run:
        return {"error": "not_found", "run_id": run_id}
    return _serialize_run(run)


def get_latest_status() -> Dict[str, Any]:
    bootstrap()
    run = db.latest_run()
    if not run:
        return {"status": "none"}
    return _serialize_run(run)


def get_analytics(run_id: Optional[str] = None, *, filters: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    bootstrap()
    if not run_id:
        latest = db.latest_run()
        if not latest:
            return {"error": "no_runs"}
        run_id = latest["run_id"]

    run = db.get_run(run_id)
    if not run:
        return {"error": "not_found", "run_id": run_id}

    filters = filters or {}
    page = int(filters.get("page") or 1)
    page_size = int(filters.get("page_size") or 50)

    # For filtered KPIs, pull all matching trades (cap at 10k) then aggregate.
    all_matching = db.query_trades(
        run_id,
        direction=filters.get("direction"),
        symbol=filters.get("symbol"),
        trade_type=filters.get("trade_type"),
        outcome=filters.get("outcome"),
        month=filters.get("month"),
        year=filters.get("year"),
        start=_parse_date(filters.get("start")),
        end=_parse_date(filters.get("end")),
        page=1,
        page_size=10000,
        sort_by=filters.get("sort_by") or "trade_date",
        sort_dir=filters.get("sort_dir") or "desc",
    )
    items = all_matching.get("items") or []
    # Mark as executed for metrics
    for it in items:
        it.setdefault("status", STATUS_EXECUTED)
    metrics = compute_metrics(items)

    page_data = db.query_trades(
        run_id,
        direction=filters.get("direction"),
        symbol=filters.get("symbol"),
        trade_type=filters.get("trade_type"),
        outcome=filters.get("outcome"),
        month=filters.get("month"),
        year=filters.get("year"),
        start=_parse_date(filters.get("start")),
        end=_parse_date(filters.get("end")),
        page=page,
        page_size=page_size,
        sort_by=filters.get("sort_by") or "trade_date",
        sort_dir=filters.get("sort_dir") or "desc",
    )

    stored = db.get_metrics(run_id) or {}
    return {
        "run": _serialize_run(run),
        "metrics": metrics,
        "setups": (stored.get("setups") or stored.get("import_and_execution") or {}),
        "trades": page_data,
        "symbols": db.list_trade_symbols(run_id),
    }


def get_trade_detail(run_id: str, trade_id: int) -> Dict[str, Any]:
    bootstrap()
    from sqlalchemy import text
    from backend.database import SessionLocal

    session = SessionLocal()
    try:
        row = session.execute(
            text("SELECT * FROM lunchedge_backtest_trades WHERE run_id=:rid AND id=:tid"),
            {"rid": run_id, "tid": trade_id},
        ).mappings().first()
        if not row:
            return {"error": "not_found"}
        trade = dict(row)
        # Attach bars for chart if possible
        try:
            from backend.services.lunchedge.candles import fetch_equity_bars
            from backend.services.lunchedge.calendar_util import next_trading_day

            sym = trade.get("symbol")
            td = trade.get("trade_date")
            if isinstance(td, str):
                td = date.fromisoformat(td[:10])
            nxt = next_trading_day(td)
            bars = fetch_equity_bars(sym, start=td, end=nxt, interval="5m")
            trade["bars"] = [
                {
                    "t": b["timestamp"].isoformat(),
                    "o": b["open"],
                    "h": b["high"],
                    "l": b["low"],
                    "c": b["close"],
                    "v": b.get("volume"),
                }
                for b in bars
            ]
        except Exception:
            logger.debug("trade chart bars unavailable", exc_info=True)
            trade["bars"] = []
        return {"trade": _jsonable(trade)}
    finally:
        session.close()


def export_trades_csv(run_id: str) -> str:
    data = db.query_trades(run_id, page=1, page_size=10000)
    items = data.get("items") or []
    cols = [
        "trade_date",
        "symbol",
        "direction",
        "trade_type",
        "reference_high",
        "reference_low",
        "entry_date",
        "entry_time",
        "entry_price",
        "stop_loss",
        "target",
        "quantity",
        "exit_date",
        "exit_time",
        "exit_price",
        "exit_reason",
        "gross_pnl",
        "charges",
        "net_pnl",
        "net_return_pct",
    ]
    lines = [",".join(cols)]
    for it in items:
        lines.append(",".join(_csv_cell(it.get(c)) for c in cols))
    return "\n".join(lines) + "\n"


def _csv_cell(v: Any) -> str:
    if v is None:
        return ""
    s = str(v)
    if any(ch in s for ch in [",", '"', "\n"]):
        return '"' + s.replace('"', '""') + '"'
    return s


def _parse_date(s: Any) -> Optional[date]:
    if not s:
        return None
    try:
        return date.fromisoformat(str(s)[:10])
    except Exception:
        return None


def _serialize_run(run: Dict[str, Any]) -> Dict[str, Any]:
    out = _jsonable(dict(run))
    return out


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, (date,)):
        return obj.isoformat()
    if hasattr(obj, "isoformat"):
        try:
            return obj.isoformat()
        except Exception:
            return str(obj)
    return obj
