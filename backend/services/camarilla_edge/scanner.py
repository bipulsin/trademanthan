"""Scan active Master Setup symbols once per completed 5m candle (IST).

Signal / monitoring only — never places, modifies, or cancels broker orders.
Per-symbol errors are isolated. Restart-safe via full re-sim of completed bars
plus idempotent trade/signal upserts keyed by signal_time + setup.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
import pytz

from backend.services.camarilla_edge.config import (
    STATUS_ACTIVE,
    STATUS_CANCELLED,
    STATUS_CLOSED,
    STATUS_EXPIRED,
    STATUS_NO_SETUP,
    STATUS_PENDING,
    is_strategy_enabled,
    map_exit_reason,
    production_engine_config,
)
from backend.services.camarilla_edge.contracts import resolve_future
from backend.services.camarilla_edge.core.engine import Trade, simulate_live
from backend.services.camarilla_edge.core.indicators import prepare
from backend.services.camarilla_edge.data import fetch_futures_5m
from backend.services.camarilla_edge.master_setup import get_active_universe, get_current_config
from backend.services.camarilla_edge.persistence import (
    ensure_tables,
    upsert_scan_meta,
    upsert_signal_row,
    upsert_symbol_state,
    upsert_trade_row,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_scan_lock = threading.Lock()
_last_scan: Dict[str, Any] = {"at": None, "ok": None, "error": None}


def last_scan_info() -> Dict[str, Any]:
    return dict(_last_scan)


def _iso(ts) -> Optional[str]:
    if ts is None:
        return None
    t = pd.Timestamp(ts)
    if t.tzinfo is None:
        t = t.tz_localize("Asia/Kolkata")
    else:
        t = t.tz_convert("Asia/Kolkata")
    return t.isoformat()


def _trade_idem(symbol: str, setup: str, signal_time) -> str:
    return f"{symbol}|{setup}|{_iso(signal_time)}"


def _persist_closed_trade(
    trade: Trade,
    *,
    config_id: Optional[int],
    config_version: Optional[int],
    future_instrument_key: Optional[str],
) -> None:
    upsert_trade_row(
        {
            "config_id": config_id,
            "config_version": config_version,
            "trade_date": pd.Timestamp(trade.entry_time).tz_convert("Asia/Kolkata").date(),
            "symbol": trade.symbol,
            "future_symbol": trade.contract,
            "future_instrument_key": future_instrument_key,
            "lot_size": trade.lot_size,
            "setup": trade.setup,
            "direction": trade.direction,
            "status": STATUS_CLOSED,
            "signal_time": pd.Timestamp(trade.signal_time).to_pydatetime(),
            "entry_time": pd.Timestamp(trade.entry_time).to_pydatetime(),
            "exit_time": pd.Timestamp(trade.exit_time).to_pydatetime(),
            "entry_price": float(trade.entry_price),
            "exit_price": float(trade.exit_price),
            "stop": float(trade.stop),
            "target": float(trade.target),
            "exit_reason": map_exit_reason(trade.exit_reason),
            "quantity": int(trade.quantity),
            "gross_pnl": float(trade.gross_pnl),
            "costs": float(trade.costs),
            "net_pnl": float(trade.net_pnl),
            "hold_minutes": float(trade.hold_minutes),
            "levels_json": None,
            "idempotency_key": _trade_idem(trade.symbol, trade.setup, trade.signal_time),
        }
    )


def _persist_cancelled(
    cancelled,
    *,
    config_id: Optional[int],
    config_version: Optional[int],
) -> None:
    reason = map_exit_reason(cancelled.reason)
    status = STATUS_EXPIRED if cancelled.reason == "not_triggered" else STATUS_CANCELLED
    upsert_signal_row(
        {
            "config_id": config_id,
            "config_version": config_version,
            "trade_date": pd.Timestamp(cancelled.signal_time).tz_convert("Asia/Kolkata").date(),
            "symbol": cancelled.symbol,
            "future_symbol": cancelled.contract,
            "setup": cancelled.setup,
            "direction": "LONG" if "bull" in cancelled.setup else "SHORT",
            "status": status,
            "signal_time": pd.Timestamp(cancelled.signal_time).to_pydatetime(),
            "trigger_price": None,
            "stop": None,
            "target": None,
            "reason": reason,
            "levels_json": None,
            "idempotency_key": f"cancel|{_trade_idem(cancelled.symbol, cancelled.setup, cancelled.signal_time)}",
        }
    )


def _open_trade_payload(position: dict, *, symbol: str, contract: str, lot_size: int, cfg) -> dict:
    direction = "LONG" if position["direction"] == 1 else "SHORT"
    qty = int(lot_size) * int(cfg.lots)
    return {
        "symbol": symbol,
        "future_symbol": contract,
        "lot_size": lot_size,
        "setup": position["setup"],
        "direction": direction,
        "status": STATUS_ACTIVE,
        "signal_time": _iso(position["signal_time"]),
        "entry_time": _iso(position["entry_time"]),
        "entry_price": float(position["fill"]),
        "stop": float(position["stop"]),
        "target": float(position["target"]),
        "quantity": qty,
        "is_breakout": bool(position.get("is_breakout")),
    }


def _pending_payload(pending: dict, *, symbol: str, contract: str) -> dict:
    direction = "LONG" if pending["direction"] == 1 else "SHORT"
    return {
        "symbol": symbol,
        "future_symbol": contract,
        "setup": pending["setup"],
        "direction": direction,
        "status": STATUS_PENDING,
        "signal_time": _iso(pending["signal_time"]),
        "trigger": float(pending["trigger"]) if np.isfinite(pending.get("trigger", np.nan)) else None,
        "stop": float(pending["stop"]),
        "target": float(pending["target"]),
    }


def process_symbol(
    row: Dict[str, Any],
    *,
    config_id: Optional[int],
    config_version: Optional[int],
    force: bool = False,
) -> Dict[str, Any]:
    """Process one Master Setup symbol. Never raises to the caller."""
    symbol = str(row.get("symbol") or "").strip().upper()
    result: Dict[str, Any] = {"symbol": symbol, "ok": False}
    try:
        fut_sym = row.get("future_symbol")
        fut_key = row.get("future_instrument_key")
        lot = row.get("lot_size")
        # Always re-resolve current-month FUT (expiry rolls); never hardcode.
        resolved = resolve_future(symbol)
        if resolved:
            fut_sym = resolved["future_symbol"]
            fut_key = resolved["future_instrument_key"]
            lot = resolved.get("lot_size") or lot
        if not fut_key or not lot:
            upsert_symbol_state(
                {
                    "symbol": symbol,
                    "trade_date": datetime.now(IST).date(),
                    "future_symbol": fut_sym,
                    "future_instrument_key": fut_key,
                    "lot_size": lot,
                    "status": STATUS_NO_SETUP,
                    "last_processed_bar": None,
                    "last_error": "missing futures contract or lot size",
                    "open_trade_json": None,
                    "pending_json": None,
                    "levels_json": None,
                    "ltp": None,
                    "change_pct": None,
                    "last_bar_time": None,
                    "vwap": None,
                    "ema21": None,
                    "config_id": config_id,
                    "config_version": config_version,
                }
            )
            result["error"] = "contract resolve failed"
            return result

        bars = fetch_futures_5m(str(fut_key))
        if bars.empty:
            upsert_symbol_state(
                {
                    "symbol": symbol,
                    "trade_date": datetime.now(IST).date(),
                    "future_symbol": fut_sym,
                    "future_instrument_key": fut_key,
                    "lot_size": int(lot),
                    "status": STATUS_NO_SETUP,
                    "last_processed_bar": None,
                    "last_error": "no completed 5m bars",
                    "open_trade_json": None,
                    "pending_json": None,
                    "levels_json": None,
                    "ltp": None,
                    "change_pct": None,
                    "last_bar_time": None,
                    "vwap": None,
                    "ema21": None,
                    "config_id": config_id,
                    "config_version": config_version,
                }
            )
            result["error"] = "no bars"
            return result

        cfg = production_engine_config()
        prepared = prepare(bars, cfg)
        trades, cancelled, live = simulate_live(
            prepared,
            cfg,
            symbol=symbol,
            contract=str(fut_sym),
            lot_size=int(lot),
        )

        for t in trades:
            _persist_closed_trade(
                t,
                config_id=config_id,
                config_version=config_version,
                future_instrument_key=str(fut_key),
            )
        for c in cancelled:
            _persist_cancelled(c, config_id=config_id, config_version=config_version)

        open_payload = None
        pending_payload = None
        status = STATUS_NO_SETUP
        if live.position is not None:
            open_payload = _open_trade_payload(
                live.position, symbol=symbol, contract=str(fut_sym), lot_size=int(lot), cfg=cfg
            )
            status = STATUS_ACTIVE
            upsert_trade_row(
                {
                    "config_id": config_id,
                    "config_version": config_version,
                    "trade_date": pd.Timestamp(live.position["entry_time"]).tz_convert("Asia/Kolkata").date(),
                    "symbol": symbol,
                    "future_symbol": fut_sym,
                    "future_instrument_key": fut_key,
                    "lot_size": int(lot),
                    "setup": live.position["setup"],
                    "direction": open_payload["direction"],
                    "status": STATUS_ACTIVE,
                    "signal_time": pd.Timestamp(live.position["signal_time"]).to_pydatetime(),
                    "entry_time": pd.Timestamp(live.position["entry_time"]).to_pydatetime(),
                    "exit_time": None,
                    "entry_price": float(live.position["fill"]),
                    "exit_price": None,
                    "stop": float(live.position["stop"]),
                    "target": float(live.position["target"]),
                    "exit_reason": None,
                    "quantity": open_payload["quantity"],
                    "gross_pnl": None,
                    "costs": None,
                    "net_pnl": None,
                    "hold_minutes": None,
                    "levels_json": json.dumps(live.levels) if live.levels else None,
                    "idempotency_key": _trade_idem(symbol, live.position["setup"], live.position["signal_time"]),
                }
            )
            upsert_signal_row(
                {
                    "config_id": config_id,
                    "config_version": config_version,
                    "trade_date": pd.Timestamp(live.position["signal_time"]).tz_convert("Asia/Kolkata").date(),
                    "symbol": symbol,
                    "future_symbol": fut_sym,
                    "setup": live.position["setup"],
                    "direction": open_payload["direction"],
                    "status": STATUS_ACTIVE,
                    "signal_time": pd.Timestamp(live.position["signal_time"]).to_pydatetime(),
                    "trigger_price": None,
                    "stop": float(live.position["stop"]),
                    "target": float(live.position["target"]),
                    "reason": None,
                    "levels_json": json.dumps(live.levels) if live.levels else None,
                    "idempotency_key": f"sig|{_trade_idem(symbol, live.position['setup'], live.position['signal_time'])}",
                }
            )
        elif live.pending is not None:
            pending_payload = _pending_payload(live.pending, symbol=symbol, contract=str(fut_sym))
            status = STATUS_PENDING
            upsert_signal_row(
                {
                    "config_id": config_id,
                    "config_version": config_version,
                    "trade_date": pd.Timestamp(live.pending["signal_time"]).tz_convert("Asia/Kolkata").date(),
                    "symbol": symbol,
                    "future_symbol": fut_sym,
                    "setup": live.pending["setup"],
                    "direction": pending_payload["direction"],
                    "status": STATUS_PENDING,
                    "signal_time": pd.Timestamp(live.pending["signal_time"]).to_pydatetime(),
                    "trigger_price": pending_payload.get("trigger"),
                    "stop": float(live.pending["stop"]),
                    "target": float(live.pending["target"]),
                    "reason": None,
                    "levels_json": json.dumps(live.levels) if live.levels else None,
                    "idempotency_key": f"sig|{_trade_idem(symbol, live.pending['setup'], live.pending['signal_time'])}",
                }
            )

        # Change % vs session open when available
        change_pct = None
        ltp = live.last_close
        try:
            session = pd.Timestamp(live.last_bar_open).tz_convert("Asia/Kolkata").date()
            day = prepared.loc[prepared.index.date == session]
            if not day.empty and ltp is not None:
                day_open = float(day["open"].iloc[0])
                if day_open:
                    change_pct = round((float(ltp) - day_open) / day_open * 100.0, 3)
        except Exception:
            change_pct = None

        upsert_symbol_state(
            {
                "symbol": symbol,
                "trade_date": datetime.now(IST).date(),
                "future_symbol": fut_sym,
                "future_instrument_key": fut_key,
                "lot_size": int(lot),
                "status": status,
                "last_processed_bar": pd.Timestamp(live.last_bar_open).to_pydatetime() if live.last_bar_open is not None else None,
                "last_error": None,
                "open_trade_json": json.dumps(open_payload) if open_payload else None,
                "pending_json": json.dumps(pending_payload) if pending_payload else None,
                "levels_json": json.dumps(live.levels) if live.levels else None,
                "ltp": ltp,
                "change_pct": change_pct,
                "last_bar_time": pd.Timestamp(live.last_bar_open).to_pydatetime() if live.last_bar_open is not None else None,
                "vwap": live.last_vwap,
                "ema21": live.last_ema21,
                "config_id": config_id,
                "config_version": config_version,
            }
        )
        result.update(
            {
                "ok": True,
                "status": status,
                "trades": len(trades),
                "cancelled": len(cancelled),
                "ltp": ltp,
                "force": force,
            }
        )
        return result
    except Exception as exc:
        logger.exception("camarilla_edge process_symbol failed %s", symbol)
        try:
            upsert_symbol_state(
                {
                    "symbol": symbol,
                    "trade_date": datetime.now(IST).date(),
                    "future_symbol": row.get("future_symbol"),
                    "future_instrument_key": row.get("future_instrument_key"),
                    "lot_size": row.get("lot_size"),
                    "status": STATUS_NO_SETUP,
                    "last_processed_bar": None,
                    "last_error": str(exc)[:500],
                    "open_trade_json": None,
                    "pending_json": None,
                    "levels_json": None,
                    "ltp": None,
                    "change_pct": None,
                    "last_bar_time": None,
                    "vwap": None,
                    "ema21": None,
                    "config_id": config_id,
                    "config_version": config_version,
                }
            )
        except Exception:
            pass
        result["error"] = str(exc)
        return result


def run_scan(*, force: bool = False) -> Dict[str, Any]:
    """Scan all active Master Setup symbols. No-op when strategy disabled (unless force for admin)."""
    ensure_tables()
    if not force and not is_strategy_enabled():
        info = {
            "ok": True,
            "skipped": True,
            "reason": "strategy disabled",
            "at": datetime.now(IST).isoformat(),
        }
        _last_scan.update(info)
        return info

    if not _scan_lock.acquire(blocking=False):
        return {"ok": False, "skipped": True, "reason": "scan already running"}

    try:
        cfg = get_current_config()
        universe = get_active_universe()
        # Deactivated symbols with an ACTIVE trade must keep monitoring until exit.
        from backend.services.camarilla_edge.persistence import list_symbol_states

        extras = []
        active_syms = {u["symbol"] for u in universe}
        for st in list_symbol_states():
            if st.get("status") == STATUS_ACTIVE and st.get("symbol") not in active_syms:
                extras.append(
                    {
                        "symbol": st["symbol"],
                        "future_symbol": st.get("future_symbol"),
                        "future_instrument_key": st.get("future_instrument_key"),
                        "lot_size": st.get("lot_size"),
                    }
                )
        rows = list(universe) + extras
        config_id = cfg["id"] if cfg else None
        config_version = cfg["version"] if cfg else None
        results = []
        for row in rows:
            results.append(
                process_symbol(
                    row,
                    config_id=config_id,
                    config_version=config_version,
                    force=force,
                )
            )
        ok_n = sum(1 for r in results if r.get("ok"))
        payload = {
            "ok": True,
            "skipped": False,
            "symbols_scanned": len(results),
            "symbols_ok": ok_n,
            "results": results,
            "at": datetime.now(IST).isoformat(),
            "config_id": config_id,
            "config_version": config_version,
            "enabled": is_strategy_enabled(),
        }
        upsert_scan_meta(ok=True, symbols_scanned=len(results), meta={"ok": ok_n})
        _last_scan.update({"at": payload["at"], "ok": True, "error": None, **payload})
        return payload
    except Exception as exc:
        logger.exception("camarilla_edge run_scan failed")
        upsert_scan_meta(ok=False, error=str(exc)[:500])
        _last_scan.update({"at": datetime.now(IST).isoformat(), "ok": False, "error": str(exc)})
        return {"ok": False, "error": str(exc)}
    finally:
        _scan_lock.release()
