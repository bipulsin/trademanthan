"""Dashboard / API payloads for TWCTO Camarilla Edge."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pandas as pd
import pytz

from backend.services.camarilla_edge.config import (
    STATUS_ACTIVE,
    STATUS_PENDING,
    ProductionConfig,
    is_strategy_enabled,
    production_engine_config,
)
from backend.services.camarilla_edge.core.indicators import prepare
from backend.services.camarilla_edge.data import fetch_futures_5m
from backend.services.camarilla_edge.master_setup import get_active_universe, get_current_config
from backend.services.camarilla_edge.persistence import (
    fetch_trades,
    get_scan_meta,
    get_symbol_state,
    list_symbol_states,
    trade_stats_today,
)
from backend.services.camarilla_edge.scanner import last_scan_info

IST = pytz.timezone("Asia/Kolkata")


def _card_sort_key(card: Dict[str, Any]) -> tuple:
    """Active trade > new BUY/SELL > pending breakthrough > scanning > unavailable."""
    status = card.get("status") or ""
    direction = (card.get("direction") or card.get("trade", {}) or {}).get("direction") if isinstance(card.get("trade"), dict) else card.get("direction")
    trade = card.get("trade") or {}
    pending = card.get("pending") or {}
    if status == STATUS_ACTIVE or trade.get("status") == STATUS_ACTIVE:
        return (0, card.get("symbol") or "")
    if status in ("CLOSED",) and card.get("fresh_signal"):
        side = 0 if (direction or "").upper() == "BUY" or (direction or "").upper() == "LONG" else 1
        return (1, side, card.get("symbol") or "")
    if status == STATUS_PENDING or pending:
        return (2, card.get("symbol") or "")
    if card.get("available"):
        return (3, card.get("symbol") or "")
    return (4, card.get("symbol") or "")


def build_card(row: Dict[str, Any], state: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    st = state or {}
    trade = st.get("open_trade") or st.get("open")
    if isinstance(trade, str):
        try:
            trade = json.loads(trade)
        except Exception:
            trade = None
    pending = st.get("pending")
    if isinstance(pending, str):
        try:
            pending = json.loads(pending)
        except Exception:
            pending = None
    levels = st.get("levels")
    if isinstance(levels, str):
        try:
            levels = json.loads(levels)
        except Exception:
            levels = None
    status = st.get("status") or ("NO_SETUP" if not st else "NO_SETUP")
    direction = None
    if trade:
        direction = trade.get("direction")
    elif pending:
        direction = pending.get("direction")
    available = bool(st.get("future_instrument_key") or row.get("future_instrument_key"))
    return {
        "symbol": row.get("symbol") or st.get("symbol"),
        "future_symbol": st.get("future_symbol") or row.get("future_symbol"),
        "future_instrument_key": st.get("future_instrument_key") or row.get("future_instrument_key"),
        "lot_size": st.get("lot_size") or row.get("lot_size"),
        "is_active": bool(row.get("is_active", True)),
        "active_from": row.get("active_from"),
        "ltp": st.get("ltp"),
        "change_pct": st.get("change_pct"),
        "last_bar_time": st.get("last_bar_time"),
        "vwap": st.get("vwap"),
        "ema21": st.get("ema21"),
        "levels": levels,
        "status": status,
        "direction": direction,
        "trade": trade,
        "pending": pending,
        "available": available,
        "last_error": st.get("last_error"),
        "config_id": st.get("config_id") or row.get("config_id"),
        "config_version": st.get("config_version"),
    }


def get_summary() -> Dict[str, Any]:
    enabled = is_strategy_enabled()
    cfg = get_current_config()
    active_universe = get_active_universe()
    states = {s["symbol"]: s for s in list_symbol_states()}
    cards = [build_card(u, states.get(u["symbol"])) for u in active_universe]
    # Include deactivated-but-still-active-trade cards
    for sym, st in states.items():
        if st.get("status") == STATUS_ACTIVE and sym not in {c["symbol"] for c in cards}:
            cards.append(build_card({"symbol": sym, "is_active": False}, st))
    cards.sort(key=_card_sort_key)
    while len(cards) < 12:
        cards.append({"empty": True, "slot": len(cards)})
    cards = cards[:12]

    n_active = sum(1 for c in cards if not c.get("empty") and c.get("status") == STATUS_ACTIVE)
    n_pending = sum(1 for c in cards if not c.get("empty") and c.get("status") == STATUS_PENDING)
    n_buy = sum(
        1
        for c in cards
        if not c.get("empty")
        and (c.get("direction") or "").upper() in ("LONG", "BUY")
        and c.get("status") in (STATUS_ACTIVE, STATUS_PENDING)
    )
    n_sell = sum(
        1
        for c in cards
        if not c.get("empty")
        and (c.get("direction") or "").upper() in ("SHORT", "SELL")
        and c.get("status") in (STATUS_ACTIVE, STATUS_PENDING)
    )
    stats = trade_stats_today()
    # Unrealised: mark open trades with LTP
    unrealised = 0.0
    for c in cards:
        t = c.get("trade") or {}
        if c.get("status") != STATUS_ACTIVE or not t:
            continue
        ltp = c.get("ltp")
        entry = t.get("entry_price")
        qty = t.get("quantity") or c.get("lot_size") or 0
        if ltp is None or entry is None:
            continue
        direction = 1 if str(t.get("direction")).upper() in ("LONG", "BUY") else -1
        unrealised += (float(ltp) - float(entry)) * direction * float(qty)

    prod = ProductionConfig(enabled=enabled, engine=production_engine_config())
    scan = get_scan_meta()
    scan.update({k: v for k, v in last_scan_info().items() if k not in scan or scan.get(k) is None})

    return {
        "enabled": enabled,
        "signal_only": True,
        "places_orders": False,
        "monitored": len(active_universe),
        "active": n_active,
        "pending": n_pending,
        "buy": n_buy,
        "sell": n_sell,
        "closed_today": int(stats.get("closed_today") or 0),
        "realised_pnl": float(stats.get("realised_pnl") or 0.0),
        "unrealised_pnl": round(unrealised, 2),
        "last_scan": scan,
        "config": prod.to_public_dict(),
        "master": {
            "id": cfg["id"] if cfg else None,
            "version": cfg["version"] if cfg else None,
            "symbols_csv": cfg["symbols_csv"] if cfg else "",
            "symbol_count": len(active_universe),
        },
        "cards": cards,
        "server_time": datetime.now(IST).isoformat(),
    }


def get_contract(symbol: str) -> Dict[str, Any]:
    from backend.services.camarilla_edge.contracts import resolve_future

    resolved = resolve_future(symbol)
    state = get_symbol_state(symbol)
    return {"symbol": (symbol or "").upper(), "resolved": resolved, "state": state}


def get_levels(symbol: str) -> Dict[str, Any]:
    state = get_symbol_state(symbol)
    levels = (state or {}).get("levels")
    return {
        "symbol": (symbol or "").upper(),
        "levels": levels,
        "vwap": (state or {}).get("vwap"),
        "ema21": (state or {}).get("ema21"),
        "last_bar_time": (state or {}).get("last_bar_time"),
    }


def get_chart(symbol: str, *, days_back: int = 5) -> Dict[str, Any]:
    """5m OHLCV + VWAP + EMA21 + Camarilla levels + trade markers for chart modal."""
    from backend.services.camarilla_edge.contracts import resolve_future

    sym = (symbol or "").strip().upper()
    state = get_symbol_state(sym)
    resolved = resolve_future(sym)
    fut_key = (state or {}).get("future_instrument_key") or (resolved or {}).get("future_instrument_key")
    fut_sym = (state or {}).get("future_symbol") or (resolved or {}).get("future_symbol")
    if not fut_key:
        return {"ok": False, "error": "no futures instrument key", "symbol": sym}

    bars = fetch_futures_5m(str(fut_key), days_back=days_back)
    if bars.empty:
        return {"ok": False, "error": "no bars", "symbol": sym}

    cfg = production_engine_config()
    prepared = prepare(bars, cfg)
    # Limit to recent sessions for payload size
    if len(prepared) > 400:
        prepared = prepared.iloc[-400:]

    candles = []
    for ts, row in prepared.iterrows():
        candles.append(
            {
                "time": pd.Timestamp(ts).tz_convert("Asia/Kolkata").isoformat(),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row.get("volume") or 0.0),
                "vwap": float(row["vwap"]) if pd.notna(row.get("vwap")) else None,
                "ema21": float(row["ema21"]) if pd.notna(row.get("ema21")) else None,
                "h3": float(row["h3"]) if pd.notna(row.get("h3")) else None,
                "h4": float(row["h4"]) if pd.notna(row.get("h4")) else None,
                "h5": float(row["h5"]) if pd.notna(row.get("h5")) else None,
                "l3": float(row["l3"]) if pd.notna(row.get("l3")) else None,
                "l4": float(row["l4"]) if pd.notna(row.get("l4")) else None,
                "l5": float(row["l5"]) if pd.notna(row.get("l5")) else None,
            }
        )

    trade = (state or {}).get("open_trade") or (state or {}).get("open")
    pending = (state or {}).get("pending")
    history = fetch_trades(symbol=sym, limit=20)
    # Prefer today's latest closed if no open
    shade = None
    if trade:
        shade = {
            "entry_time": trade.get("entry_time"),
            "exit_time": None,
            "entry_price": trade.get("entry_price"),
            "stop": trade.get("stop"),
            "target": trade.get("target"),
            "direction": trade.get("direction"),
            "open": True,
        }
    elif history:
        last = history[0]
        shade = {
            "entry_time": last.get("entry_time"),
            "exit_time": last.get("exit_time"),
            "entry_price": last.get("entry_price"),
            "exit_price": last.get("exit_price"),
            "stop": last.get("stop"),
            "target": last.get("target"),
            "direction": last.get("direction"),
            "exit_reason": last.get("exit_reason"),
            "open": False,
        }

    levels = None
    if candles:
        last = candles[-1]
        levels = {k: last.get(k) for k in ("h3", "h4", "h5", "l3", "l4", "l5")}

    return {
        "ok": True,
        "symbol": sym,
        "future_symbol": fut_sym,
        "future_instrument_key": fut_key,
        "lot_size": (state or {}).get("lot_size") or (resolved or {}).get("lot_size"),
        "candles": candles,
        "levels": levels,
        "trade": trade,
        "pending": pending,
        "shade": shade,
        "history": history[:5],
        "summary": {
            "status": (state or {}).get("status"),
            "ltp": (state or {}).get("ltp"),
            "vwap": (state or {}).get("vwap"),
            "ema21": (state or {}).get("ema21"),
        },
    }


def get_history(
    *,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    symbol: Optional[str] = None,
) -> Dict[str, Any]:
    trades = fetch_trades(date_from=date_from, date_to=date_to, symbol=symbol, limit=1000)
    closed = [t for t in trades if t.get("status") == "CLOSED"]
    wins = [t for t in closed if (t.get("net_pnl") or 0) > 0]
    losses = [t for t in closed if (t.get("net_pnl") or 0) < 0]
    net = sum(float(t.get("net_pnl") or 0) for t in closed)
    return {
        "trades": trades,
        "stats": {
            "count": len(closed),
            "wins": len(wins),
            "losses": len(losses),
            "win_rate": (len(wins) / len(closed)) if closed else None,
            "net_pnl": net,
            "avg_pnl": (net / len(closed)) if closed else None,
        },
    }


def get_health() -> Dict[str, Any]:
    return {
        "ok": True,
        "strategy": "camarilla_edge",
        "enabled": is_strategy_enabled(),
        "signal_only": True,
        "last_scan": get_scan_meta(),
        "master": get_current_config(),
        "server_time": datetime.now(IST).isoformat(),
    }
