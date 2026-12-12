"""LunchEdge pure backtest engine (intraday + BTST)."""

from __future__ import annotations

from datetime import date, datetime, time as dt_time
from typing import Any, Dict, List, Optional, Tuple

import pytz

from backend.services.lunchedge.calendar_util import next_trading_day
from backend.services.lunchedge.candles import (
    aggregate_range,
    bars_in_range,
    fetch_equity_bars,
    session_day_ohlc,
)
from backend.services.lunchedge.config import (
    BTST_ENTRY_END,
    BTST_ENTRY_START,
    BTST_MANDATORY_EXIT,
    DEFAULT_BTST_RR,
    DEFAULT_INTRA_RR,
    DIR_BEARISH,
    DIR_BULLISH,
    EXIT_BTST_MANDATORY,
    EXIT_GAP_STOP,
    EXIT_SQUARE_OFF,
    EXIT_STOP,
    EXIT_TARGET,
    INTRA_ENTRY1_END,
    INTRA_ENTRY1_START,
    INTRA_ENTRY2_END,
    INTRA_ENTRY2_START,
    INTRA_SQUARE_OFF,
    REF_END_HHMM,
    REF_START_HHMM,
    STATUS_EXECUTED,
    STATUS_EXPIRED,
    STATUS_MISSING_LOT,
    STATUS_MISSING_PRICE,
    STATUS_NO_BREAKOUT,
    TRADE_BTST,
    TRADE_INTRADAY,
)

IST = pytz.timezone("Asia/Kolkata")


def _parse_hhmm(raw: str, default: Tuple[int, int]) -> Tuple[int, int]:
    try:
        parts = str(raw).strip().split(":")
        return int(parts[0]), int(parts[1])
    except Exception:
        return default


def _charges(notional: float, cfg: Dict[str, Any]) -> float:
    b = float(cfg.get("brokerage_pct") or 0.0)
    s = float(cfg.get("slippage_pct") or 0.0)
    o = float(cfg.get("other_charges_pct") or 0.0)
    # Apply both entry and exit legs.
    return abs(notional) * (b + s + o) * 2.0


def _entry_fill(direction: str, bar: Dict[str, Any], level: float) -> Tuple[float, str]:
    """Return (fill_price, note). Gap-through uses first executable open."""
    o = float(bar["open"])
    h = float(bar["high"])
    l = float(bar["low"])
    if direction == DIR_BULLISH:
        if o > level:
            return o, "GAP_THROUGH_ENTRY"
        if h > level:
            return level, "BREAKOUT"
        return level, "BREAKOUT"
    if o < level:
        return o, "GAP_THROUGH_ENTRY"
    if l < level:
        return level, "BREAKOUT"
    return level, "BREAKOUT"


def _scan_exit(
    *,
    direction: str,
    bars: List[Dict[str, Any]],
    entry_ts: datetime,
    entry_price: float,
    stop: float,
    target: float,
    square_off_hhmm: Tuple[int, int],
    session: date,
) -> Dict[str, Any]:
    """Walk bars after entry with trailing stop; SL before target on same bar.

    Trailing stop (tighten-only):
      - Bullish: SL trails up to the low of the previous completed candle
      - Bearish: SL trails down to the high of the previous completed candle
    Initial structural stop (reference / prior-day extreme) is the starting floor/ceiling.
    """
    sh, sm = square_off_hhmm
    square_dt = IST.localize(datetime(session.year, session.month, session.day, sh, sm))
    ordered = sorted(
        [b for b in bars if isinstance(b.get("timestamp"), datetime)],
        key=lambda b: b["timestamp"],
    )
    active_stop = float(stop)
    final_stop = active_stop

    for i, bar in enumerate(ordered):
        ts = bar["timestamp"]
        if ts < entry_ts:
            continue
        if ts >= square_dt:
            break

        # Trail using the previous completed candle before evaluating this bar.
        if i > 0:
            prev = ordered[i - 1]
            if direction == DIR_BULLISH:
                trail = float(prev["low"])
                if trail > active_stop:
                    active_stop = trail
            else:
                trail = float(prev["high"])
                if trail < active_stop:
                    active_stop = trail
        final_stop = active_stop

        o = float(bar["open"])
        h = float(bar["high"])
        l = float(bar["low"])

        if direction == DIR_BULLISH:
            if o <= active_stop:
                return {
                    "exit_price": o,
                    "exit_time": ts,
                    "exit_reason": EXIT_GAP_STOP,
                    "stop_loss": active_stop,
                }
            hit_stop = l <= active_stop
            hit_tgt = h >= target
            if hit_stop and hit_tgt:
                return {
                    "exit_price": active_stop,
                    "exit_time": ts,
                    "exit_reason": EXIT_STOP,
                    "stop_loss": active_stop,
                }
            if hit_stop:
                return {
                    "exit_price": active_stop,
                    "exit_time": ts,
                    "exit_reason": EXIT_STOP,
                    "stop_loss": active_stop,
                }
            if hit_tgt:
                return {
                    "exit_price": target,
                    "exit_time": ts,
                    "exit_reason": EXIT_TARGET,
                    "stop_loss": active_stop,
                }
        else:
            if o >= active_stop:
                return {
                    "exit_price": o,
                    "exit_time": ts,
                    "exit_reason": EXIT_GAP_STOP,
                    "stop_loss": active_stop,
                }
            hit_stop = h >= active_stop
            hit_tgt = l <= target
            if hit_stop and hit_tgt:
                return {
                    "exit_price": active_stop,
                    "exit_time": ts,
                    "exit_reason": EXIT_STOP,
                    "stop_loss": active_stop,
                }
            if hit_stop:
                return {
                    "exit_price": active_stop,
                    "exit_time": ts,
                    "exit_reason": EXIT_STOP,
                    "stop_loss": active_stop,
                }
            if hit_tgt:
                return {
                    "exit_price": target,
                    "exit_time": ts,
                    "exit_reason": EXIT_TARGET,
                    "stop_loss": active_stop,
                }

    so_bars = [b for b in ordered if entry_ts <= b["timestamp"] <= square_dt]
    if so_bars:
        last = so_bars[-1]
        return {
            "exit_price": float(last["close"]),
            "exit_time": last["timestamp"],
            "exit_reason": EXIT_SQUARE_OFF if square_off_hhmm == INTRA_SQUARE_OFF else EXIT_BTST_MANDATORY,
            "stop_loss": final_stop,
        }
    return {
        "exit_price": entry_price,
        "exit_time": entry_ts,
        "exit_reason": EXIT_SQUARE_OFF if square_off_hhmm == INTRA_SQUARE_OFF else EXIT_BTST_MANDATORY,
        "stop_loss": final_stop,
    }


def simulate_setup(
    *,
    trade_date: date,
    symbol: str,
    direction: str,
    lot_size: Optional[int],
    cfg: Optional[Dict[str, Any]] = None,
    bars: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Simulate one LunchEdge setup. Returns trade dict or status-only result."""
    cfg = dict(cfg or {})
    intra_rr = float(cfg.get("intraday_rr") or DEFAULT_INTRA_RR)
    btst_rr = float(cfg.get("btst_rr") or DEFAULT_BTST_RR)
    provider = str(cfg.get("data_provider") or "upstox")
    interval = str(cfg.get("bar_interval") or "5m")

    btst_start = _parse_hhmm(cfg.get("btst_entry_start"), BTST_ENTRY_START)
    btst_end = _parse_hhmm(cfg.get("btst_entry_end"), BTST_ENTRY_END)
    btst_exit = _parse_hhmm(cfg.get("btst_mandatory_exit"), BTST_MANDATORY_EXIT)
    intra_so = _parse_hhmm(cfg.get("intraday_square_off"), INTRA_SQUARE_OFF)

    nxt = next_trading_day(trade_date)

    base: Dict[str, Any] = {
        "trade_date": trade_date,
        "symbol": symbol,
        "direction": direction,
        "next_session": nxt,
        "status": STATUS_NO_BREAKOUT,
        "trade_type": None,
        "quantity": None,
        "lot_size": lot_size,
        "data_quality": "OK",
    }

    if lot_size is None or int(lot_size) <= 0:
        base["status"] = STATUS_MISSING_LOT
        base["data_quality"] = "MISSING_LOT_SIZE"
        return base

    if bars is None:
        bars = fetch_equity_bars(
            symbol,
            start=trade_date,
            end=nxt,
            interval=interval,
            provider=provider,
        )

    day_bars = [b for b in bars if b["timestamp"].date() == trade_date]
    if not day_bars:
        base["status"] = STATUS_MISSING_PRICE
        base["data_quality"] = "MISSING_MARKET_DATA"
        return base

    ref = aggregate_range(bars, session=trade_date, start_hhmm=REF_START_HHMM, end_hhmm=REF_END_HHMM)
    if ref is None:
        base["status"] = STATUS_MISSING_PRICE
        base["data_quality"] = "MISSING_REFERENCE_CANDLE"
        return base

    day_ohlc = session_day_ohlc(bars, trade_date) or {}
    base.update(
        {
            "ref_open": ref["open"],
            "ref_high": ref["high"],
            "ref_low": ref["low"],
            "ref_close": ref["close"],
            "ref_volume": ref["volume"],
            "day_high": day_ohlc.get("high"),
            "day_low": day_ohlc.get("low"),
        }
    )

    qty = int(lot_size)
    level = float(ref["high"]) if direction == DIR_BULLISH else float(ref["low"])

    # ---- Intraday entry windows ----
    entry_windows = [
        (INTRA_ENTRY1_START, INTRA_ENTRY1_END),
        (INTRA_ENTRY2_START, INTRA_ENTRY2_END),
    ]
    entry_bar = None
    entry_price = None
    for w_start, w_end in entry_windows:
        for bar in bars_in_range(bars, session=trade_date, start_hhmm=w_start, end_hhmm=w_end):
            h = float(bar["high"])
            l = float(bar["low"])
            triggered = (direction == DIR_BULLISH and h > level) or (
                direction == DIR_BEARISH and l < level
            )
            if triggered:
                entry_bar = bar
                entry_price, _note = _entry_fill(direction, bar, level)
                break
        if entry_bar is not None:
            break

    if entry_bar is not None and entry_price is not None:
        stop = float(ref["low"]) if direction == DIR_BULLISH else float(ref["high"])
        risk = abs(entry_price - stop)
        if risk <= 0:
            base["status"] = STATUS_NO_BREAKOUT
            base["data_quality"] = "ZERO_RISK"
            return base
        target = entry_price + risk * intra_rr if direction == DIR_BULLISH else entry_price - risk * intra_rr
        exit_info = _scan_exit(
            direction=direction,
            bars=day_bars,
            entry_ts=entry_bar["timestamp"],
            entry_price=entry_price,
            stop=stop,
            target=target,
            square_off_hhmm=intra_so,
            session=trade_date,
        )
        return _finalize_trade(
            base,
            cfg=cfg,
            trade_type=TRADE_INTRADAY,
            qty=qty,
            entry_date=trade_date,
            entry_time=entry_bar["timestamp"],
            entry_price=entry_price,
            stop=stop,
            target=target,
            rr=intra_rr,
            exit_info=exit_info,
        )

    # ---- BTST ----
    nxt_bars = [b for b in bars if b["timestamp"].date() == nxt]
    if not nxt_bars:
        # Could be missing next-day data or no breakout same day.
        base["status"] = STATUS_EXPIRED if day_bars else STATUS_MISSING_PRICE
        if not day_bars:
            base["data_quality"] = "MISSING_MARKET_DATA"
        else:
            base["status"] = STATUS_NO_BREAKOUT
        return base

    prev_day_high = float(day_ohlc.get("high") or ref["high"])
    prev_day_low = float(day_ohlc.get("low") or ref["low"])
    btst_stop = prev_day_low if direction == DIR_BULLISH else prev_day_high

    btst_entry_bar = None
    btst_entry_price = None
    for bar in bars_in_range(bars, session=nxt, start_hhmm=btst_start, end_hhmm=btst_end):
        h = float(bar["high"])
        l = float(bar["low"])
        triggered = (direction == DIR_BULLISH and h > level) or (
            direction == DIR_BEARISH and l < level
        )
        if triggered:
            btst_entry_bar = bar
            btst_entry_price, _ = _entry_fill(direction, bar, level)
            break

    if btst_entry_bar is None or btst_entry_price is None:
        base["status"] = STATUS_EXPIRED
        return base

    risk = abs(btst_entry_price - btst_stop)
    if risk <= 0:
        base["status"] = STATUS_EXPIRED
        base["data_quality"] = "ZERO_RISK_BTST"
        return base
    target = (
        btst_entry_price + risk * btst_rr
        if direction == DIR_BULLISH
        else btst_entry_price - risk * btst_rr
    )
    exit_info = _scan_exit(
        direction=direction,
        bars=nxt_bars,
        entry_ts=btst_entry_bar["timestamp"],
        entry_price=btst_entry_price,
        stop=btst_stop,
        target=target,
        square_off_hhmm=btst_exit,
        session=nxt,
    )
    # Override square-off reason label for BTST
    if exit_info.get("exit_reason") == EXIT_SQUARE_OFF:
        exit_info["exit_reason"] = EXIT_BTST_MANDATORY

    return _finalize_trade(
        base,
        cfg=cfg,
        trade_type=TRADE_BTST,
        qty=qty,
        entry_date=nxt,
        entry_time=btst_entry_bar["timestamp"],
        entry_price=btst_entry_price,
        stop=btst_stop,
        target=target,
        rr=btst_rr,
        exit_info=exit_info,
    )


def _finalize_trade(
    base: Dict[str, Any],
    *,
    cfg: Dict[str, Any],
    trade_type: str,
    qty: int,
    entry_date: date,
    entry_time: datetime,
    entry_price: float,
    stop: float,
    target: float,
    rr: float,
    exit_info: Dict[str, Any],
) -> Dict[str, Any]:
    direction = base["direction"]
    exit_price = float(exit_info["exit_price"])
    exit_time = exit_info["exit_time"]
    effective_stop = float(exit_info.get("stop_loss") if exit_info.get("stop_loss") is not None else stop)
    if direction == DIR_BULLISH:
        gross = (exit_price - entry_price) * qty
    else:
        gross = (entry_price - exit_price) * qty
    notional = entry_price * qty
    charges = _charges(notional, cfg)
    net = gross - charges
    risk_amt = abs(entry_price - stop) * qty
    reward_amt = gross if gross > 0 else 0.0
    actual_rr = (
        (abs(exit_price - entry_price) / abs(entry_price - stop)) if abs(entry_price - stop) > 0 else None
    )
    hold_min = None
    if isinstance(exit_time, datetime) and isinstance(entry_time, datetime):
        hold_min = max(0, int((exit_time - entry_time).total_seconds() // 60))

    out = dict(base)
    out.update(
        {
            "status": STATUS_EXECUTED,
            "trade_type": trade_type,
            "quantity": qty,
            "entry_date": entry_date,
            "entry_time": entry_time,
            "entry_price": round(entry_price, 4),
            "stop_loss": round(effective_stop, 4),
            "initial_stop_loss": round(stop, 4),
            "target": round(target, 4),
            "risk_reward": rr,
            "exit_date": exit_time.date() if isinstance(exit_time, datetime) else entry_date,
            "exit_time": exit_time,
            "exit_price": round(exit_price, 4),
            "exit_reason": exit_info.get("exit_reason"),
            "gross_pnl": round(gross, 2),
            "charges": round(charges, 2),
            "net_pnl": round(net, 2),
            "net_return_pct": round((net / notional) * 100.0, 4) if notional else None,
            "risk_amount": round(risk_amt, 2),
            "reward_amount": round(reward_amt, 2),
            "actual_rr": round(actual_rr, 4) if actual_rr is not None else None,
            "holding_minutes": hold_min,
        }
    )
    return out


def run_universe_backtest(
    universe_rows: List[Dict[str, Any]],
    *,
    lot_resolver,
    cfg: Optional[Dict[str, Any]] = None,
    progress_cb=None,
) -> List[Dict[str, Any]]:
    """Run LunchEdge simulation across universe rows. ``lot_resolver(symbol, trade_date)->Optional[int]``."""
    cfg = dict(cfg or {})
    results: List[Dict[str, Any]] = []
    total = len(universe_rows)
    for i, row in enumerate(universe_rows):
        sym = str(row["symbol"]).upper()
        td = row["trade_date"]
        if isinstance(td, str):
            td = date.fromisoformat(td[:10])
        direction = str(row["trade_direction"]).upper()
        lot = lot_resolver(sym, td)
        res = simulate_setup(
            trade_date=td,
            symbol=sym,
            direction=direction,
            lot_size=lot,
            cfg=cfg,
        )
        res["source_type"] = row.get("source_type")
        results.append(res)
        if progress_cb:
            progress_cb(i + 1, total, sym)
    return results
