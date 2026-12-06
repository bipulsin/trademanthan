"""Bar-by-bar Camarilla reversal and breakout engine.

One open trade per symbol. Full exits only. Stop is checked before target
on the same candle. Breakout entries stay pending until the trigger candle
or the cutoff. Calculations use the prepared futures columns only.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Optional

import numpy as np
import pandas as pd

from backend.services.camarilla_edge.core.config import Config
from backend.services.camarilla_edge.core.indicators import prepare
from backend.services.camarilla_edge.core.levels import close_inside_breakout_band, reversal_band


@dataclass
class Trade:
    symbol: str
    contract: str
    lot_size: int
    setup: str
    direction: str
    signal_time: pd.Timestamp
    entry_time: pd.Timestamp
    exit_time: pd.Timestamp
    entry_price: float
    exit_price: float
    stop: float
    target: float
    exit_reason: str
    quantity: int
    gross_pnl: float
    costs: float
    net_pnl: float
    hold_minutes: float

    def as_row(self) -> dict:
        row = asdict(self)
        for key in ("signal_time", "entry_time", "exit_time"):
            row[key] = pd.Timestamp(row[key]).tz_convert("Asia/Kolkata").isoformat()
        return row


@dataclass
class Cancelled:
    symbol: str
    contract: str
    setup: str
    signal_time: pd.Timestamp
    reason: str


def adverse_fill(price: float, direction: int, side: str, slippage: float) -> float:
    """Slippage is paid against the trade, in futures points."""
    slip = abs(float(slippage))
    if direction == 1:
        return price + slip if side == "entry" else price - slip
    return price - slip if side == "entry" else price + slip


def trade_costs(entry_fill: float, exit_fill: float, quantity: int, cfg: Config) -> float:
    turnover = (abs(entry_fill) + abs(exit_fill)) * quantity
    return cfg.brokerage_per_order * 2.0 + cfg.statutory_fee_rate * turnover


def _is_cutoff(close_time: pd.Timestamp, cfg: Config) -> bool:
    minute = close_time.hour * 60 + close_time.minute
    return minute >= cfg.cutoff_minute_of_day


def _stop_touched(direction: int, high: float, low: float, stop: float) -> bool:
    return low <= stop if direction == 1 else high >= stop


def _target_touched(direction: int, high: float, low: float, target: float) -> bool:
    return high >= target if direction == 1 else low <= target


def _stop_price(direction: int, open_: float, stop: float) -> float:
    if direction == 1:
        return open_ if open_ <= stop else stop
    return open_ if open_ >= stop else stop


def _target_price(direction: int, open_: float, target: float) -> float:
    if direction == 1:
        return open_ if open_ >= target else target
    return open_ if open_ <= target else target


def _gap_through_stop(direction: int, open_: float, stop: float) -> bool:
    return open_ <= stop if direction == 1 else open_ >= stop


def run_backtest(
    bars: pd.DataFrame,
    cfg: Config,
    *,
    symbol: str,
    contract: str,
    lot_size: int,
) -> tuple[list[Trade], list[Cancelled], pd.DataFrame]:
    """Run one symbol. Returns trades, cancelled pending breakouts, and the prepared frame."""
    prepared = prepare(bars, cfg)
    trades, cancelled = simulate(prepared, cfg, symbol=symbol, contract=contract, lot_size=lot_size)
    return trades, cancelled, prepared


@dataclass
class LiveState:
    """Open position / pending breakout left after processing completed bars."""

    position: Optional[dict] = None
    pending: Optional[dict] = None
    scheduled: Optional[dict] = None
    last_bar_open: Optional[pd.Timestamp] = None
    last_bar_close: Optional[pd.Timestamp] = None
    last_close: Optional[float] = None
    last_ema21: Optional[float] = None
    last_vwap: Optional[float] = None
    levels: Optional[dict] = None


def simulate(
    prepared: pd.DataFrame,
    cfg: Config,
    *,
    symbol: str,
    contract: str,
    lot_size: int,
) -> tuple[list[Trade], list[Cancelled]]:
    """Backtest path: force flat at end of series (matches baseline CSV)."""
    trades, cancelled, _state = _simulate_loop(
        prepared,
        cfg,
        symbol=symbol,
        contract=contract,
        lot_size=lot_size,
        force_flat_at_end=True,
    )
    return trades, cancelled


def simulate_live(
    prepared: pd.DataFrame,
    cfg: Config,
    *,
    symbol: str,
    contract: str,
    lot_size: int,
) -> tuple[list[Trade], list[Cancelled], LiveState]:
    """Live path: leave open / pending intact after the last completed bar."""
    return _simulate_loop(
        prepared,
        cfg,
        symbol=symbol,
        contract=contract,
        lot_size=lot_size,
        force_flat_at_end=False,
    )


def _simulate_loop(
    prepared: pd.DataFrame,
    cfg: Config,
    *,
    symbol: str,
    contract: str,
    lot_size: int,
    force_flat_at_end: bool,
) -> tuple[list[Trade], list[Cancelled], LiveState]:
    trades: list[Trade] = []
    cancelled: list[Cancelled] = []
    state = LiveState()
    if prepared.empty:
        return trades, cancelled, state

    quantity = int(lot_size) * int(cfg.lots)
    bar_delta = pd.Timedelta(minutes=cfg.bar_minutes)
    pending: Optional[dict] = None
    scheduled: Optional[dict] = None
    position: Optional[dict] = None
    entry_index = -1

    index = prepared.index
    opens = prepared["open"].to_numpy(dtype=float)
    highs = prepared["high"].to_numpy(dtype=float)
    lows = prepared["low"].to_numpy(dtype=float)
    closes = prepared["close"].to_numpy(dtype=float)
    ema = prepared["ema21"].to_numpy(dtype=float)
    slope = prepared["ema_slope"].to_numpy(dtype=float)
    atr = prepared["atr14"].to_numpy(dtype=float)
    vwap = prepared["vwap"].to_numpy(dtype=float)
    h3 = prepared["h3"].to_numpy(dtype=float)
    h4 = prepared["h4"].to_numpy(dtype=float)
    h5 = prepared["h5"].to_numpy(dtype=float)
    l3 = prepared["l3"].to_numpy(dtype=float)
    l4 = prepared["l4"].to_numpy(dtype=float)
    l5 = prepared["l5"].to_numpy(dtype=float)

    for i in range(len(prepared)):
        open_time = pd.Timestamp(index[i])
        close_time = open_time + bar_delta
        session = open_time.date()
        cutoff = _is_cutoff(close_time, cfg)
        opened_here = False

        if scheduled is not None and session > scheduled["session"]:
            if position is None and not cutoff and not _gap_through_stop(
                scheduled["direction"], opens[i], scheduled["stop"]
            ):
                position = _open_position(
                    scheduled,
                    fill_time=open_time,
                    entry_price=opens[i],
                    cfg=cfg,
                )
                entry_index = i
                opened_here = True
            elif position is None:
                cancelled.append(
                    Cancelled(symbol, contract, scheduled["setup"], scheduled["signal_time"], "not_triggered")
                )
            scheduled = None

        if pending is not None and position is None:
            expired, reason = _pending_expired(pending, i, session, cutoff, cfg)
            triggered = False
            if not expired:
                triggered = _trigger_hit(pending, highs[i], lows[i]) and close_inside_breakout_band(
                    pending["direction"],
                    closes[i],
                    pending["h4"],
                    pending["h5"],
                    pending["l4"],
                    pending["l5"],
                    cfg.breakout_band_pct,
                )
            if triggered:
                position = _open_position(
                    pending,
                    fill_time=close_time,
                    entry_price=closes[i],
                    cfg=cfg,
                )
                entry_index = i
                opened_here = True
                pending = None
            elif expired:
                cancelled.append(Cancelled(symbol, contract, pending["setup"], pending["signal_time"], reason))
                pending = None

        if position is not None and i > entry_index:
            exit_price, reason = _exit_price(
                position,
                open_=opens[i],
                high=highs[i],
                low=lows[i],
                close=closes[i],
                ema=ema[i],
                cutoff=cutoff,
                session=session,
            )
            if reason is not None:
                trades.append(_close_trade(position, close_time, exit_price, reason, quantity, cfg, symbol, contract, lot_size))
                position = None

        if position is not None or opened_here or cutoff:
            continue
        if not _levels_ready(i, atr, h3, h4, h5, l3, l4, l5, slope):
            continue

        signal = _signal(
            i,
            opens,
            highs,
            lows,
            closes,
            ema,
            slope,
            atr,
            vwap,
            h3,
            h4,
            h5,
            l3,
            l4,
            l5,
            cfg,
        )
        if signal is None:
            continue
        signal["signal_time"] = open_time
        signal["session"] = session
        signal["bar_index"] = i
        if signal["kind"] == "reversal":
            pending = None
            if cfg.previous_day_entry_mode:
                scheduled = signal
            else:
                position = _open_position(signal, fill_time=close_time, entry_price=closes[i], cfg=cfg)
                entry_index = i
        else:
            scheduled = None
            pending = signal

    if force_flat_at_end and position is not None:
        last_close_time = pd.Timestamp(index[-1]) + bar_delta
        trades.append(
            _close_trade(
                position,
                last_close_time,
                closes[-1],
                "time",
                quantity,
                cfg,
                symbol,
                contract,
                lot_size,
            )
        )
        position = None

    last_i = len(prepared) - 1
    state = LiveState(
        position=position,
        pending=pending,
        scheduled=scheduled,
        last_bar_open=pd.Timestamp(index[last_i]),
        last_bar_close=pd.Timestamp(index[last_i]) + bar_delta,
        last_close=float(closes[last_i]),
        last_ema21=float(ema[last_i]) if np.isfinite(ema[last_i]) else None,
        last_vwap=float(vwap[last_i]) if np.isfinite(vwap[last_i]) else None,
        levels={
            "h3": float(h3[last_i]),
            "h4": float(h4[last_i]),
            "h5": float(h5[last_i]),
            "l3": float(l3[last_i]),
            "l4": float(l4[last_i]),
            "l5": float(l5[last_i]),
        },
    )
    return trades, cancelled, state


def _levels_ready(i, atr, h3, h4, h5, l3, l4, l5, slope) -> bool:
    values = (atr[i], h3[i], h4[i], h5[i], l3[i], l4[i], l5[i], slope[i])
    return bool(np.isfinite(values).all()) and (h4[i] - l4[i]) > 0


def _signal(i, opens, highs, lows, closes, ema, slope, atr, vwap, h3, h4, h5, l3, l4, l5, cfg: Config):
    if i == 0:
        return None
    close = closes[i]
    open_ = opens[i]
    prev_close = closes[i - 1]
    bull = close > vwap[i] and close > ema[i] and slope[i] > 0
    bear = close < vwap[i] and close < ema[i] and slope[i] < 0
    band = reversal_band(l3[i], h3[i], cfg.reversal_band_pct)
    tol = atr[i] * cfg.open_tol_atr
    green = close > open_
    red = close < open_

    bull_a = lows[i] <= l3[i] and close > l3[i] and close <= l3[i] + band
    bull_b = (
        green
        and open_ <= l3[i] + tol
        and close > l3[i]
        and close <= l3[i] + band
        and prev_close < l3[i]
    )
    bear_a = highs[i] >= h3[i] and close < h3[i] and close >= h3[i] - band
    bear_b = (
        red
        and open_ >= h3[i] - tol
        and close < h3[i]
        and close >= h3[i] - band
        and prev_close > h3[i]
    )
    bull_break = green and open_ < h4[i] and close > h4[i] and bull
    bear_break = red and open_ > l4[i] and close < l4[i] and bear

    if cfg.enable_reversal and bull and (bull_a or bull_b):
        return _setup(
            direction=1,
            kind="reversal",
            setup="bull_rejection_l3_reclaim" if bull_b and not bull_a else "bull_rejection_l3",
            stop=l4[i],
            target=h3[i],
            trigger=np.nan,
            h4=h4[i],
            h5=h5[i],
            l4=l4[i],
            l5=l5[i],
            is_breakout=False,
        )
    if cfg.enable_reversal and bear and (bear_a or bear_b):
        return _setup(
            direction=-1,
            kind="reversal",
            setup="bear_rejection_h3_reclaim" if bear_b and not bear_a else "bear_rejection_h3",
            stop=h4[i],
            target=l3[i],
            trigger=np.nan,
            h4=h4[i],
            h5=h5[i],
            l4=l4[i],
            l5=l5[i],
            is_breakout=False,
        )
    if cfg.enable_breakout and bull_break:
        trigger = close if cfg.breakout_trigger == "close" else highs[i]
        return _setup(
            direction=1,
            kind="breakout",
            setup="bull_breakout_h4",
            stop=h3[i],
            target=h5[i],
            trigger=trigger,
            h4=h4[i],
            h5=h5[i],
            l4=l4[i],
            l5=l5[i],
            is_breakout=True,
        )
    if cfg.enable_breakout and bear_break:
        trigger = close if cfg.breakout_trigger == "close" else lows[i]
        return _setup(
            direction=-1,
            kind="breakout",
            setup="bear_breakout_l4",
            stop=l3[i],
            target=l5[i],
            trigger=trigger,
            h4=h4[i],
            h5=h5[i],
            l4=l4[i],
            l5=l5[i],
            is_breakout=True,
        )
    return None


def _setup(**fields) -> dict:
    return fields


def _pending_expired(pending: dict, bar_index: int, session, cutoff: bool, cfg: Config) -> tuple[bool, str]:
    if cfg.breakout_next_bar_only and bar_index > pending["bar_index"] + 1:
        return True, "not_triggered"
    if cfg.previous_day_entry_mode:
        if session > pending["session"] and cutoff:
            return True, "cutoff"
        return False, ""
    if cutoff:
        return True, "cutoff"
    if session != pending["session"]:
        return True, "not_triggered"
    return False, ""


def _trigger_hit(pending: dict, high: float, low: float) -> bool:
    if pending["direction"] == 1:
        return high > pending["trigger"]
    return low < pending["trigger"]


def _open_position(signal: dict, fill_time: pd.Timestamp, entry_price: float, cfg: Config) -> dict:
    fill_time = pd.Timestamp(fill_time)
    return {
        "direction": signal["direction"],
        "setup": signal["setup"],
        "is_breakout": signal["is_breakout"],
        "signal_time": signal["signal_time"],
        "entry_time": fill_time,
        "entry_price": float(entry_price),
        "fill": adverse_fill(float(entry_price), signal["direction"], "entry", cfg.slippage_points),
        "stop": float(signal["stop"]),
        "target": float(signal["target"]),
        "session": fill_time.date(),
    }


def _exit_price(position, open_, high, low, close, ema, cutoff, session) -> tuple[Optional[float], Optional[str]]:
    direction = position["direction"]
    stop_hit = _stop_touched(direction, high, low, position["stop"])
    target_hit = (not stop_hit) and _target_touched(direction, high, low, position["target"])
    if stop_hit:
        return _stop_price(direction, open_, position["stop"]), "sl"
    if target_hit:
        return _target_price(direction, open_, position["target"]), "tp"
    ema_hit = False
    if position["is_breakout"] and np.isfinite(ema):
        ema_hit = close < ema if direction == 1 else close > ema
    if ema_hit:
        return close, "ema21"
    if cutoff or session != position["session"]:
        return close, "time"
    return None, None


def _close_trade(position, exit_time, exit_price, reason, quantity, cfg: Config, symbol, contract, lot_size) -> Trade:
    exit_fill = adverse_fill(float(exit_price), position["direction"], "exit", cfg.slippage_points)
    gross = (exit_fill - position["fill"]) * position["direction"] * quantity
    costs = trade_costs(position["fill"], exit_fill, quantity, cfg)
    entry_time = pd.Timestamp(position["entry_time"])
    exit_stamp = pd.Timestamp(exit_time)
    hold = (exit_stamp - entry_time).total_seconds() / 60.0
    return Trade(
        symbol=symbol,
        contract=contract,
        lot_size=int(lot_size),
        setup=position["setup"],
        direction="LONG" if position["direction"] == 1 else "SHORT",
        signal_time=pd.Timestamp(position["signal_time"]),
        entry_time=entry_time,
        exit_time=exit_stamp,
        entry_price=position["fill"],
        exit_price=exit_fill,
        stop=position["stop"],
        target=position["target"],
        exit_reason=reason,
        quantity=quantity,
        gross_pnl=gross,
        costs=costs,
        net_pnl=gross - costs,
        hold_minutes=max(hold, 0.0),
    )
