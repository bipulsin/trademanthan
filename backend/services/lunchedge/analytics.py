"""Aggregate LunchEdge backtest results into KPIs and chart series."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from backend.services.lunchedge.config import STATUS_EXECUTED


def _as_date(v: Any) -> Optional[date]:
    if v is None:
        return None
    if isinstance(v, date) and not isinstance(v, datetime):
        return v
    if isinstance(v, datetime):
        return v.date()
    try:
        return date.fromisoformat(str(v)[:10])
    except Exception:
        return None


def _num(v: Any, default: float = 0.0) -> float:
    try:
        if v is None:
            return default
        return float(v)
    except Exception:
        return default


def classify_results(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    executed = [r for r in results if r.get("status") == STATUS_EXECUTED]
    by_status: Dict[str, int] = defaultdict(int)
    for r in results:
        by_status[str(r.get("status") or "UNKNOWN")] += 1
    return {
        "total_setups": len(results),
        "executed_trades": len(executed),
        "by_status": dict(by_status),
        "missing_market_data": by_status.get("MISSING_MARKET_DATA", 0),
        "missing_lot_size": by_status.get("MISSING_LOT_SIZE", 0),
        "no_breakout": by_status.get("NO_BREAKOUT", 0),
        "setup_expired": by_status.get("SETUP_EXPIRED", 0),
    }


def compute_metrics(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute KPIs from executed trades only."""
    closed = [t for t in trades if t.get("status") == STATUS_EXECUTED or t.get("net_pnl") is not None]
    # Prefer rows that look like executed trades
    closed = [t for t in closed if t.get("entry_price") is not None and t.get("exit_price") is not None]

    wins = [t for t in closed if _num(t.get("net_pnl")) > 0]
    losses = [t for t in closed if _num(t.get("net_pnl")) < 0]
    flats = [t for t in closed if _num(t.get("net_pnl")) == 0]

    gross_profit = sum(_num(t.get("gross_pnl")) for t in closed if _num(t.get("gross_pnl")) > 0)
    gross_loss = abs(sum(_num(t.get("gross_pnl")) for t in closed if _num(t.get("gross_pnl")) < 0))
    net_total = sum(_num(t.get("net_pnl")) for t in closed)
    charges_total = sum(_num(t.get("charges")) for t in closed)

    # Equity curve / drawdown (chronological by exit then entry)
    ordered = sorted(
        closed,
        key=lambda t: (
            str(_as_date(t.get("exit_date")) or _as_date(t.get("trade_date")) or date.min),
            str(t.get("exit_time") or ""),
        ),
    )
    equity = []
    cum = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in ordered:
        cum += _num(t.get("net_pnl"))
        peak = max(peak, cum)
        dd = peak - cum
        max_dd = max(max_dd, dd)
        d = _as_date(t.get("exit_date")) or _as_date(t.get("trade_date"))
        equity.append({"date": d.isoformat() if d else None, "cumulative_net_pnl": round(cum, 2)})

    # Consecutive wins/losses
    max_cw = max_cl = cur_w = cur_l = 0
    for t in ordered:
        n = _num(t.get("net_pnl"))
        if n > 0:
            cur_w += 1
            cur_l = 0
            max_cw = max(max_cw, cur_w)
        elif n < 0:
            cur_l += 1
            cur_w = 0
            max_cl = max(max_cl, cur_l)
        else:
            cur_w = cur_l = 0

    # Monthly series
    monthly_pnl: Dict[str, float] = defaultdict(float)
    monthly_wins: Dict[str, int] = defaultdict(int)
    monthly_total: Dict[str, int] = defaultdict(int)
    for t in closed:
        d = _as_date(t.get("trade_date")) or _as_date(t.get("exit_date"))
        if not d:
            continue
        key = f"{d.year}-{d.month:02d}"
        monthly_pnl[key] += _num(t.get("net_pnl"))
        monthly_total[key] += 1
        if _num(t.get("net_pnl")) > 0:
            monthly_wins[key] += 1

    months = sorted(monthly_pnl.keys())
    monthly_bars = [{"month": m, "net_pnl": round(monthly_pnl[m], 2)} for m in months]
    monthly_winrate = [
        {
            "month": m,
            "win_rate": round((monthly_wins[m] / monthly_total[m]) * 100.0, 2) if monthly_total[m] else 0.0,
            "trades": monthly_total[m],
        }
        for m in months
    ]

    # Drawdown series
    dd_series = []
    cum = peak = 0.0
    for point in equity:
        cum = point["cumulative_net_pnl"]
        peak = max(peak, cum)
        dd_series.append({"date": point["date"], "drawdown": round(peak - cum, 2)})

    bullish = [t for t in closed if str(t.get("direction") or "").upper() == "BULLISH"]
    bearish = [t for t in closed if str(t.get("direction") or "").upper() == "BEARISH"]
    intra = [t for t in closed if str(t.get("trade_type") or "").upper() == "INTRADAY"]
    btst = [t for t in closed if str(t.get("trade_type") or "").upper() == "BTST"]

    n = len(closed)
    win_rate = (len(wins) / n * 100.0) if n else 0.0
    pf = (gross_profit / gross_loss) if gross_loss > 0 else (None if gross_profit == 0 else float("inf"))
    avg_win = (sum(_num(t.get("net_pnl")) for t in wins) / len(wins)) if wins else 0.0
    avg_loss = (sum(_num(t.get("net_pnl")) for t in losses) / len(losses)) if losses else 0.0
    avg_rr = (
        sum(_num(t.get("risk_reward") or t.get("actual_rr"), 0) for t in closed) / n if n else 0.0
    )

    return {
        "total_trades": n,
        "winning_trades": len(wins),
        "losing_trades": len(losses),
        "flat_trades": len(flats),
        "win_rate": round(win_rate, 2),
        "profit_factor": None if pf is None else (round(pf, 4) if pf != float("inf") else None),
        "profit_factor_infinite": pf == float("inf"),
        "total_gross_profit": round(gross_profit, 2),
        "total_gross_loss": round(gross_loss, 2),
        "net_pnl": round(net_total, 2),
        "total_charges": round(charges_total, 2),
        "avg_profit_per_trade": round(avg_win, 2),
        "avg_loss_per_trade": round(avg_loss, 2),
        "max_drawdown": round(max_dd, 2),
        "avg_risk_reward": round(avg_rr, 4),
        "max_consecutive_wins": max_cw,
        "max_consecutive_losses": max_cl,
        "intraday_trades": len(intra),
        "btst_trades": len(btst),
        "bullish_trades": len(bullish),
        "bearish_trades": len(bearish),
        "bullish_net_pnl": round(sum(_num(t.get("net_pnl")) for t in bullish), 2),
        "bearish_net_pnl": round(sum(_num(t.get("net_pnl")) for t in bearish), 2),
        "intraday_net_pnl": round(sum(_num(t.get("net_pnl")) for t in intra), 2),
        "btst_net_pnl": round(sum(_num(t.get("net_pnl")) for t in btst), 2),
        "charts": {
            "equity_curve": equity,
            "monthly_pnl": monthly_bars,
            "monthly_win_rate": monthly_winrate,
            "drawdown": dd_series,
            "bullish_vs_bearish": [
                {"label": "Bullish", "net_pnl": round(sum(_num(t.get("net_pnl")) for t in bullish), 2)},
                {"label": "Bearish", "net_pnl": round(sum(_num(t.get("net_pnl")) for t in bearish), 2)},
            ],
            "intraday_vs_btst": [
                {"label": "Intraday", "net_pnl": round(sum(_num(t.get("net_pnl")) for t in intra), 2)},
                {"label": "BTST", "net_pnl": round(sum(_num(t.get("net_pnl")) for t in btst), 2)},
            ],
        },
    }


def serialize_trade(t: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize engine result into persistence/API shape."""
    entry_time = t.get("entry_time")
    exit_time = t.get("exit_time")
    entry_time_s = None
    exit_time_s = None
    if isinstance(entry_time, datetime):
        entry_time_s = entry_time.strftime("%H:%M:%S")
    elif entry_time is not None:
        entry_time_s = str(entry_time)
    if isinstance(exit_time, datetime):
        exit_time_s = exit_time.strftime("%H:%M:%S")
    elif exit_time is not None:
        exit_time_s = str(exit_time)

    td = _as_date(t.get("trade_date"))
    ed = _as_date(t.get("entry_date"))
    xd = _as_date(t.get("exit_date"))
    outcome = None
    if t.get("net_pnl") is not None:
        np = _num(t.get("net_pnl"))
        outcome = "WIN" if np > 0 else ("LOSS" if np < 0 else "FLAT")

    return {
        "trade_date": td.isoformat() if td else None,
        "symbol": t.get("symbol"),
        "direction": t.get("direction"),
        "trade_type": t.get("trade_type"),
        "entry_date": ed.isoformat() if ed else None,
        "entry_time": entry_time_s,
        "entry_price": t.get("entry_price"),
        "exit_date": xd.isoformat() if xd else None,
        "exit_time": exit_time_s,
        "exit_price": t.get("exit_price"),
        "quantity": t.get("quantity"),
        "historical_lot_size": t.get("lot_size") or t.get("quantity"),
        "reference_high": t.get("ref_high"),
        "reference_low": t.get("ref_low"),
        "reference_open": t.get("ref_open"),
        "reference_close": t.get("ref_close"),
        "reference_volume": t.get("ref_volume"),
        "stop_loss": t.get("stop_loss"),
        "target": t.get("target"),
        "risk_reward": t.get("risk_reward"),
        "exit_reason": t.get("exit_reason"),
        "gross_pnl": t.get("gross_pnl"),
        "charges": t.get("charges"),
        "net_pnl": t.get("net_pnl"),
        "net_return_pct": t.get("net_return_pct"),
        "holding_duration_minutes": t.get("holding_minutes"),
        "data_quality_status": t.get("data_quality") or t.get("status"),
        "outcome": outcome,
        "status": t.get("status"),
        "risk_amount": t.get("risk_amount"),
        "reward_amount": t.get("reward_amount"),
        "actual_rr": t.get("actual_rr"),
        "day_high": t.get("day_high"),
        "day_low": t.get("day_low"),
        "source_type": t.get("source_type"),
    }
