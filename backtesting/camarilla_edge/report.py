"""Per-symbol and combined trade metrics, plus the offline HTML dashboard."""

from __future__ import annotations

import html
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from config import Config
from engine import Trade


def trades_frame(trades: list[Trade]) -> pd.DataFrame:
    if not trades:
        return pd.DataFrame(
            columns=[
                "symbol",
                "contract",
                "lot_size",
                "setup",
                "direction",
                "signal_time",
                "entry_time",
                "exit_time",
                "entry_price",
                "exit_price",
                "stop",
                "target",
                "exit_reason",
                "quantity",
                "gross_pnl",
                "costs",
                "net_pnl",
                "hold_minutes",
            ]
        )
    return pd.DataFrame([trade.as_row() for trade in trades])


def summarize(trades: list[Trade], init_cash: float) -> dict:
    nets = np.array([trade.net_pnl for trade in trades], dtype=float)
    if len(nets) == 0:
        return {
            "trades": 0,
            "win_rate": np.nan,
            "avg_win": np.nan,
            "avg_loss": np.nan,
            "profit_factor": np.nan,
            "expectancy": np.nan,
            "net_pnl": 0.0,
            "pnl_per_lot": 0.0,
            "max_drawdown": 0.0,
            "max_drawdown_pct": 0.0,
            "avg_hold_minutes": np.nan,
        }
    wins = nets[nets > 0]
    losses = nets[nets < 0]
    gross_win = float(wins.sum()) if len(wins) else 0.0
    gross_loss = float(-losses.sum()) if len(losses) else 0.0
    if gross_loss > 0:
        profit_factor = gross_win / gross_loss
    elif gross_win > 0:
        profit_factor = np.inf
    else:
        profit_factor = np.nan
    equity = np.cumsum(nets)
    drawdown = _max_drawdown(equity, init_cash)
    total_lots = sum(max(trade.quantity / trade.lot_size, 0) for trade in trades if trade.lot_size)
    return {
        "trades": int(len(nets)),
        "win_rate": float((nets > 0).mean()),
        "avg_win": float(wins.mean()) if len(wins) else 0.0,
        "avg_loss": float(losses.mean()) if len(losses) else 0.0,
        "profit_factor": float(profit_factor) if np.isfinite(profit_factor) else profit_factor,
        "expectancy": float(nets.mean()),
        "net_pnl": float(nets.sum()),
        "pnl_per_lot": float(nets.sum() / total_lots) if total_lots else 0.0,
        "max_drawdown": drawdown[0],
        "max_drawdown_pct": drawdown[1],
        "avg_hold_minutes": float(np.mean([trade.hold_minutes for trade in trades])),
    }


def _max_drawdown(equity: np.ndarray, init_cash: float) -> tuple[float, float]:
    if len(equity) == 0:
        return 0.0, 0.0
    peaks = np.maximum.accumulate(equity)
    drawdowns = equity - peaks
    worst = float(drawdowns.min())
    worst_at = int(drawdowns.argmin())
    peak_equity = init_cash + float(peaks[worst_at])
    pct = worst / peak_equity if peak_equity else 0.0
    return worst, pct


def group_summary(trades: list[Trade], key: str) -> pd.DataFrame:
    if not trades:
        return pd.DataFrame(columns=["group", "trades", "win_rate", "net_pnl", "expectancy"])
    rows = []
    buckets: dict[str, list[Trade]] = {}
    for trade in trades:
        buckets.setdefault(str(getattr(trade, key)), []).append(trade)
    for name, bucket in sorted(buckets.items()):
        stats = summarize(bucket, init_cash=1.0)
        rows.append(
            {
                "group": name,
                "trades": stats["trades"],
                "win_rate": stats["win_rate"],
                "net_pnl": stats["net_pnl"],
                "expectancy": stats["expectancy"],
            }
        )
    return pd.DataFrame(rows)


def equity_curve(trades: list[Trade]) -> pd.DataFrame:
    if not trades:
        return pd.DataFrame(columns=["exit_time", "net_pnl", "equity", "drawdown"])
    ordered = sorted(trades, key=lambda trade: trade.exit_time)
    frame = pd.DataFrame(
        {
            "exit_time": [trade.exit_time for trade in ordered],
            "net_pnl": [trade.net_pnl for trade in ordered],
        }
    )
    frame["equity"] = frame["net_pnl"].cumsum()
    frame["drawdown"] = frame["equity"] - frame["equity"].cummax()
    return frame


def daily_strategy_returns(trades: list[Trade], sessions: pd.DatetimeIndex, init_cash: float) -> pd.Series:
    days = pd.DatetimeIndex(sorted({pd.Timestamp(day).normalize() for day in sessions}))
    if days.tz is not None:
        days = days.tz_convert("Asia/Kolkata").tz_localize(None)
    pnl = pd.Series(0.0, index=days)
    for trade in trades:
        day = pd.Timestamp(trade.exit_time)
        if day.tzinfo is not None:
            day = day.tz_convert("Asia/Kolkata").tz_localize(None)
        day = day.normalize()
        if day in pnl.index:
            pnl.loc[day] += trade.net_pnl
    returns = pnl / float(init_cash)
    returns.name = "Camarilla Edge"
    return returns


def buy_hold_returns(frames: dict[str, pd.DataFrame]) -> pd.Series:
    """Equal-weight close-to-close return of the same futures contracts."""
    daily = []
    for frame in frames.values():
        if frame.empty:
            continue
        ist = frame.copy()
        if ist.index.tz is None:
            ist.index = ist.index.tz_localize("Asia/Kolkata")
        else:
            ist.index = ist.index.tz_convert("Asia/Kolkata")
        closes = ist["close"].groupby(ist.index.date).last()
        daily.append(closes.pct_change())
    if not daily:
        return pd.Series(dtype=float, name="Equal-weight futures buy and hold")
    book = pd.concat(daily, axis=1)
    series = book.mean(axis=1).dropna()
    series.index = pd.to_datetime(series.index)
    series.name = "Equal-weight futures buy and hold"
    return series


def render_dashboard(
    path: Path,
    *,
    per_symbol: pd.DataFrame,
    combined: dict,
    by_setup: pd.DataFrame,
    by_exit: pd.DataFrame,
    trades: pd.DataFrame,
    unresolved: list[str],
    equity: pd.DataFrame,
    cfg: Config,
    narrative: str,
    benchmark_note: str,
) -> None:
    figure = _equity_figure(equity)
    chart = figure.to_html(full_html=False, include_plotlyjs="cdn") if figure is not None else ""
    parts = [
        "<!DOCTYPE html>",
        "<html lang='en'><head><meta charset='utf-8'>",
        "<title>Camarilla Edge futures backtest</title>",
        "<style>",
        "body{font-family:Georgia,serif;background:#12141a;color:#e8e6e3;margin:0;padding:32px;}",
        "h1,h2{font-weight:500;letter-spacing:0.01em;}",
        "p,li{line-height:1.5;max-width:980px;}",
        "table{border-collapse:collapse;width:100%;margin:12px 0 28px;font-family:ui-sans-serif,system-ui;font-size:13px;}",
        "th,td{border-bottom:1px solid #2c3140;padding:8px 10px;text-align:right;}",
        "th:first-child,td:first-child{text-align:left;}",
        "th{color:#9aa3b5;font-weight:600;}",
        ".note{color:#f0c674;}",
        "</style></head><body>",
        "<h1>Camarilla Edge, current-month stock futures</h1>",
        f"<p>{html.escape(narrative)}</p>",
        "<h2>Rules used</h2><ul>",
        f"<li>Reversal close band {cfg.reversal_band_pct:.0f}% of H3-L3. Breakout trigger band {cfg.breakout_band_pct:.0f}% of H4-H5 or L4-L5.</li>",
        f"<li>Breakout trigger: price breaks the signal candle's {html.escape(cfg.breakout_trigger)}. Entry is that trigger candle's close.</li>",
        f"<li>Cutoff {cfg.cutoff_hour:02d}:{cfg.cutoff_minute:02d} IST. Slippage {cfg.slippage_points:.2f} points. Brokerage Rs {cfg.brokerage_per_order:.0f} per order. Statutory {cfg.statutory_fee_rate:.5%} per side.</li>",
        f"<li>Previous-day entry mode: {'on' if cfg.previous_day_entry_mode else 'off'}. Quantity: 1 lot. One open trade per symbol.</li>",
        "</ul>",
        f"<p>{html.escape(benchmark_note)}</p>",
        "<h2>Combined</h2>",
        _metrics_table(pd.DataFrame([{"symbol": "ALL", **_public_metrics(combined)}])),
        "<h2>Per symbol</h2>",
        _frame_table(per_symbol),
        "<h2>By setup</h2>",
        _frame_table(_format_groups(by_setup)),
        "<h2>By exit</h2>",
        _frame_table(_format_groups(by_exit)),
    ]
    if unresolved:
        parts.append("<h2>Unresolved symbols</h2><ul>")
        for line in unresolved:
            parts.append(f"<li class='note'>{html.escape(line)}</li>")
        parts.append("</ul>")
    if chart:
        parts.append("<h2>Equity and drawdown</h2>")
        parts.append(chart)
    parts.append("<h2>Trades</h2>")
    parts.append(_frame_table(trades))
    parts.append("</body></html>")
    path.write_text("\n".join(parts), encoding="utf-8")


def _public_metrics(stats: dict) -> dict:
    return {
        "trades": stats["trades"],
        "win_rate": _pct(stats["win_rate"]),
        "avg_win": _inr(stats["avg_win"]),
        "avg_loss": _inr(stats["avg_loss"]),
        "profit_factor": _num(stats["profit_factor"]),
        "expectancy": _inr(stats["expectancy"]),
        "net_pnl": _inr(stats["net_pnl"]),
        "pnl_per_lot": _inr(stats["pnl_per_lot"]),
        "max_drawdown": _inr(stats["max_drawdown"]),
        "avg_hold_minutes": _num(stats["avg_hold_minutes"]),
    }


def _format_groups(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame
    out = frame.copy()
    out["win_rate"] = out["win_rate"].map(_pct)
    out["net_pnl"] = out["net_pnl"].map(_inr)
    out["expectancy"] = out["expectancy"].map(_inr)
    return out


def _metrics_table(frame: pd.DataFrame) -> str:
    return _frame_table(frame)


def _frame_table(frame: pd.DataFrame) -> str:
    if frame is None or frame.empty:
        return "<p>None.</p>"
    shown = frame.copy()
    headers = "".join(f"<th>{html.escape(str(column))}</th>" for column in shown.columns)
    body = []
    for _, row in shown.iterrows():
        cells = "".join(f"<td>{html.escape(str(value))}</td>" for value in row.tolist())
        body.append(f"<tr>{cells}</tr>")
    return "<table><thead><tr>" + headers + "</tr></thead><tbody>" + "".join(body) + "</tbody></table>"


def _equity_figure(equity: pd.DataFrame):
    if equity.empty:
        return None
    figure = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.7, 0.3], vertical_spacing=0.06)
    figure.add_trace(
        go.Scatter(x=equity["exit_time"], y=equity["equity"], name="Equity INR", line={"color": "#8ab4f8"}),
        row=1,
        col=1,
    )
    figure.add_trace(
        go.Scatter(x=equity["exit_time"], y=equity["drawdown"], name="Drawdown INR", line={"color": "#f28b82"}),
        row=2,
        col=1,
    )
    figure.update_layout(template="plotly_dark", height=640, margin={"l": 40, "r": 20, "t": 30, "b": 30}, legend={"orientation": "h"})
    return figure


def _pct(value) -> str:
    if value is None or (isinstance(value, float) and not np.isfinite(value)):
        return "-"
    return f"{value * 100:.1f}%"


def _inr(value) -> str:
    if value is None or (isinstance(value, float) and not np.isfinite(value)):
        return "-"
    return f"{value:,.0f}"


def _num(value) -> str:
    if value is None or (isinstance(value, float) and not np.isfinite(value)):
        if value == np.inf:
            return "inf"
        return "-"
    return f"{value:.2f}"


def ranking_frame(per_symbol: pd.DataFrame, *, min_trades: int = 5) -> pd.DataFrame:
    """Numeric per-symbol stats suitable for profit-factor / net-PnL rankings."""
    if per_symbol is None or per_symbol.empty:
        return pd.DataFrame(
            columns=[
                "symbol",
                "contract",
                "lot_size",
                "trades",
                "win_rate",
                "profit_factor",
                "net_pnl",
                "expectancy",
                "max_drawdown",
            ]
        )
    frame = per_symbol.copy()
    for column in ("trades", "lot_size", "win_rate", "profit_factor", "net_pnl", "expectancy", "max_drawdown"):
        if column not in frame.columns:
            frame[column] = np.nan
    frame["trades"] = pd.to_numeric(frame["trades"], errors="coerce").fillna(0).astype(int)
    frame = frame[frame["trades"] >= int(min_trades)].copy()
    for column in ("win_rate", "profit_factor", "net_pnl", "expectancy", "max_drawdown"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame.reset_index(drop=True)


def top_and_next(
    frame: pd.DataFrame,
    column: str,
    *,
    n: int = 10,
    ascending: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return the top N and next N rows sorted by column."""
    if frame.empty or column not in frame.columns:
        empty = frame.iloc[0:0].copy()
        return empty, empty
    ranked = frame.copy()
    # Infinite profit factors sort above finite values when descending.
    if column == "profit_factor" and not ascending:
        ranked = ranked.assign(
            _sort_key=ranked["profit_factor"].replace([np.inf, -np.inf], [1e18, -1e18])
        ).sort_values("_sort_key", ascending=False, na_position="last")
        ranked = ranked.drop(columns="_sort_key")
    else:
        ranked = ranked.sort_values(column, ascending=ascending, na_position="last")
    top = ranked.head(n).reset_index(drop=True)
    nxt = ranked.iloc[n : n * 2].reset_index(drop=True)
    return top, nxt


def format_rank_table(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame
    out = frame[
        [
            "symbol",
            "contract",
            "lot_size",
            "trades",
            "win_rate",
            "profit_factor",
            "net_pnl",
            "expectancy",
            "max_drawdown",
        ]
    ].copy()
    out["win_rate"] = out["win_rate"].map(_pct)
    out["profit_factor"] = out["profit_factor"].map(_num)
    out["net_pnl"] = out["net_pnl"].map(_inr)
    out["expectancy"] = out["expectancy"].map(_inr)
    out["max_drawdown"] = out["max_drawdown"].map(_inr)
    return out


def plain_language(combined: dict, benchmark_return: float, init_cash: float) -> str:
    trades = combined["trades"]
    if trades == 0:
        return "The book produced no completed trades. Levels, filters, or the cutoff left every symbol flat."
    win = combined["win_rate"] * 100 if np.isfinite(combined["win_rate"]) else 0
    net = combined["net_pnl"]
    dd = combined["max_drawdown"]
    hold = combined["avg_hold_minutes"]
    result = "made money" if net > 0 else "lost money"
    return (
        f"Across {trades} one-lot futures trades the book {result}, with a net result of Rs {net:,.0f} "
        f"after slippage, brokerage and statutory charges. About {win:.0f}% of trades were winners. "
        f"The average winner was Rs {combined['avg_win']:,.0f} and the average loser was Rs {combined['avg_loss']:,.0f}. "
        f"Expectancy, the average rupee result per trade, was Rs {combined['expectancy']:,.0f}. "
        f"The deepest drop from a peak in closed-trade equity was Rs {abs(dd):,.0f}, "
        f"which is {combined['max_drawdown_pct'] * 100:.1f}% of a Rs {init_cash:,.0f} book at that peak. "
        f"A typical trade was held for {hold:.0f} minutes. "
        f"An equal-weight buy-and-hold of the same futures returned {benchmark_return * 100:.1f}% over the cached sessions."
    )
