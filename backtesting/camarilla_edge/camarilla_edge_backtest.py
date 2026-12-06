"""Current-month Camarilla Edge backtest for NSE stock futures.

Fetches 5-minute futures history from OpenAlgo, caches it in IST, and
replays the V10 reversal and breakout rules. Cash prices are not used.

Default roots are the original ten. Pass --universe arbitrage_master for
the full stock-futures book from arbitrage_master (indexes excluded).
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import vectorbt as vbt

from config import Config, pine_chart_config
from data import (
    ROOTS,
    UNIVERSE_PATH,
    client_from_env,
    default_window,
    load_arbitrage_stock_roots,
    load_or_fetch,
    resolve_current_month_future,
    write_arbitrage_stock_roots,
)
from engine import Trade, run_backtest
from report import (
    buy_hold_returns,
    daily_strategy_returns,
    equity_curve,
    format_rank_table,
    group_summary,
    plain_language,
    ranking_frame,
    render_dashboard,
    summarize,
    top_and_next,
    trades_frame,
)

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("camarilla_edge")
HERE = Path(__file__).resolve().parent


def main() -> None:
    parser = argparse.ArgumentParser(description="Camarilla Edge futures backtest")
    parser.add_argument("--refresh", action="store_true", help="Ignore the local cache and fetch again")
    parser.add_argument(
        "--universe",
        choices=("roots", "arbitrage_master"),
        default="roots",
        help="roots = original ten; arbitrage_master = full stock universe",
    )
    parser.add_argument("--roots", nargs="*", default=None, help="Optional explicit stock roots")
    parser.add_argument("--min-trades", type=int, default=5, help="Minimum trades for ranking tables")
    parser.add_argument("--pause", type=float, default=0.35, help="Seconds between OpenAlgo history fetches")
    parser.add_argument("--resolve-pause", type=float, default=0.05, help="Seconds between symbol-master searches")
    parser.add_argument("--slippage", type=float, default=None)
    parser.add_argument("--brokerage", type=float, default=None)
    parser.add_argument("--breakout-band", type=float, default=None)
    parser.add_argument("--reversal-band", type=float, default=None)
    parser.add_argument("--trigger", choices=("close", "extreme"), default=None)
    parser.add_argument("--previous-day-entry", action="store_true")
    parser.add_argument("--cutoff-hour", type=int, default=None)
    parser.add_argument("--cutoff-minute", type=int, default=None)
    parser.add_argument("--skip-adanigreen-check", action="store_true")
    parser.add_argument("--write-universe-snapshot", action="store_true")
    args = parser.parse_args()

    cfg = _config_from_args(args)
    as_of = date.today()
    start, end = default_window(as_of)
    client = client_from_env()
    roots, excluded = _select_roots(args)
    if excluded:
        log.info("Excluded index underlyings: %s", ", ".join(excluded))
    log.info(
        "Universe=%s roots=%s window=%s to %s min_trades=%s",
        args.universe if not args.roots else "custom",
        len(roots),
        start.isoformat(),
        end.isoformat(),
        args.min_trades,
    )

    contracts = []
    unresolved = []
    for index, root in enumerate(roots):
        if index and args.resolve_pause > 0:
            time.sleep(args.resolve_pause)
        contract = resolve_current_month_future(client, root, as_of)
        contracts.append(contract)
        if contract.resolved:
            log.info(
                "RESOLVED %s -> %s expiry %s lot %s",
                root,
                contract.symbol,
                contract.expiry.isoformat(),
                contract.lot_size,
            )
        else:
            unresolved.append(f"{root}: {contract.note}")
            log.info("UNRESOLVED %s: %s", root, contract.note)

    trades: list[Trade] = []
    frames: dict[str, pd.DataFrame] = {}
    per_rows = []
    failed = []
    for contract in contracts:
        if not contract.resolved:
            continue
        try:
            bars = load_or_fetch(
                client,
                contract,
                start,
                end,
                refresh=args.refresh,
                pause_seconds=args.pause,
            )
            symbol_trades, cancelled, prepared = run_backtest(
                bars,
                cfg,
                symbol=contract.root,
                contract=contract.symbol,
                lot_size=contract.lot_size,
            )
        except Exception as exc:
            failed.append(f"{contract.root}: {exc}")
            log.info("FAILED %s: %s", contract.root, exc)
            continue
        trades.extend(symbol_trades)
        frames[contract.root] = prepared
        stats = summarize(symbol_trades, cfg.init_cash)
        per_rows.append(
            {
                "symbol": contract.root,
                "contract": contract.symbol,
                "lot_size": contract.lot_size,
                "trades": stats["trades"],
                "win_rate": stats["win_rate"],
                "avg_win": stats["avg_win"],
                "avg_loss": stats["avg_loss"],
                "profit_factor": stats["profit_factor"],
                "expectancy": stats["expectancy"],
                "net_pnl": stats["net_pnl"],
                "pnl_per_lot": stats["pnl_per_lot"],
                "max_drawdown": stats["max_drawdown"],
                "avg_hold_minutes": stats["avg_hold_minutes"],
            }
        )
        log.info(
            "%s trades=%s net=%.0f pf=%s cancelled_pending=%s bars=%s",
            contract.root,
            stats["trades"],
            stats["net_pnl"],
            _pf(stats["profit_factor"]),
            len(cancelled),
            len(prepared),
        )

    combined = summarize(trades, cfg.init_cash)
    sessions = _session_index(frames)
    strategy_returns = daily_strategy_returns(trades, sessions, cfg.init_cash)
    strategy_returns.name = "Camarilla Edge - stock futures"
    benchmark = buy_hold_returns(frames)
    benchmark = benchmark.reindex(strategy_returns.index).fillna(0.0)
    benchmark.name = "Equal-weight futures buy and hold"
    bench_total = float((1.0 + benchmark).prod() - 1.0) if len(benchmark) else 0.0
    bench_dd = _return_drawdown(benchmark)

    log.info("")
    log.info(plain_language(combined, bench_total, cfg.init_cash))
    log.info("")
    comparison = pd.DataFrame(
        {
            "Strategy": [
                f"{combined['net_pnl']:,.0f}",
                _ratio(strategy_returns),
                _ratio(strategy_returns, "sortino"),
                f"{combined['max_drawdown_pct'] * 100:.2f}%",
                f"{combined['win_rate'] * 100:.1f}%" if combined["trades"] else "-",
                str(combined["trades"]),
                _pf(combined["profit_factor"]),
            ],
            "Equal-weight futures": [
                "-",
                _ratio(benchmark),
                _ratio(benchmark, "sortino"),
                f"{bench_dd * 100:.2f}%",
                "-",
                "-",
                "-",
            ],
        },
        index=["Net P&L (INR)", "Sharpe", "Sortino", "Max drawdown", "Win rate", "Trades", "Profit factor"],
    )
    log.info("\n%s", comparison.to_string())

    by_setup = group_summary(trades, "setup")
    by_exit = group_summary(trades, "exit_reason")
    trade_rows = trades_frame(trades)
    if args.universe == "arbitrage_master":
        trade_path = HERE / "camarilla_edge_universe_trades.csv"
        dashboard = HERE / "camarilla_edge_universe_dashboard.html"
        tearsheet = HERE / "camarilla_edge_universe_openstatz.html"
        ranking_path = HERE / "camarilla_edge_universe_rankings.csv"
        per_path = HERE / "camarilla_edge_universe_per_symbol.csv"
    else:
        trade_path = HERE / "camarilla_edge_trades.csv"
        dashboard = HERE / "camarilla_edge_dashboard.html"
        tearsheet = HERE / "camarilla_edge_openstatz.html"
        ranking_path = HERE / "camarilla_edge_rankings.csv"
        per_path = HERE / "camarilla_edge_per_symbol.csv"

    trade_rows.to_csv(trade_path, index=False)
    log.info("Trade log: %s", trade_path)

    per_symbol = pd.DataFrame(per_rows)
    if not per_symbol.empty:
        per_symbol.to_csv(per_path, index=False)
        log.info("Per-symbol stats: %s", per_path)

    ranked = ranking_frame(per_symbol, min_trades=args.min_trades)
    pf_top, pf_next = top_and_next(ranked, "profit_factor", n=10)
    pnl_top, pnl_next = top_and_next(ranked, "net_pnl", n=10)
    _log_rank_block(f"Top 10 by profit factor (min trades={args.min_trades})", pf_top)
    _log_rank_block(f"Next 10 by profit factor (min trades={args.min_trades})", pf_next)
    _log_rank_block(f"Top 10 by net PnL (min trades={args.min_trades})", pnl_top)
    _log_rank_block(f"Next 10 by net PnL (min trades={args.min_trades})", pnl_next)

    ranking_rows = []
    for label, frame in (
        ("pf_top10", pf_top),
        ("pf_next10", pf_next),
        ("pnl_top10", pnl_top),
        ("pnl_next10", pnl_next),
    ):
        block = frame.copy()
        block.insert(0, "rank_group", label)
        ranking_rows.append(block)
    if ranking_rows:
        pd.concat(ranking_rows, ignore_index=True).to_csv(ranking_path, index=False)
        log.info("Rankings: %s", ranking_path)

    display = per_symbol.copy()
    if not display.empty:
        display["win_rate"] = display["win_rate"].map(lambda v: f"{v * 100:.1f}%" if pd.notna(v) else "-")
        display["avg_win"] = display["avg_win"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["avg_loss"] = display["avg_loss"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["profit_factor"] = display["profit_factor"].map(_pf)
        display["expectancy"] = display["expectancy"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["net_pnl"] = display["net_pnl"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["pnl_per_lot"] = display["pnl_per_lot"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["max_drawdown"] = display["max_drawdown"].map(lambda v: f"{v:,.0f}" if pd.notna(v) else "-")
        display["avg_hold_minutes"] = display["avg_hold_minutes"].map(
            lambda v: f"{v:.0f}" if pd.notna(v) else "-"
        )

    notes = list(unresolved)
    notes.extend(failed)
    render_dashboard(
        dashboard,
        per_symbol=display,
        combined=combined,
        by_setup=by_setup,
        by_exit=by_exit,
        trades=trade_rows if len(trade_rows) <= 5000 else trade_rows.head(5000),
        unresolved=notes,
        equity=equity_curve(trades),
        cfg=cfg,
        narrative=plain_language(combined, bench_total, cfg.init_cash),
        benchmark_note=(
            "Benchmark is the equal-weight close-to-close return of these futures. "
            "Cash prices are not used for levels, indicators, or the benchmark. "
            f"Ranking filter: at least {args.min_trades} completed trades."
        ),
    )
    log.info("Dashboard: %s", dashboard)
    _write_tearsheet(strategy_returns, benchmark, tearsheet)

    log.info(
        "Resolved=%s unresolved=%s failed=%s traded_symbols=%s",
        sum(1 for c in contracts if c.resolved),
        len(unresolved),
        len(failed),
        len(frames),
    )
    if unresolved and len(unresolved) <= 40:
        for line in unresolved:
            log.info("  unresolved: %s", line)
    if failed and len(failed) <= 40:
        for line in failed:
            log.info("  failed: %s", line)

    if args.universe == "roots" and not args.roots and not args.skip_adanigreen_check:
        _validate_adanigreen(client, start, end, cfg, args.refresh)


def _select_roots(args) -> tuple[list[str], list[str]]:
    if args.roots:
        cleaned = [str(root).strip().upper() for root in args.roots if str(root).strip()]
        return cleaned, []
    if args.universe == "arbitrage_master":
        roots, excluded = load_arbitrage_stock_roots()
        if args.write_universe_snapshot:
            write_arbitrage_stock_roots(roots + excluded, UNIVERSE_PATH)
            log.info("Wrote universe snapshot: %s (%s rows)", UNIVERSE_PATH, len(roots) + len(excluded))
        return roots, excluded
    return list(ROOTS), []


def _log_rank_block(title: str, frame: pd.DataFrame) -> None:
    log.info("")
    log.info(title)
    if frame.empty:
        log.info("(none)")
        return
    log.info("\n%s", format_rank_table(frame).to_string(index=False))


def _config_from_args(args) -> Config:
    values = {}
    if args.slippage is not None:
        values["slippage_points"] = args.slippage
    if args.brokerage is not None:
        values["brokerage_per_order"] = args.brokerage
    if args.breakout_band is not None:
        values["breakout_band_pct"] = args.breakout_band
    if args.reversal_band is not None:
        values["reversal_band_pct"] = args.reversal_band
    if args.trigger is not None:
        values["breakout_trigger"] = args.trigger
    if args.previous_day_entry:
        values["previous_day_entry_mode"] = True
    if args.cutoff_hour is not None:
        values["cutoff_hour"] = args.cutoff_hour
    if args.cutoff_minute is not None:
        values["cutoff_minute"] = args.cutoff_minute
    return Config(**values)


def _pf(value) -> str:
    if value is None or (isinstance(value, float) and not np.isfinite(value)):
        if value == np.inf:
            return "inf"
        return "-"
    return f"{value:.2f}"


def _ratio(returns: pd.Series, kind: str = "sharpe") -> str:
    clean = returns.dropna()
    if len(clean) < 2 or float(clean.std()) == 0:
        return "-"
    index = pd.DatetimeIndex(pd.to_datetime(clean.index))
    if index.tz is not None:
        index = index.tz_convert("Asia/Kolkata").tz_localize(None)
    clean = pd.Series(clean.to_numpy(), index=index)
    try:
        accessor = clean.vbt.returns(freq="D")
        value = accessor.sortino_ratio() if kind == "sortino" else accessor.sharpe_ratio()
    except (ValueError, TypeError):
        downside = clean[clean < 0]
        denom = np.sqrt((downside.pow(2).sum()) / len(clean)) if kind == "sortino" else clean.std(ddof=1)
        value = clean.mean() / denom * np.sqrt(252) if denom else np.nan
    if not np.isfinite(value):
        return "-"
    return f"{float(value):.2f}"


def _return_drawdown(returns: pd.Series) -> float:
    if returns.empty:
        return 0.0
    curve = (1.0 + returns.fillna(0.0)).cumprod()
    peak = curve.cummax()
    return float((curve / peak - 1.0).min())


def _session_index(frames: dict[str, pd.DataFrame]) -> pd.DatetimeIndex:
    stamps = []
    for frame in frames.values():
        if not frame.empty:
            stamps.append(frame.index)
    if not stamps:
        return pd.DatetimeIndex([])
    return stamps[0].append(stamps[1:]) if len(stamps) > 1 else stamps[0]


def _write_tearsheet(strategy: pd.Series, benchmark: pd.Series, path: Path) -> None:
    try:
        import openstatz as ostz
    except ImportError:
        log.info("OpenStatz is not installed; skipped the tearsheet")
        return
    if strategy.empty:
        log.info("No session returns; skipped the tearsheet")
        return
    ostz.dashboard(
        strategy,
        benchmark=benchmark,
        output=str(path),
        title="Camarilla Edge futures",
        open_browser=False,
    )
    log.info("Tearsheet: %s", path)


def _validate_adanigreen(client, start, end, cfg: Config, refresh: bool) -> None:
    """Check the two ADANIGREEN chart events from December 2026."""
    contract = resolve_current_month_future(client, "ADANIGREEN", date.today())
    if not contract.resolved:
        log.info("UNRESOLVED ADANIGREEN: %s", contract.note)
        return
    bars = load_or_fetch(client, contract, start, end, refresh=refresh)
    log.info("ADANIGREEN chart check on %s lot %s", contract.symbol, contract.lot_size)
    chart_cfg = pine_chart_config(
        slippage_points=cfg.slippage_points,
        brokerage_per_order=cfg.brokerage_per_order,
        statutory_fee_rate=cfg.statutory_fee_rate,
    )
    for label, rule in (("requested rules", cfg), ("chart study rules", chart_cfg)):
        symbol_trades, cancelled, _ = run_backtest(
            bars,
            rule,
            symbol="ADANIGREEN",
            contract=contract.symbol,
            lot_size=contract.lot_size,
        )
        morning = _find(symbol_trades, "2026-12-01", "09:30", "bear_breakout_l4")
        ten_fifteen_fill = _find(symbol_trades, "2026-12-04", "10:15", "bear_breakout_l4")
        ten_fifteen_signal = [
            trade
            for trade in symbol_trades
            if trade.setup == "bear_breakout_l4" and _day(trade.signal_time) == "2026-12-04" and _clock(trade.signal_time) == "10:00"
        ]
        pending = [
            item
            for item in cancelled
            if item.setup == "bear_breakout_l4" and _day(item.signal_time) == "2026-12-04"
        ]
        log.info("--- %s ---", label)
        if morning:
            trade = morning[0]
            log.info(
                "1 Dec 09:30 bearish breakthrough: signal %s entry %s exit %s %s at %.2f",
                _stamp(trade.signal_time),
                _stamp(trade.entry_time),
                _stamp(trade.exit_time),
                trade.exit_reason,
                trade.entry_price,
            )
        else:
            log.info("1 Dec 09:30 bearish breakthrough: not found")
        if ten_fifteen_fill:
            log.info("4 Dec 10:15 breakthrough filled as its own trade")
        elif ten_fifteen_signal:
            trade = ten_fifteen_signal[0]
            log.info(
                "4 Dec 10:15 candle is inside the 10:00 breakthrough. Filled %s at %.2f, exit %s %s",
                _stamp(trade.entry_time),
                trade.entry_price,
                _stamp(trade.exit_time),
                trade.exit_reason,
            )
        elif pending:
            last = pending[-1]
            log.info(
                "4 Dec breakthrough stayed pending from %s and ended %s. The 10:15 candle did not fill.",
                _stamp(last.signal_time),
                last.reason,
            )
        else:
            log.info("4 Dec 10:15 breakthrough: not found")


def _find(trades, day, clock, setup):
    return [
        trade
        for trade in trades
        if trade.setup == setup
        and (_day(trade.signal_time) == day or _day(trade.entry_time) == day)
        and (_clock(trade.signal_time) == clock or _clock(trade.entry_time) == clock)
    ]


def _day(stamp: pd.Timestamp) -> str:
    stamp = pd.Timestamp(stamp)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Kolkata")
    return stamp.strftime("%Y-%m-%d")


def _clock(stamp: pd.Timestamp) -> str:
    stamp = pd.Timestamp(stamp)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Kolkata")
    return stamp.strftime("%H:%M")


def _stamp(stamp: pd.Timestamp) -> str:
    stamp = pd.Timestamp(stamp)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Kolkata")
    return stamp.strftime("%Y-%m-%d %H:%M")


if __name__ == "__main__":
    main()
