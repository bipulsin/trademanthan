"""Replay production engine against cached Parquet vs camarilla_edge_trades.csv."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from backend.services.camarilla_edge.config import production_engine_config
from backend.services.camarilla_edge.core.engine import run_backtest
from backend.services.camarilla_edge.data import load_parquet

BACKTEST_DIR = Path(__file__).resolve().parents[3] / "backtesting" / "camarilla_edge"
CACHE_DIR = BACKTEST_DIR / "cache"
BASELINE_CSV = BACKTEST_DIR / "camarilla_edge_trades.csv"

COMPARE_FIELDS = (
    "symbol",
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
)


def _norm_ts(v) -> str:
    t = pd.Timestamp(v)
    if t.tzinfo is None:
        t = t.tz_localize("Asia/Kolkata")
    else:
        t = t.tz_convert("Asia/Kolkata")
    return t.isoformat()


def _trade_key(row: Dict[str, Any]) -> tuple:
    return (
        str(row["symbol"]).upper(),
        str(row["setup"]),
        _norm_ts(row["signal_time"]),
        str(row["direction"]).upper(),
    )


def _approx_equal(a, b, tol: float = 1e-6) -> bool:
    try:
        return abs(float(a) - float(b)) <= tol
    except Exception:
        return str(a) == str(b)


def discover_cache_symbols() -> List[str]:
    if not BASELINE_CSV.is_file():
        return []
    df = pd.read_csv(BASELINE_CSV)
    return sorted({str(s).upper() for s in df["symbol"].unique()})


def parquet_for_symbol(symbol: str) -> Optional[Path]:
    sym = symbol.upper()
    matches = sorted(CACHE_DIR.glob(f"{sym}*FUT*_5m.parquet"))
    if matches:
        return matches[0]
    matches = sorted(CACHE_DIR.glob(f"{sym}*_5m.parquet"))
    return matches[0] if matches else None


def replay_symbol(symbol: str, *, lot_size: Optional[int] = None) -> List[Dict[str, Any]]:
    path = parquet_for_symbol(symbol)
    if path is None:
        raise FileNotFoundError(f"no parquet cache for {symbol}")
    bars = load_parquet(str(path))
    baseline = pd.read_csv(BASELINE_CSV)
    sub = baseline[baseline["symbol"].str.upper() == symbol.upper()]
    lot = int(lot_size or (sub["lot_size"].iloc[0] if len(sub) else 1))
    contract = str(sub["contract"].iloc[0]) if len(sub) else path.stem.replace("_5m", "")
    cfg = production_engine_config()
    trades, _cancelled, _prep = run_backtest(
        bars, cfg, symbol=symbol.upper(), contract=contract, lot_size=lot
    )
    return [t.as_row() for t in trades]


def compare_symbol(symbol: str) -> Dict[str, Any]:
    baseline = pd.read_csv(BASELINE_CSV)
    expected = baseline[baseline["symbol"].str.upper() == symbol.upper()].copy()
    produced = replay_symbol(symbol)
    exp_rows = expected.to_dict(orient="records")
    exp_map = {_trade_key(r): r for r in exp_rows}
    got_map = {_trade_key(r): r for r in produced}
    missing = [k for k in exp_map if k not in got_map]
    extra = [k for k in got_map if k not in exp_map]
    mismatches = []
    for key in sorted(set(exp_map) & set(got_map), key=str):
        e, g = exp_map[key], got_map[key]
        diffs = {}
        for field in COMPARE_FIELDS:
            if field in ("signal_time", "entry_time", "exit_time"):
                if _norm_ts(e[field]) != _norm_ts(g[field]):
                    diffs[field] = {"expected": _norm_ts(e[field]), "got": _norm_ts(g[field])}
            elif field in ("entry_price", "exit_price", "stop", "target"):
                if not _approx_equal(e[field], g[field], tol=1e-4):
                    diffs[field] = {"expected": e[field], "got": g[field]}
            else:
                if str(e[field]).upper() != str(g[field]).upper():
                    diffs[field] = {"expected": e[field], "got": g[field]}
        if diffs:
            mismatches.append({"key": key, "diffs": diffs})
    return {
        "symbol": symbol.upper(),
        "expected": len(exp_rows),
        "produced": len(produced),
        "missing": len(missing),
        "extra": len(extra),
        "mismatches": len(mismatches),
        "ok": not missing and not extra and not mismatches,
        "missing_keys": missing[:10],
        "extra_keys": extra[:10],
        "mismatch_samples": mismatches[:10],
    }


def run_parity_report(symbols: Optional[List[str]] = None) -> Dict[str, Any]:
    syms = symbols or discover_cache_symbols()
    results = []
    for sym in syms:
        try:
            results.append(compare_symbol(sym))
        except Exception as exc:
            results.append({"symbol": sym, "ok": False, "error": str(exc)})
    ok = all(r.get("ok") for r in results) if results else False
    return {
        "ok": ok,
        "symbols": len(results),
        "passed": sum(1 for r in results if r.get("ok")),
        "failed": sum(1 for r in results if not r.get("ok")),
        "results": results,
        "baseline_csv": str(BASELINE_CSV),
    }


def adanigreen_dec_regressions() -> Dict[str, Any]:
    """Specific Dec regressions from the product brief (if parquet available)."""
    path = parquet_for_symbol("ADANIGREEN")
    if path is None:
        return {"ok": False, "skipped": True, "reason": "no ADANIGREEN parquet"}
    bars = load_parquet(str(path))
    cfg = production_engine_config()
    trades, cancelled, _ = run_backtest(
        bars, cfg, symbol="ADANIGREEN", contract="ADANIGREEN29DEC26FUT", lot_size=600
    )
    dec = [t for t in trades if pd.Timestamp(t.entry_time).month == 12 and pd.Timestamp(t.entry_time).year == 2026]
    checks = []

    def _find(day, entry_hhmm, entry_px):
        for t in dec:
            et = pd.Timestamp(t.entry_time).tz_convert("Asia/Kolkata")
            if et.day == day and et.strftime("%H:%M") == entry_hhmm and abs(float(t.entry_price) - entry_px) < 0.05:
                return t
        return None

    t1 = _find(1, "09:40", 1243.10)
    checks.append(
        {
            "name": "Dec1 bear L4 entry 09:40 @1243.10 TP 09:55",
            "ok": bool(
                t1
                and t1.setup == "bear_breakout_l4"
                and t1.direction == "SHORT"
                and pd.Timestamp(t1.signal_time).tz_convert("Asia/Kolkata").strftime("%H:%M") == "09:30"
                and pd.Timestamp(t1.exit_time).tz_convert("Asia/Kolkata").strftime("%H:%M") == "09:55"
                and t1.exit_reason == "tp"
            ),
            "trade": t1.as_row() if t1 else None,
        }
    )
    t4 = _find(4, "10:10", 1219.80)
    checks.append(
        {
            "name": "Dec4 entry 10:10 @1219.80 TP 10:30",
            "ok": bool(
                t4
                and t4.setup == "bear_breakout_l4"
                and pd.Timestamp(t4.signal_time).tz_convert("Asia/Kolkata").strftime("%H:%M") == "10:00"
                and pd.Timestamp(t4.exit_time).tz_convert("Asia/Kolkata").strftime("%H:%M") == "10:30"
                and t4.exit_reason == "tp"
            ),
            "trade": t4.as_row() if t4 else None,
        }
    )
    day4 = [t for t in dec if pd.Timestamp(t.entry_time).day == 4]
    checks.append(
        {
            "name": "Dec4 10:15 not a second trade",
            "ok": len(day4) == 1,
            "count": len(day4),
        }
    )
    return {"ok": all(c["ok"] for c in checks), "checks": checks, "dec_trades": len(dec)}
