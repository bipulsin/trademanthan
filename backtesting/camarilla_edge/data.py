"""Resolve the current-month NSE stock future and cache 5-minute bars in IST."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional, Sequence

import pandas as pd
from dotenv import find_dotenv, load_dotenv
from openalgo import api

ROOTS = (
    "TITAN",
    "TRENT",
    "HCLTECH",
    "ASHOKLEY",
    "AXISBANK",
    "BAJFINANCE",
    "DIXON",
    "HDFCBANK",
    "INFY",
    "COALINDIA",
)

# Same index underlyings BowArrow / arbitrage_universe exclude from stock-FUT work.
INDEX_SYMBOLS = frozenset(
    {
        "NIFTY",
        "BANKNIFTY",
        "FINNIFTY",
        "MIDCPNIFTY",
        "NIFTYNXT50",
        "NIFTYIT",
        "NIFTYFIN",
        "SENSEX",
        "BANKEX",
    }
)

CACHE_DIR = Path(__file__).resolve().parent / "cache"
UNIVERSE_PATH = Path(__file__).resolve().parent / "universe_arbitrage_master.txt"


@dataclass(frozen=True)
class FutureContract:
    root: str
    symbol: str
    exchange: str
    expiry: date
    lot_size: int
    resolved: bool
    note: str


def client_from_env():
    load_dotenv(Path(__file__).resolve().parents[2] / ".env", override=False)
    load_dotenv(find_dotenv(usecwd=True), override=False)
    key = os.getenv("OPENALGO_API_KEY")
    host = os.getenv("OPENALGO_HOST", "http://127.0.0.1:5000")
    if not key:
        raise RuntimeError("OPENALGO_API_KEY is missing from the project .env")
    return api(api_key=key, host=host)


def load_arbitrage_stock_roots(
    path: Optional[Path] = None,
    *,
    exclude_index: bool = True,
) -> tuple[list[str], list[str]]:
    """Stock roots from arbitrage_master (local snapshot or live Postgres).

    Returns (kept_roots, excluded_index_roots). Prefers the local snapshot
    written under this package; falls back to DATABASE_URL when available.
    """
    roots: list[str] = []
    source = path or UNIVERSE_PATH
    if source.is_file():
        for line in source.read_text(encoding="utf-8").splitlines():
            text = line.strip().upper()
            if not text or text.startswith("#") or text.startswith("PAPERCLIP"):
                continue
            # Upstox-style dumps sometimes append "1!".
            if text.endswith("1!"):
                text = text[:-2]
            roots.append(text)
    else:
        roots = _roots_from_database()
    excluded: list[str] = []
    kept: list[str] = []
    seen: set[str] = set()
    for root in roots:
        if root in seen:
            continue
        seen.add(root)
        if exclude_index and root in INDEX_SYMBOLS:
            excluded.append(root)
            continue
        kept.append(root)
    return kept, excluded


def write_arbitrage_stock_roots(roots: Sequence[str], path: Optional[Path] = None) -> Path:
    out = path or UNIVERSE_PATH
    lines = ["# stock roots from arbitrage_master (indexes excluded elsewhere)"]
    for root in roots:
        text = str(root).strip().upper()
        if text:
            lines.append(text)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


def _roots_from_database() -> list[str]:
    load_dotenv(Path(__file__).resolve().parents[2] / ".env", override=False)
    url = os.getenv("DATABASE_URL")
    if not url:
        raise RuntimeError(
            f"No universe file at {UNIVERSE_PATH} and DATABASE_URL is unset. "
            "Dump stock roots from arbitrage_master first."
        )
    try:
        from sqlalchemy import create_engine, text
    except ImportError as exc:
        raise RuntimeError("sqlalchemy is required to read arbitrage_master live") from exc
    engine = create_engine(url)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT UPPER(TRIM(stock)) AS symbol
                FROM arbitrage_master
                WHERE stock IS NOT NULL AND TRIM(stock) <> ''
                GROUP BY UPPER(TRIM(stock))
                ORDER BY 1
                """
            )
        ).fetchall()
    return [str(row[0]).strip().upper() for row in rows if row and row[0]]


def resolve_current_month_future(client, root: str, as_of: date) -> FutureContract:
    """Pick the unexpired monthly future whose expiry falls in the current month."""
    payload = client.search(query=root, exchange="NFO")
    rows = _search_rows(payload)
    matches = []
    for row in rows:
        if str(row.get("instrumenttype", "")).upper() != "FUT":
            continue
        if str(row.get("name", "")).upper() != root.upper():
            continue
        expiry = _parse_expiry(row.get("expiry"))
        if expiry is None or expiry < as_of:
            continue
        lot = int(float(row.get("lotsize") or 0))
        symbol = str(row.get("symbol") or "")
        exchange = str(row.get("exchange") or "NFO")
        if not symbol or lot <= 0:
            continue
        matches.append((expiry, symbol, exchange, lot))
    if not matches:
        return FutureContract(root, "", "NFO", as_of, 0, False, "no current-month future in the symbol master")
    matches.sort(key=lambda item: item[0])
    current = [item for item in matches if item[0].year == as_of.year and item[0].month == as_of.month]
    if not current:
        expiry, symbol, exchange, lot = matches[0]
        return FutureContract(
            root,
            symbol,
            exchange,
            expiry,
            lot,
            False,
            f"no future expiring in {as_of:%b %Y}; nearest unexpired contract is {symbol}",
        )
    expiry, symbol, exchange, lot = current[0]
    return FutureContract(root, symbol, exchange, expiry, lot, True, "")


def load_or_fetch(
    client,
    contract: FutureContract,
    start: date,
    end: date,
    *,
    refresh: bool = False,
    pause_seconds: float = 0.0,
) -> pd.DataFrame:
    """Read the IST cache. Fetch from OpenAlgo only when the cache is missing or refresh is set."""
    path = cache_path(contract.symbol)
    if path.exists() and not refresh:
        frame = pd.read_parquet(path)
        return _ensure_ist(frame)
    if pause_seconds > 0:
        time.sleep(pause_seconds)
    frame = fetch_history(client, contract, start, end)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path)
    return frame


def cache_path(symbol: str) -> Path:
    return CACHE_DIR / f"{symbol}_5m.parquet"


def fetch_history(client, contract: FutureContract, start: date, end: date) -> pd.DataFrame:
    result = client.history(
        symbol=contract.symbol,
        exchange=contract.exchange,
        interval="5m",
        start_date=start.strftime("%Y-%m-%d"),
        end_date=end.strftime("%Y-%m-%d"),
    )
    if isinstance(result, dict):
        message = result.get("message") or result.get("error_type") or "history request failed"
        raise RuntimeError(f"{contract.symbol}: {message}")
    frame = _ensure_ist(result)
    if frame.empty:
        raise RuntimeError(f"{contract.symbol}: history returned no rows")
    return frame


def default_window(as_of: date) -> tuple[date, date]:
    return as_of - timedelta(days=120), as_of


def _ensure_ist(frame: pd.DataFrame) -> pd.DataFrame:
    out = frame.copy()
    if not isinstance(out.index, pd.DatetimeIndex):
        if "timestamp" in out.columns:
            out.index = pd.to_datetime(out["timestamp"])
        else:
            out.index = pd.to_datetime(out.index)
    if out.index.tz is None:
        out.index = out.index.tz_localize("Asia/Kolkata")
    else:
        out.index = out.index.tz_convert("Asia/Kolkata")
    out = out.sort_index()
    out = out[~out.index.duplicated(keep="first")]
    columns = {str(column).lower(): column for column in out.columns}
    rename = {}
    for name in ("open", "high", "low", "close", "volume"):
        if name in columns and columns[name] != name:
            rename[columns[name]] = name
    if rename:
        out = out.rename(columns=rename)
    keep = [name for name in ("open", "high", "low", "close", "volume") if name in out.columns]
    return out[keep]


def _search_rows(payload) -> list:
    if not isinstance(payload, dict):
        return []
    data = payload.get("data")
    if isinstance(data, dict):
        data = data.get("data")
    return data if isinstance(data, list) else []


def _parse_expiry(value) -> date | None:
    text = str(value or "").strip().upper()
    for fmt in ("%d-%b-%y", "%d%b%y", "%d-%b-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None
