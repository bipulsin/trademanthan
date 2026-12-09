"""Parse NSE pre-open CSV, compute QTY RATIO, and classify BULLISH / BEARISH."""

from __future__ import annotations

import csv
import io
import re
from typing import Any, Dict, List, Optional, Tuple

from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    BIAS_NONE,
    MIN_BID_ASK_QTY,
    MIN_QTY_RATIO,
)


class KairosCsvError(ValueError):
    """Raised when uploaded CSV cannot be parsed or lacks required columns."""


def _norm_header(h: str) -> str:
    """Normalize CSV header: strip BOM/quotes/newlines/punctuation/extra spaces."""
    s = (h or "").replace("\ufeff", "").replace("\r", " ").replace("\n", " ")
    s = s.strip().strip('"').strip("'").upper()
    s = re.sub(r"\s+", " ", s)
    return s


# Canonical column -> acceptable normalized aliases (exact NSE headers + close variants).
_COLUMN_ALIASES: Dict[str, Tuple[str, ...]] = {
    "symbol": ("SYMBOL", "STOCK", "TRADING SYMBOL", "TRADINGSYMBOL"),
    "prev_close": ("PREV. CLOSE", "PREV CLOSE", "PREVIOUS CLOSE", "PREV.CLOSE", "PREVCLOSE"),
    "best_bid_qty": ("BEST BID QTY", "BEST BID QTY.", "BID QTY", "BEST_BID_QTY", "BUY QTY"),
    "best_ask_qty": ("BEST ASK QTY", "BEST ASK QTY.", "ASK QTY", "BEST_ASK_QTY", "SELL QTY"),
    "pct_change": ("%CHANGE", "% CHANGE", "%CHNG", "% CHNG", "PCT CHANGE", "PCHANGE", "CHANGE %"),
}


def _match_columns(headers: List[str]) -> Dict[str, int]:
    normed = [_norm_header(h) for h in headers]
    matched: Dict[str, int] = {}
    for canonical, aliases in _COLUMN_ALIASES.items():
        idx: Optional[int] = None
        for alias in aliases:
            if alias in normed:
                idx = normed.index(alias)
                break
        if idx is None:
            # Secondary match stripping periods/extra spaces.
            compact = [re.sub(r"[.\s]+", "", n) for n in normed]
            for alias in aliases:
                ca = re.sub(r"[.\s]+", "", alias)
                if ca in compact:
                    idx = compact.index(ca)
                    break
        if idx is not None:
            matched[canonical] = idx

    missing = [k for k in _COLUMN_ALIASES if k not in matched]
    if missing:
        friendly = {
            "symbol": "SYMBOL",
            "prev_close": "PREV. CLOSE",
            "best_bid_qty": "BEST BID QTY",
            "best_ask_qty": "BEST ASK QTY",
            "pct_change": "%CHANGE",
        }
        raise KairosCsvError(
            "Missing required CSV column(s): "
            + ", ".join(friendly[m] for m in missing)
            + f". Found headers: {', '.join(h.strip() for h in headers if h.strip())[:240]}"
        )
    return matched


def _parse_float(raw: Any, *, default: Optional[float] = 0.0) -> Optional[float]:
    if raw is None:
        return default
    s = str(raw).replace("\ufeff", "").strip().strip('"').strip("'")
    if not s or s in {"-", "--", "N/A", "NA", "NULL", "NONE"}:
        return default
    s = s.replace(",", "").replace("%", "").strip()
    try:
        return float(s)
    except (TypeError, ValueError):
        return default


def _clean_symbol(raw: Any) -> str:
    s = str(raw or "").replace("\ufeff", "").strip().strip('"').strip("'").upper()
    # Strip NSE series suffix if present (e.g. RELIANCE-EQ -> RELIANCE).
    if s.endswith("-EQ"):
        s = s[:-3]
    return s


def compute_qty_ratio(
    *,
    pct_change: float,
    best_bid_qty: float,
    best_ask_qty: float,
) -> Tuple[float, bool]:
    """Compute QTY RATIO per Kairos spec:
      - pct_change > 0: BEST BID QTY / BEST ASK QTY
      - pct_change < 0: BEST ASK QTY / BEST BID QTY
    Returns (qty_ratio, is_infinite). When denominator == 0 and numerator > 0,
    returns (round(numerator, 2), True) so pure one-sided books still qualify
    and sort above finite ratios by numerator size.
    """
    bid = max(0.0, float(best_bid_qty or 0.0))
    ask = max(0.0, float(best_ask_qty or 0.0))
    if pct_change > 0:
        if ask > 0:
            return round(bid / ask, 2), False
        if bid > 0:
            return round(bid, 2), True
        return 0.0, False
    if pct_change < 0:
        if bid > 0:
            return round(ask / bid, 2), False
        if ask > 0:
            return round(ask, 2), True
        return 0.0, False
    return 0.0, False


def classify_row(
    *,
    pct_change: float,
    best_bid_qty: float,
    best_ask_qty: float,
    qty_ratio: float,
    qty_ratio_infinite: bool,
) -> str:
    """Identify BULLISH or BEARISH per Kairos rules."""
    ratio_ok = bool(qty_ratio_infinite) or (float(qty_ratio) > MIN_QTY_RATIO)
    if pct_change > 0 and best_bid_qty > MIN_BID_ASK_QTY and ratio_ok:
        return BIAS_BULLISH
    if pct_change < 0 and best_ask_qty > MIN_BID_ASK_QTY and ratio_ok:
        return BIAS_BEARISH
    return BIAS_NONE


def parse_preopen_csv(raw_bytes: bytes) -> List[Dict[str, Any]]:
    """Decode and process a pre-open CSV into deduplicated Kairos row dicts."""
    if not raw_bytes:
        raise KairosCsvError("Uploaded CSV file is empty.")

    text: Optional[str] = None
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            text = raw_bytes.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise KairosCsvError("Unable to decode CSV file text.")

    reader = csv.reader(io.StringIO(text))
    headers: Optional[List[str]] = None
    for row in reader:
        if any((c or "").strip() for c in row):
            headers = row
            break
    if not headers:
        raise KairosCsvError("CSV has no header row.")

    col_map = _match_columns(headers)
    max_idx = max(col_map.values())

    by_symbol: Dict[str, Dict[str, Any]] = {}
    for row in reader:
        if not row or not any((c or "").strip() for c in row):
            continue
        if len(row) <= max_idx:
            # Pad short trailing lines safely.
            row = list(row) + [""] * (max_idx + 1 - len(row))

        sym = _clean_symbol(row[col_map["symbol"]])
        if not sym or sym in {"SYMBOL", "TOTAL"}:
            continue

        prev_close = _parse_float(row[col_map["prev_close"]], default=None)
        best_bid_qty = float(_parse_float(row[col_map["best_bid_qty"]], default=0.0) or 0.0)
        best_ask_qty = float(_parse_float(row[col_map["best_ask_qty"]], default=0.0) or 0.0)
        pct_change = float(_parse_float(row[col_map["pct_change"]], default=0.0) or 0.0)

        qty_ratio, is_inf = compute_qty_ratio(
            pct_change=pct_change,
            best_bid_qty=best_bid_qty,
            best_ask_qty=best_ask_qty,
        )
        bias = classify_row(
            pct_change=pct_change,
            best_bid_qty=best_bid_qty,
            best_ask_qty=best_ask_qty,
            qty_ratio=qty_ratio,
            qty_ratio_infinite=is_inf,
        )

        by_symbol[sym] = {
            "symbol": sym,
            "prev_close": prev_close,
            "best_bid_qty": best_bid_qty,
            "best_ask_qty": best_ask_qty,
            "pct_change": pct_change,
            "qty_ratio": qty_ratio,
            "qty_ratio_infinite": is_inf,
            "bias": bias,
        }

    if not by_symbol:
        raise KairosCsvError("No valid stock rows found in CSV.")

    rows = list(by_symbol.values())
    rows.sort(
        key=lambda r: (
            0 if r["qty_ratio_infinite"] else 1,
            -float(r["qty_ratio"]),
            r["symbol"],
        )
    )
    return rows
