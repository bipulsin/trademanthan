"""Sync one day's NSE trades into trade_log.

Every NSE trade is kept: equity cash (NSE_EQ) and NSE F&O (stock and index
futures and options), whether or not the symbol is in arbitrage_master. MCX
and NSE commodity rows are skipped by exchange/segment. BSE (cash and F&O,
including SENSEX and BANKEX), currency (CDS), and rows that name no venue are
also skipped. A round trip becomes one trade_log row with entry and exit. A
single side is stored as an open trade (exit empty). A row already stored for
the same instrument, entry date-time, and entry price is not inserted again.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Any, Callable, Dict, List, Optional, Sequence

import pytz
from sqlalchemy import text

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_COMPLETE = {"complete", "completed", "traded", "filled", "success"}
_SKIP_STATUS = {"rejected", "cancelled", "canceled", "open", "pending", "trigger pending"}
_MONTHS = "JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC"
_CURRENCY_ROOTS = ("USDINR", "EURINR", "GBPINR", "JPYINR", "EURUSD", "GBPUSD", "USDJPY")
# MCX underlyings. Matched on the parsed root so a missing or wrong exchange still drops them.
_COMMODITY_ROOTS = {
    "GOLD",
    "GOLDM",
    "GOLDGUINEA",
    "GOLDPETAL",
    "GOLDTEN",
    "SILVER",
    "SILVERM",
    "SILVERMIC",
    "CRUDEOIL",
    "CRUDEOILM",
    "CRUDE",
    "NATURALGAS",
    "NATGASMINI",
    "COPPER",
    "COPPERM",
    "ALUMINIUM",
    "ALUMINI",
    "ZINC",
    "ZINCMINI",
    "LEAD",
    "LEADMINI",
    "NICKEL",
    "NICKELM",
    "COTTON",
    "COTTONCNDY",
    "KAPAS",
    "MENTHAOIL",
    "CPO",
}
# BSE index futures. Trade log sync is NSE only.
_BSE_INDEX_ROOTS = {"SENSEX", "BANKEX", "SENSEX50"}
_DMY = re.compile(r"^(\d{1,2})[/\-.](\d{1,2})[/\-.](\d{4})")

# Segment labels. Only the first two are written to trade_log.
SEG_NSE_EQ = "NSE_EQ"
SEG_NSE_FO = "NSE_FO"
SEG_MCX = "MCX"
SEG_NSE_COM = "NSE_COM"
SEG_BSE_EQ = "BSE_EQ"
SEG_BSE_FO = "BSE_FO"
SEG_CDS = "CDS"
SEG_OTHER = "OTHER"
SEG_UNKNOWN = "UNKNOWN"
KEEP_SEGMENTS = (SEG_NSE_EQ, SEG_NSE_FO)

_NSE_FO_TOKENS = {"NFO", "NSE_FNO", "NSE_FO"}
_BSE_FO_TOKENS = {"BFO", "BSE_FNO", "BSE_FO"}
_CURRENCY_TOKENS = {
    "CDS",
    "CD",
    "BCD",
    "NCD",
    "CURRENCY",
    "NSE_CURRENCY",
    "BSE_CURRENCY",
    "NSE_CURR",
    "NCD_FO",
    "BCD_FO",
    "CDS_FO",
    "NSE_CDS",
    "BSE_CDS",
}
_NSE_COM_TOKENS = {"NSE_COM", "NSCOM", "NCO"}
_FO_SEGMENTS = {"FO", "FNO", "D", "DERIVATIVES"}
_EQ_SEGMENTS = {"EQ", "E", "CASH", "NSE_EQ"}
# Exchange series suffix on a cash symbol (RELIANCE-EQ, IRFC-BE).
_EQ_SERIES = re.compile(r"-(EQ|BE|BZ|SM|ST)$")
_KIND_NOTE = {"EQ": "NSE cash", "OPT": "NSE option", "FO": "NSE F&O"}


class TradeLogBrokerSyncError(Exception):
    def __init__(self, message: str, *, login_url: Optional[str] = None):
        super().__init__(message)
        self.login_url = login_url


@dataclass
class Fill:
    instrument: str
    symbol_raw: str
    underlying: str
    side: str
    qty: int
    price: float
    ts: datetime
    fill_id: str
    security_id: str = ""
    segment: str = SEG_NSE_FO
    kind: str = "FUT"
    symbol: str = ""
    order_id: str = ""


@dataclass
class PlannedTrade:
    instrument: str
    symbol_raw: str
    underlying: str
    direction: str
    qty: int
    entry_price: float
    entry_time: str
    exit_price: Optional[float] = None
    exit_time: Optional[str] = None
    open_trade: bool = True
    kind: str = "FUT"
    symbol: str = ""
    exit_order: str = ""

    @property
    def log_symbol(self) -> str:
        return self.symbol or self.underlying


def parse_trade_date(raw: Any) -> date:
    """IST calendar day. YYYY-MM-DD, or DD/MM/YYYY so 09/11/2026 is 9 Nov."""
    text_raw = str(raw or "").strip()
    if not text_raw:
        raise TradeLogBrokerSyncError("Choose a date to sync.")
    parsed: Optional[date] = None
    iso_head = text_raw[:10]
    if len(iso_head) == 10 and iso_head[4] == "-" and iso_head[7] == "-":
        try:
            parsed = date.fromisoformat(iso_head)
        except ValueError:
            parsed = None
    if parsed is None:
        match = _DMY.match(text_raw)
        if match:
            day_n, month_n, year_n = int(match.group(1)), int(match.group(2)), int(match.group(3))
            try:
                parsed = date(year_n, month_n, day_n)
            except ValueError as exc:
                raise TradeLogBrokerSyncError("Choose a date as YYYY-MM-DD or DD/MM/YYYY.") from exc
    if parsed is None:
        raise TradeLogBrokerSyncError("Choose a date as YYYY-MM-DD or DD/MM/YYYY.")
    today = datetime.now(IST).date()
    if parsed > today:
        raise TradeLogBrokerSyncError("Choose a date that is not in the future.")
    return parsed


def normalize_broker(raw: Any) -> str:
    name = str(raw or "").strip().lower()
    if name in ("upstox", "dhan"):
        return name
    raise TradeLogBrokerSyncError("Choose Upstox or Dhan.")


def underlying_from_future_symbol(symbol: str) -> str:
    """RELIANCE25NOVFUT / NIFTY-Nov2026-FUT / TCS NOV FUT NSE / VEDL FUT 29 DEC 26 → underlying."""
    # A venue tag follows the name; a leading MCX or BSE is the NSE-listed stock.
    raw = re.sub(r"(?<=[\s\-_])(NSE|BSE|MCX)\b", " ", (symbol or "").upper())
    raw = re.sub(r"\bFUT\b", " ", raw)
    compact = re.sub(r"[^A-Z0-9]", "", raw)
    compact = re.sub(r"FUT$", "", compact)
    if not compact:
        return ""
    matched = re.match(rf"^([A-Z]+?)\d{{1,2}}(?:{_MONTHS})\d{{0,4}}$", compact)
    if matched:
        return matched.group(1)
    matched = re.match(rf"^([A-Z]+?)(?:{_MONTHS})\d{{2,4}}$", compact)
    if matched:
        return matched.group(1)
    matched = re.match(rf"^([A-Z]+?)(?:{_MONTHS})$", compact)
    if matched:
        return matched.group(1)
    matched = re.match(r"^([A-Z]+)", compact)
    return matched.group(1) if matched else compact


def _first(row: Dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in row and row.get(key) not in (None, ""):
            return row.get(key)
    return None


def _num(raw: Any) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError):
        return 0.0


def _upper(raw: Any) -> str:
    return str(raw or "").strip().upper()


def _row_symbol(row: Dict[str, Any]) -> str:
    return _upper(
        _first(
            row,
            "trading_symbol",
            "tradingsymbol",
            "tradingSymbol",
            "customSymbol",
            "symbol",
            "scrip_name",
        )
    )


def _compact(raw: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(raw or "").upper())


def is_commodity_symbol(symbol: str) -> bool:
    """True for MCX-style underlyings, even when the exchange field is blank or wrong.

    The NSE-listed stock MCX (Multi Commodity Exchange) is not a commodity.
    """
    upper = (symbol or "").upper().strip()
    if re.search(r"[\s\-_]MCX$", upper):
        return True
    return underlying_from_future_symbol(symbol) in _COMMODITY_ROOTS


def is_bse_only_symbol(symbol: str) -> bool:
    """SENSEX / BANKEX futures are BSE, not NSE."""
    return underlying_from_future_symbol(symbol) in _BSE_INDEX_ROOTS


def _looks_like_option(raw: Any) -> bool:
    """NIFTY25NOV24500CE / NIFTY-Nov2026-24500-CE / NIFTY 24500 CE 22 DEC 26. RELIANCE is not."""
    upper = str(raw or "").upper().strip()
    if not upper:
        return False
    if re.search(r"\d(CE|PE)$", _compact(upper)):
        return True
    return bool(re.search(r"\b(CE|PE|CALL|PUT)\b", upper))


def _instrument_type(row: Dict[str, Any]) -> str:
    return _upper(
        _first(
            row,
            "instrument_type",
            "instrumentType",
            "drvInstrumentType",
            "security_type",
            "instrument",
        )
    )


def _option_right(row: Dict[str, Any], symbol: str) -> str:
    raw = _upper(_first(row, "drvOptionType", "option_type", "optionType"))
    if raw in ("CE", "CALL"):
        return "CE"
    if raw in ("PE", "PUT"):
        return "PE"
    upper = (symbol or "").upper()
    matched = re.search(r"\b(CE|PE|CALL|PUT)\b", upper) or re.search(r"\d(CE|PE)$", _compact(upper))
    if not matched:
        return ""
    return "CE" if matched.group(1) in ("CE", "CALL") else "PE"


def _is_derivative_symbol(row: Dict[str, Any], symbol: str) -> bool:
    instrument_type = _instrument_type(row)
    if instrument_type.startswith(("FUT", "OPT")):
        return True
    if _option_right(row, symbol):
        return True
    if "FUT" in _compact(symbol):
        return True
    return bool(_first(row, "expiry", "drvExpiryDate", "expiry_date"))


def classify_segment(row: Dict[str, Any]) -> str:
    """Venue of one broker row, from its exchange / segment / instrument key.

    NSE_EQ and NSE_FO are synced. MCX and NSE_COM are commodities. BSE_EQ,
    BSE_FO, CDS (currency), OTHER, and UNKNOWN (no venue on the row) are not
    NSE trades. Codes seen: Dhan exchangeSegment NSE_EQ / NSE_FNO / BSE_EQ /
    BSE_FNO / MCX_COMM / NSE_CURRENCY; Upstox exchange NSE / NFO / BSE / BFO /
    MCX / CDS with segment EQ / FO / COM / CD and keys NSE_EQ|… / NSE_FO|… /
    MCX_FO|… / NCD_FO|… / NSE_COM|….
    """
    if not isinstance(row, dict):
        return SEG_UNKNOWN
    exchange = _upper(_first(row, "exchange", "exchangeSegment", "exchange_segment"))
    segment = _upper(_first(row, "segment", "exchange_segment"))
    key_venue = _upper(_first(row, "instrument_token", "instrument_key", "instrumentToken")).split("|", 1)[0]
    tokens = {token for token in (exchange, segment, key_venue) if token}
    if not tokens:
        return SEG_UNKNOWN
    symbol = _row_symbol(row)
    if any("MCX" in token for token in tokens):
        return SEG_MCX
    if tokens & _NSE_COM_TOKENS:
        return SEG_NSE_COM
    if tokens & {"COM", "COMMODITY"}:
        return SEG_NSE_COM if exchange.startswith("NSE") else SEG_MCX
    if tokens & _CURRENCY_TOKENS:
        return SEG_CDS
    if any(token.startswith("BSE") or token in _BSE_FO_TOKENS for token in tokens):
        if tokens & _BSE_FO_TOKENS or segment in _FO_SEGMENTS:
            return SEG_BSE_FO
        return SEG_BSE_EQ
    if not any(token.startswith("NSE") or token in _NSE_FO_TOKENS for token in tokens):
        return SEG_OTHER
    if tokens & _NSE_FO_TOKENS or segment in _FO_SEGMENTS:
        label = SEG_NSE_FO
    elif tokens & _EQ_SEGMENTS or segment in _EQ_SEGMENTS:
        label = SEG_NSE_EQ
    elif tokens & {"NSE_INDEX"}:
        return SEG_OTHER
    else:
        # Bare exchange "NSE": the symbol decides cash vs F&O.
        label = SEG_NSE_FO if _is_derivative_symbol(row, symbol) else SEG_NSE_EQ
    if label == SEG_NSE_FO:
        # Mislabelled rows: a commodity, BSE index, or currency contract is never NSE F&O.
        if is_commodity_symbol(symbol):
            return SEG_MCX
        if is_bse_only_symbol(symbol):
            return SEG_BSE_FO
        if underlying_from_future_symbol(symbol).startswith(_CURRENCY_ROOTS):
            return SEG_CDS
    return label


def _fo_kind(row: Dict[str, Any], symbol: str) -> str:
    """OPT, FUT, or FO when an NSE F&O row says neither."""
    instrument_type = _instrument_type(row)
    if instrument_type.startswith("OPT") or instrument_type in {"CE", "PE", "CALL", "PUT"}:
        return "OPT"
    if _option_right(row, symbol):
        return "OPT"
    if instrument_type.startswith("FUT") or "FUT" in _compact(symbol):
        return "FUT"
    strike = _num(_first(row, "drvStrikePrice", "strike_price", "strikePrice", "strike"))
    if _first(row, "expiry", "drvExpiryDate", "expiry_date") and strike <= 0:
        return "FUT"
    return "FO"


def _leading_root(symbol: str) -> str:
    """Name before the expiry / strike: NIFTY, BAJAJ-AUTO, M&M."""
    upper = (symbol or "").upper().strip()
    months = set(_MONTHS.split("|"))
    parts: List[str] = []
    for token in re.split(r"[\s\-]+", upper):
        if not token or token in months or not re.fullmatch(r"[A-Z&]+", token):
            break
        if token in {"FUT", "CE", "PE", "CALL", "PUT"}:
            break
        parts.append(token)
    if parts:
        return "-".join(parts)
    matched = re.match(r"^([A-Z&]+)", _compact(upper) if "&" not in upper else upper)
    return matched.group(1) if matched else ""


def _option_strike(row: Dict[str, Any], symbol: str) -> Optional[float]:
    strike = _num(_first(row, "drvStrikePrice", "strike_price", "strikePrice", "strike"))
    if strike > 0:
        return strike
    upper = (symbol or "").upper().strip()
    patterns = (
        # NIFTY 28700 CE 22 DEC 26 (Upstox) / RELIANCE 1200 CE
        r"\s(\d+(?:\.\d+)?)\s+(?:CE|PE|CALL|PUT)\b",
        # NIFTY-Nov2026-24500-CE (Dhan)
        r"-(\d+(?:\.\d+)?)-(?:CE|PE|CALL|PUT)$",
    )
    for pattern in patterns:
        matched = re.search(pattern, upper)
        if matched:
            return float(matched.group(1))
    compact = _compact(upper)
    # NIFTY25NOV24500CE (monthly) / NIFTY2511424500CE (weekly)
    matched = re.match(rf"^[A-Z&]+?\d{{2}}(?:{_MONTHS})(\d+)(?:CE|PE)$", compact) or re.match(
        r"^[A-Z&]+?\d{2}[1-9OND]\d{2}(\d+)(?:CE|PE)$", compact
    )
    return float(matched.group(1)) if matched else None


def _option_symbol(row: Dict[str, Any], symbol: str) -> tuple:
    """(underlying, ``NIFTY 24500 CE``) — the manual trade log's option format."""
    root = _leading_root(symbol)
    right = _option_right(row, symbol)
    strike = _option_strike(row, symbol)
    if not root or not right or strike is None:
        return root or _compact(symbol), re.sub(r"\s+", " ", symbol.upper().strip())
    label = str(int(strike)) if float(strike) == int(strike) else f"{strike:g}"
    return root, f"{root} {label} {right}"


def _equity_symbol(symbol: str) -> str:
    """RELIANCE / RELIANCE-EQ / NSE:IRFC → RELIANCE / IRFC."""
    upper = re.sub(r"^NSE[:_ ]", "", (symbol or "").upper().strip())
    upper = re.sub(r"\s+(EQ|BE)$", "", upper)
    return _EQ_SERIES.sub("", upper).strip()


@lru_cache(maxsize=1)
def _isin_index() -> Dict[str, str]:
    """ISIN → NSE cash trading symbol, from the instruments master."""
    out: Dict[str, str] = {}
    try:
        from backend.config import get_instruments_file_path

        data = json.loads(get_instruments_file_path().read_text(encoding="utf-8"))
    except Exception:
        logger.info("trade_log broker sync: instruments master unavailable for ISIN lookup")
        return out
    for inst in data if isinstance(data, list) else []:
        if not isinstance(inst, dict):
            continue
        key = str(inst.get("instrument_key") or "")
        ticker = str(inst.get("trading_symbol") or "").strip().upper()
        if key.startswith("NSE_EQ|") and ticker:
            out.setdefault(key.split("|", 1)[1].strip().upper(), ticker)
    return out


def _nse_ticker(row: Dict[str, Any]) -> str:
    """Dhan's statement names a cash trade by company (``Safari Industries``); the ISIN gives ``SAFARI``."""
    isin = _upper(_first(row, "isin", "ISIN"))
    if not isin:
        return ""
    return _isin_index().get(isin, "")


def _equity_contract(symbol: str) -> str:
    upper = (symbol or "").upper().strip()
    if _EQ_SERIES.search(upper):
        return upper
    return f"{_equity_symbol(upper)}-EQ"


def _parse_ts(raw: Any, trade_day: date) -> datetime:
    text_raw = str(raw or "").strip()
    if text_raw and text_raw.upper() != "NA":
        cleaned = text_raw.replace("T", " ")
        for fmt, width in (
            ("%Y-%m-%d %H:%M:%S", 19),
            ("%Y-%m-%d %H:%M", 16),
            ("%d-%m-%Y %H:%M:%S", 19),
            ("%d/%m/%Y %H:%M:%S", 19),
        ):
            try:
                return datetime.strptime(cleaned[:width], fmt)
            except ValueError:
                continue
        try:
            parsed = datetime.fromisoformat(text_raw.replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                parsed = parsed.astimezone(IST).replace(tzinfo=None)
            return parsed
        except ValueError:
            pass
    return datetime(trade_day.year, trade_day.month, trade_day.day, 15, 30, 0)


def _on_trade_day(stamp: datetime, row: Dict[str, Any], trade_day: date) -> bool:
    row_day = str(_first(row, "trade_date") or "")[:10]
    if row_day and row_day != trade_day.isoformat():
        return False
    if stamp.date() != trade_day:
        if row_day == trade_day.isoformat():
            return True
        return False
    return True


def row_to_any_fill(row: Dict[str, Any], trade_day: date) -> Optional[Fill]:
    """One executed broker row on ``trade_day``, from any segment, tagged with its segment."""
    if not isinstance(row, dict):
        return None
    status = _upper(_first(row, "status", "order_status", "orderStatus")).lower()
    traded_qty = _num(_first(row, "filled_quantity", "tradedQuantity"))
    if status in _SKIP_STATUS:
        return None
    if status and status not in _COMPLETE and "complete" not in status and traded_qty <= 0:
        return None
    side = _upper(_first(row, "transaction_type", "transactionType", "side"))
    if side not in ("BUY", "SELL"):
        return None
    qty = int(round(_num(_first(row, "filled_quantity", "tradedQuantity", "quantity", "qty"))))
    price = _num(_first(row, "average_price", "tradedPrice", "price", "trade_price", "averagePrice"))
    if qty <= 0 or price <= 0:
        return None
    symbol = str(
        _first(
            row,
            "trading_symbol",
            "tradingsymbol",
            "tradingSymbol",
            "customSymbol",
            "symbol",
            "scrip_name",
        )
        or ""
    ).strip()
    if not symbol:
        return None
    stamp = _parse_ts(
        _first(
            row,
            "order_timestamp",
            "exchange_timestamp",
            "trade_timestamp",
            "exchangeTime",
            "updateTime",
            "createTime",
            "trade_time",
        ),
        trade_day,
    )
    if not _on_trade_day(stamp, row, trade_day):
        return None
    trade_id = str(_first(row, "trade_id", "exchangeTradeId") or "").strip()
    # Dhan history returns exchangeTradeId "0" on every row. Treating that as
    # an id keeps only the first fill in the payload (newest TCS sell).
    if trade_id.upper() in {"", "NA", "NONE", "NULL", "0"}:
        trade_id = ""
    segment = classify_segment(row)
    if segment == SEG_NSE_EQ and not _first(row, "trading_symbol", "tradingsymbol", "tradingSymbol"):
        symbol = _nse_ticker(row) or symbol
    fill_id = trade_id or f"{symbol}|{stamp.isoformat()}|{side}|{qty}|{price}"
    instrument = _compact(symbol)
    if segment == SEG_NSE_EQ:
        kind = "EQ"
        underlying = _equity_symbol(symbol) or instrument
        display = underlying
    elif segment == SEG_NSE_FO:
        kind = _fo_kind(row, symbol)
        if kind == "OPT":
            underlying, display = _option_symbol(row, symbol)
        elif kind == "FUT":
            underlying = underlying_from_future_symbol(symbol) or instrument
            display = underlying
        else:
            underlying = underlying_from_future_symbol(symbol) or instrument
            display = re.sub(r"\s+", " ", symbol.upper())
    else:
        kind = ""
        underlying = underlying_from_future_symbol(symbol) or instrument
        display = underlying
    security_id = str(_first(row, "securityId", "security_id") or "").strip()
    return Fill(
        instrument=instrument,
        symbol_raw=symbol,
        underlying=underlying,
        side=side,
        qty=qty,
        price=round(price, 4),
        ts=stamp,
        fill_id=fill_id,
        security_id=security_id,
        segment=segment,
        kind=kind,
        symbol=display,
        order_id=_order_id(row),
    )


def _order_id(row: Dict[str, Any]) -> str:
    raw = str(_first(row, "orderId", "order_id") or "").strip()
    return "" if raw.upper() in {"NA", "NONE", "NULL", "0"} else raw


def row_to_fill(row: Dict[str, Any], trade_day: date, *, segment_hint: str = "") -> Optional[Fill]:
    """NSE cash or NSE F&O fill, else None. ``segment_hint`` never widens a row with no venue."""
    del segment_hint
    fill = row_to_any_fill(row, trade_day)
    if fill is None or fill.segment not in KEEP_SEGMENTS:
        return None
    return fill


def _vwap(chunks: Sequence[tuple]) -> float:
    qty = sum(int(chunk[0]) for chunk in chunks)
    if qty <= 0:
        return 0.0
    cost = sum(int(chunk[0]) * float(chunk[1]) for chunk in chunks)
    return round(cost / qty, 4)


def _clock(ts: datetime) -> str:
    return ts.strftime("%H:%M:%S")


def _pair_group(fills: Sequence[Fill]) -> List[PlannedTrade]:
    ordered = sorted(fills, key=lambda fill: (fill.ts, fill.fill_id, fill.side))
    if not ordered:
        return []
    sample = ordered[0]
    side: Optional[str] = None
    book: List[tuple] = []
    plans: List[PlannedTrade] = []
    # qty, entry cost, exit cost of the last closed plan, so partial exits merge without rounding drift.
    last_closed: List[float] = []

    def _make(
        *,
        direction: str,
        qty: int,
        entry_price: float,
        entry_ts: datetime,
        exit_price: Optional[float],
        exit_ts: Optional[datetime],
        open_trade: bool,
    ) -> PlannedTrade:
        return PlannedTrade(
            instrument=sample.instrument,
            symbol_raw=sample.symbol_raw,
            underlying=sample.underlying,
            direction=direction,
            qty=int(qty),
            entry_price=float(entry_price),
            entry_time=_clock(entry_ts),
            exit_price=None if open_trade else exit_price,
            exit_time=None if open_trade or exit_ts is None else _clock(exit_ts),
            open_trade=open_trade,
            kind=sample.kind or "FUT",
            symbol=sample.symbol or sample.underlying,
        )

    for fill in ordered:
        if side is None or not book:
            side = fill.side
            book.append((fill.qty, fill.price, fill.ts))
            continue
        if fill.side == side:
            book.append((fill.qty, fill.price, fill.ts))
            continue
        remaining = fill.qty
        entry_side = side
        consumed: List[tuple] = []
        while remaining > 0 and book:
            lot_qty, lot_price, lot_ts = book[0]
            take = min(int(lot_qty), remaining)
            consumed.append((take, lot_price, lot_ts))
            left = int(lot_qty) - take
            remaining -= take
            if left <= 0:
                book.pop(0)
            else:
                book[0] = (left, lot_price, lot_ts)
        if consumed:
            direction = "LONG" if entry_side == "BUY" else "SHORT"
            qty = sum(int(chunk[0]) for chunk in consumed)
            entry_cost = sum(int(chunk[0]) * float(chunk[1]) for chunk in consumed)
            last = plans[-1] if plans else None
            if (
                fill.order_id
                and last is not None
                and not last.open_trade
                and last.exit_order == fill.order_id
                and last.direction == direction
            ):
                # Another partial fill of the same exit order closes the same position.
                last_closed[0] += qty
                last_closed[1] += entry_cost
                last_closed[2] += qty * float(fill.price)
                last.qty = int(last_closed[0])
                last.entry_price = round(last_closed[1] / last_closed[0], 4)
                last.exit_price = round(last_closed[2] / last_closed[0], 4)
            else:
                plan = _make(
                    direction=direction,
                    qty=qty,
                    entry_price=_vwap(consumed),
                    entry_ts=min(chunk[2] for chunk in consumed),
                    exit_price=fill.price,
                    exit_ts=fill.ts,
                    open_trade=False,
                )
                plan.exit_order = fill.order_id
                plans.append(plan)
                last_closed[:] = [qty, entry_cost, qty * float(fill.price)]
        if remaining > 0:
            side = fill.side
            book.append((remaining, fill.price, fill.ts))
        elif not book:
            side = None
    if book and side:
        plans.append(
            _make(
                direction="LONG" if side == "BUY" else "SHORT",
                qty=sum(int(chunk[0]) for chunk in book),
                entry_price=_vwap(book),
                entry_ts=min(chunk[2] for chunk in book),
                exit_price=None,
                exit_ts=None,
                open_trade=True,
            )
        )
    return _disambiguate_entry_times(plans)


def _next_second(clock: str) -> str:
    hh, mm, ss = (int(part) for part in clock.split(":"))
    total = (hh * 3600 + mm * 60 + ss + 1) % 86400
    hour, rem = divmod(total, 3600)
    minute, sec = divmod(rem, 60)
    return f"{hour:02d}:{minute:02d}:{sec:02d}"


def _disambiguate_entry_times(plans: List[PlannedTrade]) -> List[PlannedTrade]:
    """trade_log is unique on date + symbol + side + entry time."""
    used = set()
    for plan in plans:
        clock = plan.entry_time
        for _ in range(60):
            key = (plan.log_symbol, plan.direction, clock)
            if key not in used:
                plan.entry_time = clock
                used.add(key)
                break
            clock = _next_second(clock)
        else:
            used.add((plan.log_symbol, plan.direction, plan.entry_time))
    return plans


def _unique_fills(fills: Sequence[Fill]) -> List[Fill]:
    """Drop the same fill when today's trade book and order book both return it."""
    seen_ids = set()
    seen_minute = set()
    unique: List[Fill] = []
    for fill in fills:
        if fill.fill_id and fill.fill_id in seen_ids:
            continue
        minute_key = (
            fill.instrument,
            fill.side,
            fill.ts.strftime("%Y-%m-%d %H:%M"),
            round(float(fill.price), 2),
            int(fill.qty),
        )
        if minute_key in seen_minute:
            continue
        if fill.fill_id:
            seen_ids.add(fill.fill_id)
        seen_minute.add(minute_key)
        unique.append(fill)
    return unique


def plans_from_fills(fills: Sequence[Fill]) -> List[PlannedTrade]:
    grouped: Dict[str, List[Fill]] = {}
    for fill in fills:
        if fill.qty <= 0 or fill.price <= 0:
            continue
        if fill.segment not in KEEP_SEGMENTS:
            continue
        # Second gate for F&O: a commodity or BSE index contract never becomes a trade_log row.
        if fill.kind != "EQ":
            if is_commodity_symbol(fill.symbol_raw) or is_commodity_symbol(fill.underlying):
                continue
            if is_bse_only_symbol(fill.symbol_raw) or is_bse_only_symbol(fill.underlying):
                continue
        grouped.setdefault(fill.security_id or fill.instrument or fill.underlying, []).append(fill)
    plans: List[PlannedTrade] = []
    for instrument in sorted(grouped):
        plans.extend(_pair_group(grouped[instrument]))
    return plans


def _clock_text(val: Any) -> str:
    if val is None or val == "":
        return ""
    if isinstance(val, timedelta):
        total = int(val.total_seconds()) % 86400
        if total < 0:
            total += 86400
        hour, rem = divmod(total, 3600)
        minute, sec = divmod(rem, 60)
        return f"{hour:02d}:{minute:02d}:{sec:02d}"
    if isinstance(val, time):
        return val.strftime("%H:%M:%S")
    if isinstance(val, datetime):
        return val.strftime("%H:%M:%S")
    text_raw = str(val).strip()
    if "T" in text_raw:
        text_raw = text_raw.split("T", 1)[-1]
    text_raw = text_raw.split(".", 1)[0].split("+", 1)[0].replace("Z", "").strip()
    matched = re.search(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", text_raw)
    if not matched:
        return ""
    sec = matched.group(3) or "00"
    return f"{int(matched.group(1)):02d}:{int(matched.group(2)):02d}:{int(sec):02d}"


def _price_key(val: Any) -> Optional[float]:
    try:
        if val is None or val == "":
            return None
        return round(float(val), 4)
    except (TypeError, ValueError):
        return None


def _instrument_names(row: Dict[str, Any]) -> set:
    names = set()
    for key in ("symbol", "contract", "instrument"):
        raw = str(row.get(key) or "").strip()
        if not raw:
            continue
        compact = re.sub(r"[^A-Z0-9]", "", raw.upper())
        if compact:
            names.add(compact)
        root = underlying_from_future_symbol(raw)
        if root:
            names.add(root)
    return names


def _is_broker_row(row: Dict[str, Any]) -> bool:
    return str(row.get("source") or "").strip().lower().startswith("broker_")


def _same_session(row: Dict[str, Any], session_date: date) -> bool:
    row_day = str(row.get("session_date") or "")[:10]
    return not row_day or row_day == session_date.isoformat()


def _row_kind(row: Dict[str, Any]) -> str:
    """OPT, EQ, or FUT. Rows journaled before cash and option sync are futures."""
    contract = str(row.get("contract") or "").strip()
    symbol = str(row.get("symbol") or "").strip()
    if _looks_like_option(contract) or _looks_like_option(symbol):
        return "OPT"
    if _EQ_SERIES.search(contract.upper()):
        return "EQ"
    return "FUT"


def plan_contract(plan: PlannedTrade) -> str:
    if plan.kind == "EQ":
        return _equity_contract(plan.symbol_raw)
    return plan.symbol_raw


def _same_instrument_row(row: Dict[str, Any], plan: PlannedTrade) -> bool:
    """Same contract. Cash, futures, and options on one underlying never match each other."""
    kind = _row_kind(row)
    if plan.kind in ("OPT", "FO"):
        if plan.kind == "OPT" and kind != "OPT":
            return False
        contract = _compact(row.get("contract"))
        if contract and contract == _compact(plan.symbol_raw):
            return True
        return _compact(row.get("symbol")) == _compact(plan.log_symbol)
    if kind != plan.kind:
        return False
    names = _instrument_names(row)
    if plan.kind == "EQ":
        wanted = {_compact(plan.log_symbol), _compact(plan_contract(plan))}
    else:
        wanted = {plan.instrument, plan.underlying, _compact(plan.symbol_raw)}
    wanted.discard("")
    return bool(names.intersection(wanted))


def _entry_matches(row: Dict[str, Any], plan: PlannedTrade) -> bool:
    if str(row.get("direction") or "").strip().upper() != plan.direction:
        return False
    if _clock_text(row.get("entry_time")) != plan.entry_time:
        return False
    return _price_key(row.get("entry_price")) == _price_key(plan.entry_price)


def is_duplicate(row: Dict[str, Any], plan: PlannedTrade, session_date: date) -> bool:
    """Same instrument, same entry date-time, and same entry price."""
    row_day = str(row.get("session_date") or "")[:10]
    if row_day and row_day != session_date.isoformat():
        return False
    if _clock_text(row.get("entry_time")) != plan.entry_time:
        return False
    row_price = _price_key(row.get("entry_price"))
    if row_price is None or row_price != _price_key(plan.entry_price):
        return False
    return _same_instrument_row(row, plan)


def _blocks_slot(row: Dict[str, Any], plan: PlannedTrade, session_date: date) -> bool:
    """True when inserting ``plan`` would hit ``row`` on the unique (date, symbol, side, entry time).

    The insert is an upsert, so a hit would overwrite that row. Another contract
    on the same symbol (cash vs future), another plan from this run, or a manual
    row with a different entry price takes the next free second instead.
    """
    if not _same_session(row, session_date):
        return False
    if str(row.get("direction") or "").strip().upper() != plan.direction:
        return False
    if _clock_text(row.get("entry_time")) != plan.entry_time:
        return False
    if _compact(row.get("symbol")) != _compact(plan.log_symbol):
        return False
    if row.get("_planned"):
        return True
    if not _same_instrument_row(row, plan):
        return True
    if _is_broker_row(row):
        return False
    return _price_key(row.get("entry_price")) != _price_key(plan.entry_price)


def trade_payload(plan: PlannedTrade, session_date: date, broker: str) -> Dict[str, Any]:
    label = "Dhan" if broker == "dhan" else "Upstox"
    note = _KIND_NOTE.get(plan.kind)
    return {
        "session_date": session_date.isoformat(),
        "symbol": plan.log_symbol,
        "contract": plan_contract(plan),
        "direction": plan.direction,
        "qty": int(plan.qty),
        "entry_time": plan.entry_time,
        "entry_price": float(plan.entry_price),
        "exit_time": None if plan.open_trade else plan.exit_time,
        "exit_price": None if plan.open_trade else plan.exit_price,
        "notes": f"Synced from {label}" + (f" ({note})" if note else ""),
        "source": f"broker_{broker}",
        "instrument_kind": plan.kind,
    }


def _needs_update(row: Dict[str, Any], plan: PlannedTrade) -> bool:
    if not _entry_matches(row, plan):
        return True
    return not plan.open_trade and _price_key(row.get("exit_price")) != _price_key(plan.exit_price)


def apply_plans(
    plans: Sequence[PlannedTrade],
    existing: Sequence[Dict[str, Any]],
    session_date: date,
    broker: str,
    insert_fn: Callable[[Dict[str, Any]], None],
    update_fn: Optional[Callable[[Dict[str, Any], PlannedTrade], None]] = None,
) -> Dict[str, Any]:
    """Insert new trades. A broker row for the same contract is corrected in place.

    Manual rows are never changed. Each existing row answers at most one plan,
    so several round trips on one contract re-sync without rewriting each other.
    """
    inserted = 0
    updated = 0
    skipped = 0
    open_trades = 0
    closed_trades = 0
    seen: List[Dict[str, Any]] = [dict(row) for row in existing]

    slots: List[Dict[str, Any]] = []
    for plan in plans:
        for _ in range(60):
            if not any(_blocks_slot(row, plan, session_date) for row in seen + slots):
                break
            plan.entry_time = _next_second(plan.entry_time)
        slots.append(
            {
                "session_date": session_date.isoformat(),
                "symbol": plan.log_symbol,
                "direction": plan.direction,
                "entry_time": plan.entry_time,
                "_planned": True,
            }
        )

    reserved = set()
    for plan in plans:
        for idx, row in enumerate(seen):
            if idx not in reserved and is_duplicate(row, plan, session_date):
                reserved.add(idx)
                break

    claimed = set()

    def _count(plan: PlannedTrade) -> None:
        nonlocal open_trades, closed_trades
        if plan.open_trade:
            open_trades += 1
        else:
            closed_trades += 1

    def _update(row: Dict[str, Any], plan: PlannedTrade) -> None:
        update_fn(row, plan)
        row["direction"] = plan.direction
        row["entry_time"] = plan.entry_time
        row["entry_price"] = plan.entry_price
        row["exit_time"] = None if plan.open_trade else plan.exit_time
        row["exit_price"] = None if plan.open_trade else plan.exit_price
        row["symbol"] = plan.log_symbol
        row["contract"] = plan_contract(plan)

    for plan in plans:
        dup_idx = next(
            (idx for idx, row in enumerate(seen) if idx not in claimed and is_duplicate(row, plan, session_date)),
            None,
        )
        if dup_idx is not None:
            claimed.add(dup_idx)
            row = seen[dup_idx]
            if (
                update_fn is not None
                and _is_broker_row(row)
                and row.get("id") is not None
                and _needs_update(row, plan)
            ):
                _update(row, plan)
                updated += 1
                _count(plan)
            else:
                # Exact instrument + entry time + entry price already journaled.
                # Manual rows (no broker source) are left untouched.
                skipped += 1
            continue
        broker_idx = next(
            (
                idx
                for idx, row in enumerate(seen)
                if idx not in claimed
                and idx not in reserved
                and _is_broker_row(row)
                and row.get("id") is not None
                and _same_session(row, session_date)
                and _same_instrument_row(row, plan)
            ),
            None,
        )
        if broker_idx is not None and update_fn is not None:
            claimed.add(broker_idx)
            _update(seen[broker_idx], plan)
            updated += 1
            _count(plan)
            continue
        payload = trade_payload(plan, session_date, broker)
        insert_fn(payload)
        inserted += 1
        seen.append(payload)
        claimed.add(len(seen) - 1)
        _count(plan)
    return {
        "inserted": inserted,
        "updated": updated,
        "skipped": skipped,
        "open_trades": open_trades,
        "closed_trades": closed_trades,
    }


def segment_counts(fills: Sequence[Fill]) -> Dict[str, Dict[str, int]]:
    """Executed fills per segment, and the ones not synced because they are not NSE."""
    fetched: Dict[str, int] = {}
    for fill in fills:
        fetched[fill.segment] = fetched.get(fill.segment, 0) + 1
    skipped = {segment: count for segment, count in fetched.items() if segment not in KEEP_SEGMENTS}
    return {"fetched_by_segment": dict(sorted(fetched.items())), "skipped_by_segment": dict(sorted(skipped.items()))}


def _summary(
    broker: str,
    trade_day: date,
    fill_count: int,
    applied: Dict[str, Any],
    segments: Optional[Dict[str, Dict[str, int]]] = None,
) -> Dict[str, Any]:
    label = "Dhan" if broker == "dhan" else "Upstox"
    inserted = int(applied["inserted"])
    updated = int(applied["updated"])
    skipped = int(applied["skipped"])
    segments = segments or {"fetched_by_segment": {}, "skipped_by_segment": {}}
    skipped_segments = segments["skipped_by_segment"]
    skipped_mcx = int(skipped_segments.get(SEG_MCX, 0))
    if fill_count <= 0:
        message = f"No NSE trades on {trade_day.isoformat()} for {label}."
    elif inserted == 0 and updated == 0:
        message = (
            f"No new NSE trades from {label} on {trade_day.isoformat()}. "
            f"{skipped} already in the trade log."
        )
    else:
        message = f"Synced {inserted} NSE trade(s) from {label} for {trade_day.isoformat()}."
        if updated:
            message += f" {updated} broker trade(s) updated to the chronological entry."
        if skipped:
            message += f" {skipped} already in the trade log."
    if skipped_mcx:
        message += f" Skipped {skipped_mcx} MCX fill(s)."
    other_skipped = sum(count for segment, count in skipped_segments.items() if segment != SEG_MCX)
    if other_skipped:
        message += f" Skipped {other_skipped} non-NSE fill(s)."
    return {
        "ok": True,
        "broker": broker,
        "date": trade_day.isoformat(),
        "nse_fills": fill_count,
        "inserted": inserted,
        "updated": updated,
        "skipped": skipped,
        "duplicates": skipped,
        "skipped_mcx": skipped_mcx,
        "fetched_by_segment": segments["fetched_by_segment"],
        "skipped_by_segment": skipped_segments,
        "open_trades": int(applied["open_trades"]),
        "closed_trades": int(applied["closed_trades"]),
        "message": message.strip(),
    }


def _payload_rows(response: Any) -> List[Dict[str, Any]]:
    if not isinstance(response, dict):
        return []
    data = response.get("data")
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if isinstance(data, dict):
        for key in ("trades", "orders", "data"):
            nested = data.get(key)
            if isinstance(nested, list):
                return [item for item in nested if isinstance(item, dict)]
    return []


def _upstox_message(response: Any) -> str:
    if not isinstance(response, dict):
        return "Upstox trade request failed."
    message = response.get("message") or response.get("error") or ""
    errors = response.get("errors")
    if isinstance(errors, list) and errors and isinstance(errors[0], dict):
        message = errors[0].get("message") or message
    text_msg = str(message or "Upstox trade request failed.").strip()
    low = text_msg.lower()
    if any(part in low for part in ("token", "unauthor", "udapi", "expired", "invalid")):
        return "Upstox access token is missing or expired. Sign in to Upstox and try again."
    return text_msg[:400]


def _fetch_upstox(trade_day: date) -> List[Fill]:
    from backend.services.upstox_service import upstox_service

    ux = upstox_service
    if not getattr(ux, "access_token", None):
        try:
            ux.reload_token_from_storage()
        except Exception:
            logger.info("trade_log broker sync: upstox token reload failed")
    if not getattr(ux, "access_token", None):
        raise TradeLogBrokerSyncError(
            "Upstox access token is missing or expired. Sign in to Upstox and try again."
        )
    if trade_day == datetime.now(IST).date():
        response = ux.make_api_request(
            url="https://api.upstox.com/v2/order/trades/get-trades-for-day",
            method="GET",
            timeout=20,
        )
        trades_ok = isinstance(response, dict) and response.get("status") == "success"
        trade_rows = _payload_rows(response) if trades_ok else []
        book = ux.get_order_book_today()
        book_ok = isinstance(book, dict) and book.get("success")
        order_rows = book.get("orders") if book_ok and isinstance(book.get("orders"), list) else []
        if not trades_ok and not book_ok:
            err = book.get("error") if isinstance(book, dict) else None
            raise TradeLogBrokerSyncError(
                _upstox_message(response if isinstance(response, dict) else {"message": err or "Upstox order book failed"})
            )
        fills = [row_to_any_fill(row, trade_day) for row in upstox_today_rows(trade_rows, order_rows)]
        return [fill for fill in fills if fill]
    raw_rows: List[Dict[str, Any]] = []
    failure: Any = None
    any_ok = False
    # Past days: NSE cash (EQ) and F&O (FO) statements. COM (MCX) and CD are not requested.
    for segment in ("EQ", "FO"):
        rows, ok, response = _upstox_history(ux, trade_day, segment)
        raw_rows.extend(rows)
        any_ok = any_ok or ok
        if not ok:
            failure = response
    if not any_ok:
        raise TradeLogBrokerSyncError(_upstox_message(failure))
    fills = []
    for row in raw_rows:
        fill = row_to_any_fill(row, trade_day)
        if fill:
            fills.append(fill)
    return fills


def upstox_today_rows(
    trade_rows: Sequence[Dict[str, Any]],
    order_rows: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Trade-book fills, plus order-book rows only for orders the trade book does not list.

    An order-book row carries the order's total filled qty at its average price,
    so keeping it beside that order's partial fills would count the order twice.
    """
    trades = [row for row in trade_rows or [] if isinstance(row, dict)]
    traded_orders = {_order_id(row) for row in trades}
    traded_orders.discard("")
    extra = [
        row
        for row in order_rows or []
        if isinstance(row, dict) and (not _order_id(row) or _order_id(row) not in traded_orders)
    ]
    return trades + extra


def _upstox_history(ux, trade_day: date, segment: str) -> tuple:
    """(rows, first page ok, last response) for one historical-trades segment."""
    page = 1
    total_pages = 1
    rows: List[Dict[str, Any]] = []
    response: Any = None
    while page <= total_pages and page <= 40:
        response = ux.make_api_request(
            url="https://api.upstox.com/v2/charges/historical-trades",
            method="GET",
            params={
                "segment": segment,
                "start_date": trade_day.isoformat(),
                "end_date": trade_day.isoformat(),
                "page_number": page,
                "page_size": 500,
            },
            timeout=20,
        )
        if not isinstance(response, dict) or response.get("status") != "success":
            if page == 1:
                logger.info("trade_log broker sync: upstox historical-trades %s failed", segment)
                return rows, False, response
            break
        data = response.get("data") or []
        if isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    continue
                row = dict(item)
                # The statement was requested for this segment; the row still names its exchange.
                row.setdefault("segment", segment)
                rows.append(row)
        meta = response.get("metadata") if isinstance(response.get("metadata"), dict) else {}
        page_meta = meta.get("page") if isinstance(meta.get("page"), dict) else {}
        try:
            total_pages = int(page_meta.get("total_pages") or 1)
        except (TypeError, ValueError):
            total_pages = 1
        page += 1
    return rows, True, response


def _dhan_browser_login_url() -> Optional[str]:
    try:
        from backend.services.dhan_service import dhan_service

        return dhan_service.start_consent_login()
    except Exception:
        logger.info("trade_log broker sync: Dhan browser login fallback unavailable")
        return None


def _dhan_exchange_day(row: Dict[str, Any]) -> str:
    raw = str(
        _first(
            row,
            "exchangeTime",
            "updateTime",
            "createTime",
            "exchange_timestamp",
            "order_timestamp",
        )
        or ""
    )
    return raw.replace("T", " ")[:10]


def dhan_rows_for_day(
    history: Sequence[Dict[str, Any]],
    book: Sequence[Dict[str, Any]],
    trade_day: date,
) -> List[Dict[str, Any]]:
    """Statement rows plus trade-book fills that are still dated this session.

    Dhan posts ``GET /trades/{from}/{to}/{page}`` after the session. Until that
    lands, the previous session stays on ``GET /trades``. A past-day sync that
    reads only the statement then reports no futures.
    """
    merged = [row for row in history or [] if isinstance(row, dict)]
    posted = {str(row.get("orderId") or "").strip() for row in merged}
    posted.discard("")
    day = trade_day.isoformat()
    for row in book or []:
        if not isinstance(row, dict):
            continue
        if _dhan_exchange_day(row) != day:
            continue
        order_id = str(row.get("orderId") or "").strip()
        if order_id and order_id in posted:
            continue
        merged.append(row)
    return merged


def _fetch_dhan(trade_day: date) -> List[Fill]:
    """Every executed fill (all segments) via get_valid_token(). Auth failures retry once inside DhanClient."""
    from backend.dhan.auth import DhanAuthError
    from backend.dhan.client import DhanApiError, DhanClient

    day = trade_day.isoformat()
    try:
        client = DhanClient()
        today = datetime.now(IST).date()
        if trade_day == today:
            rows = client.get_trade_book()
        else:
            history = client.get_trade_history(day, day) or []
            try:
                book = client.get_trade_book() or []
            except (DhanAuthError, DhanApiError):
                if not history:
                    raise
                logger.info("trade_log broker sync: Dhan trade book unavailable, using history only")
                book = []
            rows = dhan_rows_for_day(history, book, trade_day)
    except DhanAuthError as exc:
        login_url = getattr(exc, "login_url", None) or _dhan_browser_login_url()
        raise TradeLogBrokerSyncError(
            str(exc) or "Dhan access token was rejected.",
            login_url=login_url,
        ) from exc
    except DhanApiError as exc:
        raise TradeLogBrokerSyncError(str(exc) or "Dhan trade request failed.") from exc
    fills = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        fill = row_to_any_fill(row, trade_day)
        if fill:
            fills.append(fill)
    return fills


def _load_existing(db, trade_day: date) -> List[Dict[str, Any]]:
    rows = db.execute(
        text(
            """
            SELECT id, session_date, symbol, contract, direction,
                   entry_time, entry_price, exit_time, exit_price, source
            FROM trade_log
            WHERE session_date = CAST(:d AS date)
            """
        ),
        {"d": trade_day.isoformat()},
    ).mappings().all()
    return [dict(row) for row in rows]


def _master_symbol(db, symbol: str) -> str:
    """arbitrage_master spelling of a futures underlying (BAJAJAUTO → BAJAJ-AUTO). A miss keeps ``symbol``."""
    try:
        from backend.services.trade_log_journal import lookup_master

        # Savepoint: a failed lookup must not abort the sync transaction.
        with db.begin_nested():
            master = lookup_master(db, symbol)
    except Exception:
        logger.info("trade_log broker sync: master lookup skipped for %s", symbol)
        return symbol
    if master and master.get("stock"):
        return str(master["stock"]).strip().upper()
    return symbol


def _stored_symbol(db, plan_kind: str, symbol: str) -> str:
    # Cash and option symbols are stored as the broker names them; only futures use the master spelling.
    if plan_kind == "FUT":
        return _master_symbol(db, symbol)
    return symbol


def _sync_db(
    trade_day: date,
    broker: str,
    plans: Sequence[PlannedTrade],
    fill_count: int,
    segments: Optional[Dict[str, Dict[str, int]]] = None,
) -> Dict[str, Any]:
    from backend.database import SessionLocal
    from backend.services.rule27_trade_log import ensure_trade_log_table, update_trade_fields, upsert_trade
    from backend.services.trade_log_journal import refresh_session_log

    db = SessionLocal()
    try:
        ensure_trade_log_table()
        existing = _load_existing(db, trade_day)

        def insert_fn(payload: Dict[str, Any]) -> None:
            stored = dict(payload)
            stored["symbol"] = _stored_symbol(
                db, str(stored.get("instrument_kind") or "FUT"), str(stored.get("symbol") or "")
            )
            upsert_trade(db, stored)

        def update_fn(row: Dict[str, Any], plan: PlannedTrade) -> None:
            fields = trade_payload(plan, trade_day, broker)
            update_trade_fields(
                db,
                int(row["id"]),
                {
                    "symbol": _stored_symbol(db, plan.kind, plan.log_symbol),
                    "contract": fields["contract"],
                    "direction": plan.direction,
                    "qty": plan.qty,
                    "entry_time": plan.entry_time,
                    "entry_price": plan.entry_price,
                    "exit_time": fields["exit_time"],
                    "exit_price": fields["exit_price"],
                    "notes": fields["notes"],
                },
            )

        applied = apply_plans(plans, existing, trade_day, broker, insert_fn, update_fn)
        if applied["inserted"] or applied["updated"]:
            refresh_session_log(db, trade_day.isoformat(), None, f"broker_{broker}")
        db.commit()
        logger.info(
            "trade_log broker sync %s %s fills=%s inserted=%s updated=%s skipped=%s segments=%s",
            broker,
            trade_day.isoformat(),
            fill_count,
            applied["inserted"],
            applied["updated"],
            applied["skipped"],
            (segments or {}).get("fetched_by_segment"),
        )
        return _summary(broker, trade_day, fill_count, applied, segments)
    except TradeLogBrokerSyncError:
        db.rollback()
        raise
    except Exception as exc:
        db.rollback()
        raise TradeLogBrokerSyncError(str(exc) or "Could not store broker trades.") from exc
    finally:
        db.close()


def sync_from_broker(
    trade_date: Any,
    broker: Any,
    *,
    fills: Optional[Sequence[Fill]] = None,
    existing: Optional[Sequence[Dict[str, Any]]] = None,
    insert_fn: Optional[Callable[[Dict[str, Any]], None]] = None,
    update_fn: Optional[Callable[[Dict[str, Any], PlannedTrade], None]] = None,
) -> Dict[str, Any]:
    """Fetch one IST day's NSE trades (read-only broker calls) and insert trade_log rows.

    Pass ``fills`` to skip the broker call. Pass ``insert_fn`` to skip the database.
    """
    day = parse_trade_date(trade_date)
    name = normalize_broker(broker)
    if fills is None:
        loaded = _fetch_upstox(day) if name == "upstox" else _fetch_dhan(day)
    else:
        loaded = list(fills)
    loaded = _unique_fills(loaded)
    segments = segment_counts(loaded)
    kept = [fill for fill in loaded if fill.segment in KEEP_SEGMENTS]
    plans = plans_from_fills(kept)
    if insert_fn is None and existing is None:
        return _sync_db(day, name, plans, len(kept), segments)
    applied = apply_plans(
        plans,
        list(existing or []),
        day,
        name,
        insert_fn or (lambda _payload: None),
        update_fn,
    )
    return _summary(name, day, len(kept), applied, segments)
