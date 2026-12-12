"""Parse LunchEdge universe PDF (Date / Symbol / BULL|BEAR)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union


@dataclass
class UniverseRecord:
    trade_date: date
    symbol: str
    trade_direction: str
    source_file: str
    source_type: str


@dataclass
class ImportReport:
    total_raw_lines: int = 0
    bull_records: int = 0
    bear_records: int = 0
    unique_dates: int = 0
    unique_symbols: int = 0
    valid_records: int = 0
    invalid_rows: List[str] = field(default_factory=list)
    duplicate_records: int = 0
    rows: List[Dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "total_raw_lines": self.total_raw_lines,
            "bull_records": self.bull_records,
            "bear_records": self.bear_records,
            "unique_dates": self.unique_dates,
            "unique_symbols": self.unique_symbols,
            "valid_records": self.valid_records,
            "invalid_rows": list(self.invalid_rows),
            "duplicate_records": self.duplicate_records,
        }


# Spaced columns: "01/10/2026 KALYANKJIL BULL"
_LINE_SPACE = re.compile(
    r"^(\d{2}/\d{2}/\d{4})\s+([A-Z0-9&.\-]+)\s+(BULL|BEAR)\s*$",
    re.IGNORECASE,
)
# Date abuts symbol, spaced type: "15/09/2026SOLARINDS BULL"
_LINE_DATE_ABUT = re.compile(
    r"^(\d{2}/\d{2}/\d{4})([A-Z0-9&.\-]+)\s+(BULL|BEAR)\s*$",
    re.IGNORECASE,
)
# Symbol abuts type (optional date spacing): "01/10/2026 KALYANKJILBULL" or "01/10/2026KALYANKJILBULL"
_LINE_TYPE_ABUT = re.compile(
    r"^(\d{2}/\d{2}/\d{4})\s*([A-Z0-9&.\-]+?)(BULL|BEAR)\s*$",
    re.IGNORECASE,
)


def _parse_date(raw: str) -> Optional[date]:
    raw = str(raw or "").strip()
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d", "%d.%m.%Y"):
        try:
            return datetime.strptime(raw, fmt).date()
        except ValueError:
            continue
    return None


def _clean_symbol(sym: str) -> str:
    s = str(sym or "").strip().upper()
    if s.endswith("-EQ"):
        s = s[:-3]
    return s


def extract_pdf_text(source: Union[str, Path, bytes]) -> str:
    from io import BytesIO

    from pypdf import PdfReader

    if isinstance(source, (bytes, bytearray)):
        reader = PdfReader(BytesIO(source))
    else:
        reader = PdfReader(str(source))
    parts: List[str] = []
    for page in reader.pages:
        parts.append(page.extract_text() or "")
    return "\n".join(parts)


def parse_universe_text(text: str, *, source_file: str = "unknown") -> ImportReport:
    report = ImportReport()
    seen: set[Tuple[date, str, str]] = set()

    for raw_line in (text or "").splitlines():
        line = raw_line.strip()
        if not line or line.lower().startswith("date"):
            continue
        report.total_raw_lines += 1

        m = _LINE_SPACE.match(line) or _LINE_DATE_ABUT.match(line) or _LINE_TYPE_ABUT.match(line)
        if not m:
            report.invalid_rows.append(line)
            continue

        d_raw, sym_raw, src_raw = m.groups()
        td = _parse_date(d_raw)
        sym = _clean_symbol(sym_raw)
        src = src_raw.upper()
        if td is None or not sym or src not in ("BULL", "BEAR"):
            report.invalid_rows.append(line)
            continue

        direction = "BULLISH" if src == "BULL" else "BEARISH"
        key = (td, sym, direction)
        if key in seen:
            report.duplicate_records += 1
            continue
        seen.add(key)

        report.rows.append(
            {
                "trade_date": td,
                "symbol": sym,
                "trade_direction": direction,
                "source_file": source_file,
                "source_type": src,
            }
        )
        if src == "BULL":
            report.bull_records += 1
        else:
            report.bear_records += 1

    report.valid_records = len(report.rows)
    report.unique_dates = len({r["trade_date"] for r in report.rows})
    report.unique_symbols = len({r["symbol"] for r in report.rows})
    return report


def rows_to_records(rows: List[Dict[str, Any]]) -> List[UniverseRecord]:
    return [
        UniverseRecord(
            trade_date=r["trade_date"],
            symbol=r["symbol"],
            trade_direction=r["trade_direction"],
            source_file=r.get("source_file") or "",
            source_type=r["source_type"],
        )
        for r in rows
    ]


def parse_universe_pdf(
    source: Union[str, Path, bytes], *, source_file: Optional[str] = None
) -> ImportReport:
    if isinstance(source, (str, Path)):
        name = source_file or Path(source).name
    else:
        name = source_file or "upload.pdf"
    text = extract_pdf_text(source)
    return parse_universe_text(text, source_file=name)
