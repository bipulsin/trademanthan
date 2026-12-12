"""LunchEdge configuration defaults and constants."""

from __future__ import annotations

STRATEGY_KEY = "lunchedge"

DIR_BULLISH = "BULLISH"
DIR_BEARISH = "BEARISH"

SOURCE_BULL = "BULL"
SOURCE_BEAR = "BEAR"

TRADE_INTRADAY = "INTRADAY"
TRADE_BTST = "BTST"

EXIT_STOP = "STOP_LOSS"
EXIT_TARGET = "TARGET"
EXIT_SQUARE_OFF = "SQUARE_OFF"
EXIT_BTST_MANDATORY = "BTST_MANDATORY_EXIT"
EXIT_GAP_STOP = "GAP_THROUGH_STOP"

STATUS_NO_BREAKOUT = "NO_BREAKOUT"
STATUS_EXPIRED = "SETUP_EXPIRED"
STATUS_MISSING_PRICE = "MISSING_MARKET_DATA"
STATUS_MISSING_LOT = "MISSING_LOT_SIZE"
STATUS_EXECUTED = "EXECUTED"
STATUS_INVALID = "INVALID"

# Reference candle (IST): 13:15 – 13:45 (30m)
REF_START_HHMM = (13, 15)
REF_END_HHMM = (13, 45)

# Intraday entry windows (IST)
INTRA_ENTRY1_START = (13, 45)
INTRA_ENTRY1_END = (14, 15)
INTRA_ENTRY2_START = (14, 15)
INTRA_ENTRY2_END = (14, 45)
INTRA_ENTRY_CUTOFF = (15, 0)
INTRA_SQUARE_OFF = (15, 15)

# BTST defaults (IST)
BTST_ENTRY_START = (9, 15)
BTST_ENTRY_END = (10, 30)
BTST_MANDATORY_EXIT = (11, 0)

DEFAULT_INTRA_RR = 2.0
DEFAULT_BTST_RR = 2.0

# Transaction cost defaults (per side, as fraction of notional) — configurable.
DEFAULT_BROKERAGE_PCT = 0.0003  # 0.03%
DEFAULT_SLIPPAGE_PCT = 0.0005  # 0.05%
DEFAULT_OTHER_CHARGES_PCT = 0.0002  # STT/exch/GST/stamp approx bundle

DEFAULT_CONFIG = {
    "intraday_rr": DEFAULT_INTRA_RR,
    "btst_rr": DEFAULT_BTST_RR,
    "btst_entry_start": "09:15",
    "btst_entry_end": "10:30",
    "btst_mandatory_exit": "11:00",
    "intraday_square_off": "15:15",
    "brokerage_pct": DEFAULT_BROKERAGE_PCT,
    "slippage_pct": DEFAULT_SLIPPAGE_PCT,
    "other_charges_pct": DEFAULT_OTHER_CHARGES_PCT,
    "data_provider": "upstox",
    "instrument_mode": "futures",
    "bar_interval": "5m",
}


class LunchEdgeConfig:
    """Mutable strategy configuration persisted in lunchedge_config."""

    __slots__ = tuple(DEFAULT_CONFIG.keys())

    def __init__(self, **kwargs):
        for k, v in DEFAULT_CONFIG.items():
            setattr(self, k, kwargs.get(k, v))

    def to_dict(self) -> dict:
        return {k: getattr(self, k) for k in DEFAULT_CONFIG}

    @classmethod
    def from_dict(cls, raw: dict | None) -> "LunchEdgeConfig":
        data = dict(DEFAULT_CONFIG)
        if isinstance(raw, dict):
            for k in DEFAULT_CONFIG:
                if k in raw and raw[k] is not None:
                    data[k] = raw[k]
        return cls(**data)
