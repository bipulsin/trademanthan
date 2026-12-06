"""Production Camarilla Edge knobs. Strategy is disabled by default."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict

from backend.services.camarilla_edge.core.config import Config

STRATEGY_KEY = "camarilla_edge"
SETTINGS_ENABLED_KEY = "camarilla_edge_enabled"

DEFAULT_SEED_SYMBOLS = (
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

MAX_ACTIVE_SYMBOLS = 10
BAR_MINUTES = 5
CANDLE_DAYS_BACK = 12
SCAN_DELAY_SEC = 8
MARKET_OPEN_HHMM = (9, 15)
MARKET_CLOSE_HHMM = (15, 30)

EXIT_REASON_MAP = {
    "sl": "SL_HIT",
    "tp": "TP_HIT",
    "ema21": "EMA21_EXIT",
    "time": "TIME_EXIT",
    "cutoff": "PENDING_CANCELLED_AT_CUTOFF",
    "not_triggered": "PENDING_NOT_TRIGGERED",
}

STATUS_NO_SETUP = "NO_SETUP"
STATUS_PENDING = "PENDING_TRIGGER"
STATUS_ACTIVE = "ACTIVE"
STATUS_CLOSED = "CLOSED"
STATUS_CANCELLED = "CANCELLED"
STATUS_EXPIRED = "EXPIRED"


@dataclass(frozen=True)
class ProductionConfig:
    """Live wrapper around the shared backtest Config."""

    enabled: bool = False
    engine: Config = Config()
    bar_minutes: int = BAR_MINUTES
    candle_days_back: int = CANDLE_DAYS_BACK
    scan_delay_sec: int = SCAN_DELAY_SEC
    max_active_symbols: int = MAX_ACTIVE_SYMBOLS

    def to_public_dict(self) -> Dict[str, Any]:
        return {
            "enabled": self.enabled,
            "bar_minutes": self.bar_minutes,
            "candle_days_back": self.candle_days_back,
            "scan_delay_sec": self.scan_delay_sec,
            "max_active_symbols": self.max_active_symbols,
            "cutoff": f"{self.engine.cutoff_hour:02d}:{self.engine.cutoff_minute:02d}",
            "reversal_band_pct": self.engine.reversal_band_pct,
            "breakout_band_pct": self.engine.breakout_band_pct,
            "breakout_trigger": self.engine.breakout_trigger,
            "brokerage_per_order": self.engine.brokerage_per_order,
            "statutory_fee_rate": self.engine.statutory_fee_rate,
            "slippage_points": self.engine.slippage_points,
            "signal_only": True,
            "places_orders": False,
        }


def production_engine_config(**overrides) -> Config:
    """Authoritative production rules = backtest defaults (close trigger, 30% BT band)."""
    base = dict(
        reversal_band_pct=40.0,
        breakout_band_pct=30.0,
        breakout_trigger="close",
        previous_day_entry_mode=False,
        breakout_next_bar_only=False,
        slippage_points=0.0,
        brokerage_per_order=20.0,
        statutory_fee_rate=0.00018,
        lots=1,
        enable_reversal=True,
        enable_breakout=True,
    )
    base.update(overrides)
    return Config(**base)


def is_strategy_enabled() -> bool:
    """Read enable flag from app_settings; default False."""
    try:
        from sqlalchemy import text

        from backend.database import SessionLocal

        db = SessionLocal()
        try:
            row = db.execute(
                text(
                    """
                    SELECT value FROM app_settings
                    WHERE key = :key
                    LIMIT 1
                    """
                ),
                {"key": SETTINGS_ENABLED_KEY},
            ).fetchone()
            if not row or row[0] is None:
                return False
            raw = str(row[0]).strip().lower()
            return raw in {"1", "true", "yes", "on"}
        finally:
            db.close()
    except Exception:
        return False


def set_strategy_enabled(enabled: bool) -> bool:
    from sqlalchemy import text

    from backend.database import SessionLocal

    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO app_settings (key, value, updated_at)
                VALUES (:key, :value, NOW())
                ON CONFLICT (key) DO UPDATE SET
                    value = EXCLUDED.value,
                    updated_at = NOW()
                """
            ),
            {"key": SETTINGS_ENABLED_KEY, "value": "true" if enabled else "false"},
        )
        db.commit()
        return bool(enabled)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def map_exit_reason(reason: str) -> str:
    return EXIT_REASON_MAP.get(str(reason or "").strip().lower(), str(reason or "").upper())
