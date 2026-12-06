"""Camarilla Edge backtest settings.

Level formulas match TWCTO Camarilla Edge V10. The reversal close band
defaults to 40 percent of H3-L3. The breakout trigger band defaults to
30 percent of H4-H5 or L4-L5, which is separate from the single Pine input.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    reversal_band_pct: float = 40.0
    breakout_band_pct: float = 30.0
    open_tol_atr: float = 0.15
    atr_len: int = 14
    ema_len: int = 21
    bar_minutes: int = 5
    session_open_minute: int = 9 * 60 + 15
    session_last_open_minute: int = 15 * 60 + 25
    cutoff_hour: int = 15
    cutoff_minute: int = 10
    # "close": later price must trade through the breakout candle's close.
    # "extreme": later price must trade through that candle's high (long) or low (short).
    breakout_trigger: str = "close"
    breakout_next_bar_only: bool = False
    # When True, a reversal fills at the next session open and a pending
    # breakout may trigger on the next session until that session's cutoff.
    previous_day_entry_mode: bool = False
    slippage_points: float = 0.0
    brokerage_per_order: float = 20.0
    statutory_fee_rate: float = 0.00018
    lots: int = 1
    enable_reversal: bool = True
    enable_breakout: bool = True
    init_cash: float = 5_000_000.0

    def __post_init__(self) -> None:
        if self.breakout_trigger not in {"close", "extreme"}:
            raise ValueError("breakout_trigger must be 'close' or 'extreme'")
        if self.lots != 1:
            raise ValueError("quantity is one lot; full exits only")

    @property
    def cutoff_minute_of_day(self) -> int:
        return self.cutoff_hour * 60 + self.cutoff_minute


def pine_chart_config(**overrides) -> Config:
    """Settings that mirror the V10 study currently on the chart.

    The study uses one max-close input of 40 for both bands, and the
    pending breakout triggers when price breaks the signal candle's high
    or low.
    """
    base = dict(
        reversal_band_pct=40.0,
        breakout_band_pct=40.0,
        breakout_trigger="extreme",
        open_tol_atr=0.15,
        cutoff_hour=15,
        cutoff_minute=10,
        previous_day_entry_mode=False,
        breakout_next_bar_only=False,
    )
    base.update(overrides)
    return Config(**base)
