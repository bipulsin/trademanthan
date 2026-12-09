"""TWCTO Kairos configuration & constants."""

from __future__ import annotations

STRATEGY_KEY = "kairos"
PRIORITY_PROVIDER_NAME = "kairos"

# Pre-open CSV qualification thresholds.
MIN_BID_ASK_QTY = 1000.0
MIN_QTY_RATIO = 20.0

# Bias classification.
BIAS_BULLISH = "BULLISH"
BIAS_BEARISH = "BEARISH"
BIAS_NONE = "NONE"

# 1-minute opening momentum signal stages.
STAGE_WATCHING = "WATCHING"
STAGE_ARMED = "ARMED"
STAGE_READY_BUY = "READY_BUY"
STAGE_READY_SELL = "READY_SELL"
STAGE_INVALID = "INVALID"

# IST schedule windows.
WS_ARM_HHMM = (9, 14)
MARKET_OPEN_HHMM = (9, 15)
PRIORITY_LOCK_END_HHMM = (9, 30)
MARKET_CLOSE_HHMM = (15, 30)
WS_CLEANUP_HHMM = (15, 35)
