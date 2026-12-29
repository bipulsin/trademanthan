"""TWCTO Kairos configuration & constants."""

from __future__ import annotations

import os
from typing import Any

STRATEGY_KEY = "kairos"
PRIORITY_PROVIDER_NAME = "kairos"

# Immutable strategy identity for ops / rollback.
KAIROS_STRATEGY_VERSION = "stage2-c4-v2-5m-candles"

# Observation-only rollout: evaluate + audit + exit-monitor; never auto-place broker orders.
# Manual chart orders and manual trade tracking remain available (operator-initiated).
# Default TRUE for controlled production observation phase.
def _env_bool(name: str, default: bool) -> bool:
    raw = (os.getenv(name) or "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def kairos_observation_only() -> bool:
    return _env_bool("KAIROS_OBSERVATION_ONLY", True)


def kairos_auto_broker_orders_enabled() -> bool:
    """Automatic signal→broker order placement. Always gated; observation mode forces off."""
    if kairos_observation_only():
        return False
    return _env_bool("KAIROS_AUTO_BROKER_ORDERS", False)

# Stage 1 pre-open CSV qualification thresholds (DO NOT MODIFY).
MIN_BID_ASK_QTY = 1000.0
MIN_QTY_RATIO = 20.0

# Stage 1 bias classification.
BIAS_BULLISH = "BULLISH"
BIAS_BEARISH = "BEARISH"
BIAS_NONE = "NONE"

# Legacy Stage 2 1-minute stages (kept for backwards compatibility).
STAGE_WATCHING = "WATCHING"
STAGE_ARMED = "ARMED"
STAGE_READY_BUY = "READY_BUY"
STAGE_READY_SELL = "READY_SELL"
STAGE_INVALID = "INVALID"

# Stage 2 candidate limit & daily freeze.
# Cap raised 6 → 10 per side. Ranking, Stage 1 thresholds, C1–C2, and FUT matching are unchanged.
# Never pad to 10; never replenish beyond 10/side.
MAX_STAGE2_CANDIDATES_PER_SIDE = 10
STAGE2_FREEZE_HHMM = (9, 45)
# Exclusive market-data window is retired. Broker WS/API stay shared with every process.
EXCLUSIVE_WINDOW_START_HHMM = (9, 10)
EXCLUSIVE_WINDOW_END_HHMM = (9, 25)
KAIROS_EXCLUSIVE_WINDOW_ENABLED = False
RESUME_BATCH_GAP_SEC = 8.0
RESUME_MAX_CONCURRENT = 1
# Target WS keys for selected Stage 2 FUT contracts (10 bull + 10 bear).
KAIROS_WS_KEY_TARGET = 20

# Stage 2 four-confirmation states.
S2_PREOPEN_QUALIFIED = "PREOPEN_QUALIFIED"
S2_OPENING_CANDLE_QUALIFIED = "OPENING_CANDLE_QUALIFIED"
S2_WAITING_FOR_CONFIRMATION_4 = "WAITING_FOR_CONFIRMATION_4"
S2_CONFIRMED_BUY = "CONFIRMED_BUY"
S2_CONFIRMED_SELL = "CONFIRMED_SELL"
S2_DROPPED_CONFIRMATION_3 = "DROPPED_CONFIRMATION_3"
S2_DROPPED_CONFIRMATION_4 = "DROPPED_CONFIRMATION_4"
S2_DATA_INCOMPLETE = "DATA_INCOMPLETE"
S2_FROZEN = "FROZEN"

# Legacy Stage 2 state aliases (map to new behaviour; kept for older rows / tests).
S2_WAITING = S2_PREOPEN_QUALIFIED
S2_BREAKOUT_DETECTED = S2_WAITING_FOR_CONFIRMATION_4
S2_VOLUME_CONFIRMED = S2_WAITING_FOR_CONFIRMATION_4
S2_FAILED_BREAKOUT = S2_DROPPED_CONFIRMATION_4
S2_INVALIDATED = S2_DROPPED_CONFIRMATION_3

S2_CONFIRMED_STATES = frozenset({S2_CONFIRMED_BUY, S2_CONFIRMED_SELL})
S2_AWAITING_STATES = frozenset(
    {
        S2_PREOPEN_QUALIFIED,
        S2_OPENING_CANDLE_QUALIFIED,
        S2_WAITING_FOR_CONFIRMATION_4,
        S2_DATA_INCOMPLETE,
    }
)
S2_TERMINAL_REJECT_STATES = frozenset(
    {
        S2_DROPPED_CONFIRMATION_3,
        S2_DROPPED_CONFIRMATION_4,
    }
)
S2_ACTIVE_SLOT_STATES = frozenset(
    {
        S2_PREOPEN_QUALIFIED,
        S2_OPENING_CANDLE_QUALIFIED,
        S2_WAITING_FOR_CONFIRMATION_4,
        S2_DATA_INCOMPLETE,
        S2_CONFIRMED_BUY,
        S2_CONFIRMED_SELL,
    }
)

# Official complete 1m candle sources eligible for C3/C4 (never tick-sampled).
OFFICIAL_CANDLE_SOURCES = frozenset(
    {
        "i1",
        "ws_i1",
        "rest_v3",
        "rest_v2",
        "rest",
        "official",
        "upstox_rest",
        "upstox_i1",
    }
)
# Explicitly rejected for C3/C4 OHLC decisions.
TICK_SAMPLED_CANDLE_SOURCES = frozenset(
    {
        "ltp_vtt",
        "ltp_ltq",
        "ltq",
        "vtt",
        "tick",
        "sampled",
        "tick_sampled",
    }
)

# Freeze watchdog: scheduled freeze is "on time" within this many seconds of 09:45:00.
# Measured at PERSIST time (frozen_at is the wall clock of the persist, never the job start).
FREEZE_ON_TIME_GRACE_SEC = 90
# Postgres advisory lock keys for multi-worker cycle / freeze guards.
PG_LOCK_KAIROS_1M_CYCLE = 81452001
PG_LOCK_KAIROS_FREEZE = 81452002


def freeze_lock_key(trade_date: Any) -> int:
    """Per-trade-date freeze lock: a stuck freeze for one day can never block the next day's."""
    return PG_LOCK_KAIROS_FREEZE * 100_000_000 + int(trade_date.strftime("%Y%m%d"))


# Bounded freeze: the optional final evaluation is time-boxed; the freeze then persists from DB state.
FREEZE_FINAL_EVAL_BUDGET_SEC = 20.0
FREEZE_MAX_SYMBOLS = 32  # 10+10 selected + active-trade FUT keys
# A freeze IN_PROGRESS longer than this is STUCK: the watchdog cancels it and freezes from DB state.
FREEZE_STUCK_SEC = 120.0
# UI shows FREEZE PENDING from this time until the freeze persists.
FREEZE_PENDING_FROM_HHMM = (9, 44)
# C4 timing integrity: a confirmation detected more than this after its candle closed is LATE
# (rule outcome unchanged, tradable=False). Measured against the per-symbol detection wall clock.
C4_DETECTION_GRACE_SEC = 120
# Independent active-trade exit monitor cadence (runs regardless of freeze / 1m cycle state).
EXIT_MONITOR_INTERVAL_SEC = 30
# 1m cycle evaluation budget: symbols not reached are left as persisted and retried next cycle.
CYCLE_EVAL_BUDGET_SEC = 45.0
# Serialises ensure_tables DDL across workers (concurrent ALTER / CREATE INDEX can deadlock).
PG_LOCK_KAIROS_DDL = 81452004
# Morning Setup upload: (namespace, trade_date ordinal) transaction lock serialises uploads per day.
PG_LOCK_KAIROS_UPLOAD_NS = 81452003
UPLOAD_LOCK_TIMEOUT_MS = 15000
MAX_UPLOAD_BYTES = 10 * 1024 * 1024

# Morning Setup upload outcomes (upload safety only — not strategy).
UPLOAD_OUTCOME_CREATED = "CREATED"
UPLOAD_OUTCOME_REPLACED = "REPLACED"
UPLOAD_OUTCOME_IDEMPOTENT = "IDEMPOTENT_EXISTING"

# Opening candle strength (quality indicator only — NOT a mandatory confirmation).
OPEN_STRENGTH_NONE = "NONE"
OPEN_STRENGTH_OPEN_EQ_LOW = "OPEN_EQ_LOW"
OPEN_STRENGTH_OPEN_EQ_HIGH = "OPEN_EQ_HIGH"
# Default NSE F&O tick used for OPEN=LOW / OPEN=HIGH equality (avoids float noise).
DEFAULT_FUT_TICK = 0.05

# C3/C4 use completed 5-minute futures candles.
# First candle starts 09:15 and completes 09:20. Second starts 09:20 and completes 09:25.
CANDLE_INTERVAL_MINUTES = 5
C3_CANDLE_MINUTE = 15
CONF4_CANDLE_MINUTES = (20,)
C3_READY_HHMM = (9, 20)
C4_READY_HHMM = (9, 25)
# After this time a missing official first/second 5m candle is DATA_INCOMPLETE.
C4_INCOMPLETE_HHMM = (9, 26)

# Volume confirmation quality states (display / diagnostics; not a hard gate).
VOL_PENDING = "PENDING"
VOL_STRONG = "STRONG"
VOL_MODERATE = "MODERATE"
VOL_WEAK = "WEAK"
VOL_UNAVAILABLE = "UNAVAILABLE"

# Breakout acceptance states (display / diagnostics).
ACC_PENDING = "PENDING"
ACC_HOLDING = "HOLDING"
ACC_ACCEPTED = "ACCEPTED"
ACC_REJECTED = "REJECTED"

# Trade tracking (strictly separate from Stage 2 signals; monitoring only).
TRADE_TYPE_PAPER = "PAPER"
TRADE_TYPE_ACTUAL = "ACTUAL"
TRADE_STATUS_ACTIVE = "ACTIVE"
TRADE_STATUS_STOP_BREACHED = "STOP_BREACHED"
TRADE_STATUS_CLOSED = "CLOSED"

# Exit trailing modes.
TRAIL_EMA5_PREV = "EMA5_OR_PREV_BAR"
TRAIL_EMA9 = "EMA9"
TRAIL_FAVOURABLE_CANDLE = "FAVOURABLE_CANDLE"
PROFIT_TRAIL_SWITCH_PCT = 0.01  # +1.0% favourable move from execution price

# IST schedule windows.
WS_ARM_HHMM = (9, 14)
MARKET_OPEN_HHMM = (9, 15)
PRIORITY_LOCK_END_HHMM = (9, 30)
MARKET_CLOSE_HHMM = (15, 30)
WS_CLEANUP_HHMM = (15, 35)
