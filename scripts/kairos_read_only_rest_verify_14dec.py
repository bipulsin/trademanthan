#!/usr/bin/env python3
"""Read-only Upstox REST verification for 14-Dec-2026 KAIROS symbols.

Safe to run against paperclip app credentials. Does not write to kairos tables.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from backend.services.kairos.config import BIAS_BEARISH, BIAS_BULLISH
from backend.services.kairos.engine import _to_ist, evaluate_stage2, is_official_complete_candle
from backend.services.kairos.service import _tag_rest_bars, _upstox_service

IST = timezone(timedelta(hours=5, minutes=30))
TD = date(2026, 12, 14)

SYMS = {
    "CROMPTON": ("NSE_FO|58944", BIAS_BULLISH, "DROPPED_CONFIRMATION_4"),
    "BHARTIARTL": ("NSE_FO|58923", BIAS_BEARISH, "CONFIRMED_SELL"),
    "PIIND": ("NSE_FO|59084", BIAS_BEARISH, "DROPPED_CONFIRMATION_4"),
    "MCX": ("NSE_FO|59039", BIAS_BEARISH, "CONFIRMED_SELL"),
    "SWIGGY": ("NSE_FO|59123", BIAS_BULLISH, "DROPPED_CONFIRMATION_3"),
}


def main() -> None:
    ux = _upstox_service()
    as_of = datetime(2026, 12, 14, 9, 45, 0, tzinfo=IST)
    print("LIVE_REST_VERIFY begin")
    for sym, (ik, bias, exp) in SYMS.items():
        raw = ux.get_historical_candles_by_instrument_key(
            ik, interval="minutes/1", days_back=1, range_end_date=TD
        ) or []
        tagged = _tag_rest_bars(raw)
        b915 = None
        for b in tagged:
            t = _to_ist(b.get("timestamp"))
            if t and t.hour == 9 and t.minute == 15:
                b915 = b
                break
        if not b915:
            print(sym, "NO_0915", "n=", len(raw))
            continue
        ok = is_official_complete_candle(b915)
        opens = []
        for b in tagged:
            t = _to_ist(b.get("timestamp"))
            if t and t.hour == 9 and t.minute <= 18:
                row = dict(b)
                row["instrument_key"] = ik
                opens.append(row)
        try:
            res = evaluate_stage2(
                bias, opens, session_date=TD, now_ist=as_of, expected_instrument_key=ik
            )
        except TypeError:
            res = evaluate_stage2(bias, opens, session_date=TD, now_ist=as_of)
        state = res.get("stage2_state")
        sig = res.get("signal_at")
        print(
            sym,
            "ik=" + ik,
            "n=" + str(len(raw)),
            "src=" + str(b915.get("candle_source")),
            "official=" + str(ok),
            "OHLC=",
            b915.get("open"),
            b915.get("high"),
            b915.get("low"),
            b915.get("close"),
            "state=" + str(state),
            "signal=" + str(sig),
            "expected=" + exp,
            "match=" + str(state == exp),
        )
    tick = {
        "timestamp": "2026-12-14T09:15:00+05:30",
        "open": 204.18,
        "high": 205.41,
        "low": 204.18,
        "close": 205.41,
        "volume": 1,
        "candle_source": "ltp_vtt",
    }
    print("tick_official", is_official_complete_candle(tick))
    print("LIVE_REST_VERIFY end")


if __name__ == "__main__":
    main()
