"""Upstox holiday calendar: NSE stays open on SPECIAL_TIMING days such as 1 Jan 2027."""
from datetime import datetime
from types import SimpleNamespace

import pytz

from backend.services.upstox_service import (
    NSE_KNOWN_HOLIDAYS,
    UpstoxService,
    nse_trading_closed_on_holiday,
)

IST = pytz.timezone("Asia/Kolkata")

NEW_YEAR_2027 = {
    "date": "2027-01-01",
    "description": "New Year Day",
    "holiday_type": "SPECIAL_TIMING",
    "closed_exchanges": [],
    "open_exchanges": [
        {"exchange": "NSE", "start_time": 1798775100000, "end_time": 1798797600000},
        {"exchange": "NFO", "start_time": 1798775100000, "end_time": 1798798500000},
    ],
}
REPUBLIC_DAY_2027 = {
    "date": "2027-01-26",
    "description": "Republic Day",
    "holiday_type": "TRADING_HOLIDAY",
    "closed_exchanges": ["NSE", "NFO", "BSE", "BFO"],
    "open_exchanges": [],
}
SETTLEMENT_ONLY = {
    "date": "2027-02-19",
    "description": "Chhatrapati Shivaji Maharaj Jayanti",
    "holiday_type": "SETTLEMENT_HOLIDAY",
    "closed_exchanges": ["CDS", "BCD"],
    "open_exchanges": [{"exchange": "NSE"}, {"exchange": "NFO"}],
}
DIWALI_MUHURAT = {
    "date": "2027-10-29",
    "description": "Diwali Laxmi Pujan",
    "holiday_type": "SPECIAL_TIMING",
    "closed_exchanges": [],
    "open_exchanges": [{"exchange": "NSE"}, {"exchange": "NFO"}],
}


def test_special_timing_and_settlement_days_keep_nse_open():
    assert nse_trading_closed_on_holiday(NEW_YEAR_2027) is False
    assert nse_trading_closed_on_holiday(SETTLEMENT_ONLY) is False
    assert nse_trading_closed_on_holiday(DIWALI_MUHURAT) is False
    assert nse_trading_closed_on_holiday(REPUBLIC_DAY_2027) is True
    assert "2027-01-01" not in NSE_KNOWN_HOLIDAYS[2027]
    assert "2027-10-29" not in NSE_KNOWN_HOLIDAYS[2027]
    assert "2027-01-26" in NSE_KNOWN_HOLIDAYS[2027]


def _service():
    svc = UpstoxService.__new__(UpstoxService)
    svc.get_headers = lambda: {"Authorization": "Bearer test"}
    return svc


def test_get_market_holidays_uses_year_list_and_skips_open_nse_days(monkeypatch):
    captured = {}

    def fake_now(tz=None):
        clock = IST.localize(datetime(2027, 1, 1, 10, 10))
        return clock if tz is None else clock.astimezone(tz)

    def fake_get(url, headers=None, timeout=None):
        captured["url"] = url
        return SimpleNamespace(
            status_code=200,
            json=lambda: {
                "status": "success",
                "data": [NEW_YEAR_2027, REPUBLIC_DAY_2027, SETTLEMENT_ONLY, DIWALI_MUHURAT],
            },
        )

    monkeypatch.setattr("backend.services.upstox_service.datetime", SimpleNamespace(now=fake_now))
    monkeypatch.setattr("backend.services.upstox_service.requests.get", fake_get)

    holidays = _service().get_market_holidays(2027)
    assert captured["url"] == "https://api.upstox.com/v2/market/holidays"
    assert "2027-01-01" not in holidays
    assert "2027-02-19" not in holidays
    assert "2027-10-29" not in holidays
    assert "2027-01-26" in holidays
    assert _service().is_trading_day(IST.localize(datetime(2027, 1, 1, 10, 10))) is True
    assert _service().is_trading_day(IST.localize(datetime(2027, 1, 26, 10, 10))) is False
