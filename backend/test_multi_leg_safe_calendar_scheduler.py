"""Safe Calendar scheduler: skip closed days, and catch up after a missed 10:10 entry."""
from datetime import datetime

from backend.services import multi_leg_options as mlo
from backend.services import multi_leg_safe_calendar_scheduler as sched
from backend.services.multi_leg_options import IST


def test_entry_tick_logs_and_skips_when_nse_is_closed(monkeypatch, caplog):
    now = IST.localize(datetime(2027, 1, 26, 10, 10))
    monkeypatch.setattr(mlo, "ist_now", lambda now=None: now or IST.localize(datetime(2027, 1, 26, 10, 10)))
    monkeypatch.setattr(sched, "is_trading_day", lambda day: False)
    called = []
    monkeypatch.setattr(sched, "run_scheduled_paper_entry", lambda clock: called.append(clock) or {"message": "created"})

    with caplog.at_level("INFO"):
        sched._entry_tick()

    assert called == []
    assert "not an NSE trading day" in caplog.text


def test_startup_catch_up_places_missed_paper_trade_during_session(monkeypatch):
    clock = IST.localize(datetime(2027, 1, 1, 14, 5))
    monkeypatch.setattr(mlo, "ist_now", lambda now=None: clock)
    monkeypatch.setattr(sched, "is_trading_day", lambda day: True)
    called = []
    monkeypatch.setattr(
        sched,
        "run_scheduled_paper_entry",
        lambda now: called.append(now) or {"message": "Created PAPER Safe Calendar-NIFTY"},
    )

    sched._entry_tick(catch_up=True)
    assert called == [clock]


def test_regular_tick_does_not_enter_after_retry_window(monkeypatch):
    clock = IST.localize(datetime(2027, 1, 1, 14, 5))
    monkeypatch.setattr(mlo, "ist_now", lambda now=None: clock)
    monkeypatch.setattr(sched, "is_trading_day", lambda day: True)
    called = []
    monkeypatch.setattr(sched, "run_scheduled_paper_entry", lambda now: called.append(now) or {"message": "x"})

    sched._entry_tick()
    assert called == []


def test_startup_catch_up_waits_until_1010(monkeypatch):
    clock = IST.localize(datetime(2027, 1, 1, 9, 45))
    monkeypatch.setattr(mlo, "ist_now", lambda now=None: clock)
    monkeypatch.setattr(sched, "is_trading_day", lambda day: True)
    called = []
    monkeypatch.setattr(sched, "run_scheduled_paper_entry", lambda now: called.append(now) or {"message": "x"})

    sched._entry_tick(catch_up=True)
    assert called == []
