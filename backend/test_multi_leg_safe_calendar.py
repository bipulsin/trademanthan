"""Safe Calendar-NIFTY: strikes, expiries, VIX/premium gates, create, display, exit alerts."""
from datetime import date, datetime

import pytest

from backend.services import multi_leg_options as mlo
from backend.services import multi_leg_safe_calendar as safe
from backend.services.multi_leg_options import IST, MultiLegValidationError

TRADE_ID = "dddddddd-dddd-dddd-dddd-dddddddddddd"
FRI_18_DEC = IST.localize(datetime(2026, 12, 18, 11, 0))
MON_21_DEC = IST.localize(datetime(2026, 12, 21, 11, 0))
WED_23_DEC = IST.localize(datetime(2026, 12, 23, 11, 0))
WED_30_DEC = IST.localize(datetime(2026, 12, 30, 11, 0))
LISTED = [
    date(2026, 12, 22),
    date(2026, 12, 29),
    date(2027, 1, 5),
    date(2027, 1, 12),
    date(2027, 1, 19),
    date(2027, 1, 25),
    date(2027, 2, 23),
    date(2027, 3, 30),
]
MONTHLY = [date(2026, 12, 29), date(2027, 1, 25), date(2027, 2, 23), date(2027, 3, 30)]


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    monkeypatch.setattr(safe, "nse_holidays", lambda year: frozenset({date(2026, 12, 25), date(2027, 1, 26)}))
    monkeypatch.setattr(safe, "vix_closes_before", lambda today, fetch=None: [])
    monkeypatch.setattr(mlo, "_upstox", lambda: (_ for _ in ()).throw(AssertionError("no network in tests")))


def _master_rows():
    def ms(day):
        return int(IST.localize(datetime(day.year, day.month, day.day, 15, 30)).timestamp() * 1000)

    rows = []
    token = 50000
    for exp in LISTED:
        for strike in (25600, 25900, 26000, 26200):
            for right in ("CE", "PE"):
                token += 1
                rows.append({
                    "instrument_type": right,
                    "strike_price": strike,
                    "expiry": ms(exp),
                    "instrument_key": f"NSE_FO|{token}",
                    "lot_size": 65,
                    "segment": "NSE_FO",
                    "underlying_symbol": "NIFTY",
                    "weekly": exp not in MONTHLY,
                })
    return rows


def _key_for(rows, strike, right, exp):
    from backend.services.stock_option_signals import expiry_date_from_instrument

    for row in rows:
        if (
            row["strike_price"] == strike
            and row["instrument_type"] == right
            and expiry_date_from_instrument(row) == exp
            ):
                return row["instrument_key"]
    return None


def _market(monkeypatch, *, spot=25868.0, vix=15.2, prices=None, rows=None):
    """Fake quotes: spot/VIX plus per-(strike, right, expiry) LTPs."""
    rows = rows if rows is not None else _master_rows()
    monkeypatch.setattr(mlo, "_rows_for_instrument", lambda _sym: rows)
    default = {
        (26000, "PE", date(2027, 1, 25)): 450.0,
        (26000, "CE", date(2027, 1, 25)): 420.0,
        (26000, "PE", date(2027, 2, 23)): 520.0,
        (26000, "CE", date(2027, 2, 23)): 490.0,
        (26000, "PE", date(2027, 3, 30)): 610.0,
        (26000, "CE", date(2027, 3, 30)): 580.0,
        (25900, "PE", date(2026, 12, 22)): 60.0,
        (26200, "PE", date(2026, 12, 22)): 340.0,
        (25600, "PE", date(2026, 12, 22)): 8.5,
        (25900, "PE", date(2026, 12, 29)): 90.0,
        (26200, "PE", date(2026, 12, 29)): 360.0,
        (25600, "PE", date(2026, 12, 29)): 20.0,
        (25900, "PE", date(2027, 1, 5)): 110.0,
        (26200, "PE", date(2027, 1, 5)): 370.0,
        (25600, "PE", date(2027, 1, 5)): 28.0,
        (25900, "PE", date(2027, 1, 12)): 125.0,
        (26200, "PE", date(2027, 1, 12)): 380.0,
        (25600, "PE", date(2027, 1, 12)): 34.0,
    }
    if prices:
        default.update(prices)
    by_key = {_key_for(rows, s, r, e): px for (s, r, e), px in default.items() if px is not None}
    calls = []

    def fake_ltps(keys):
        calls.append(list(keys))
        out = {}
        for k in keys:
            if k == safe.NIFTY_SPOT_KEY:
                out[k] = spot
            elif k == safe.INDIA_VIX_KEY:
                out[k] = vix
            else:
                out[k] = by_key.get(k)
        return out

    monkeypatch.setattr(mlo, "_fetch_ltps", fake_ltps)
    return calls


# ------------------------------------------------------ strikes and expiries

def test_users_example_spot_25868_on_monday_21_dec():
    atm, legs, problems = safe.plan_legs(25868, date(2026, 12, 21), LISTED, MONTHLY)
    assert problems == []
    assert atm == 25900
    got = [(l["side"], l["lots"], l["option_type"], l["strike"], l["expiry"]) for l in legs]
    assert got == [
        ("BUY", 4, "PE", 26000, date(2027, 1, 25)),
        ("BUY", 1, "CE", 26000, date(2027, 1, 25)),
        ("SELL", 1, "PE", 25900, date(2026, 12, 29)),
        ("SELL", 1, "PE", 26200, date(2026, 12, 29)),
        ("SELL", 1, "PE", 25600, date(2026, 12, 29)),
    ]


def test_today_23_dec_sells_the_weekly_after_the_coming_one():
    _, legs, problems = safe.plan_legs(25868, date(2026, 12, 23), LISTED, MONTHLY)
    assert problems == []
    assert {l["expiry"] for l in legs if l["side"] == "SELL"} == {date(2027, 1, 5)}
    assert {l["expiry"] for l in legs if l["side"] == "BUY"} == {date(2027, 1, 25)}


def test_click_on_weekly_expiry_day_still_skips_one_listed_expiry():
    # 22 Dec is an expiry day, so the nearest upcoming is 29 Dec and sells use 5 Jan.
    _, legs, _ = safe.plan_legs(25868, date(2026, 12, 22), LISTED, MONTHLY)
    assert {l["expiry"] for l in legs if l["side"] == "SELL"} == {date(2027, 1, 5)}
    assert {l["expiry"] for l in legs if l["side"] == "BUY"} == {date(2027, 1, 25)}


def test_end_of_month_edges():
    # Monthly expiry day: nearest upcoming is 5 Jan, sells use 12 Jan.
    assert safe.next_weekly_expiry(LISTED, date(2026, 12, 29)) == date(2027, 1, 12)
    assert safe.next_month_expiry(MONTHLY, date(2026, 12, 29)) == date(2027, 1, 25)
    # After December's monthly has expired the front month is January, so next month rolls to February.
    assert safe.next_weekly_expiry(LISTED, date(2026, 12, 30)) == date(2027, 1, 12)
    assert safe.next_month_expiry(MONTHLY, date(2026, 12, 30)) == date(2027, 2, 23)
    # 23 Dec: nearest upcoming is the 29 Dec monthly, sells use 5 Jan.
    assert safe.next_weekly_expiry(LISTED, date(2026, 12, 23)) == date(2027, 1, 5)
    assert safe.SAFE_CALENDAR_CONFIG["weekly_expiry_skip"] == 1


def test_missing_expiries_are_reported():
    _, legs, problems = safe.plan_legs(25868, date(2027, 3, 31), LISTED, MONTHLY)
    assert all(l["expiry"] is None for l in legs)
    assert len(problems) == 2
    _, _, short = safe.plan_legs(25868, date(2027, 3, 20), LISTED, MONTHLY)
    assert any("Need 2 listed NIFTY expiries" in p and "only 1 listed" in p for p in short)


def test_atm_rounding_at_x50_rounds_up():
    assert safe.atm_strike(25868) == 25900
    assert safe.atm_strike(25850) == 25900
    assert safe.atm_strike(25849.95) == 25800
    assert safe.atm_strike(25950.0) == 26000
    _, legs, _ = safe.plan_legs(25850, date(2026, 12, 21), LISTED, MONTHLY)
    assert [l["strike"] for l in legs] == [26000, 26000, 25900, 26200, 25600]


def test_thresholds_live_in_one_config():
    cfg = safe.SAFE_CALENDAR_CONFIG
    assert (cfg["vix_min"], cfg["vix_max"]) == (12.0, 19.0)
    assert (cfg["premium_min"], cfg["premium_max"]) == (800.0, 1200.0)
    assert [l["lots"] for l in cfg["legs"]] == [4, 1, 1, 1, 1]
    assert [l["strike_offset"] for l in cfg["legs"]] == [100, 100, 0, 300, -300]
    assert cfg["late_month_from_day"] == 20


def test_late_month_is_the_monthly_after_normal_next_month():
    assert safe.late_month_expiry(MONTHLY, date(2026, 12, 23)) == date(2027, 2, 23)
    assert safe.next_month_expiry(MONTHLY, date(2026, 12, 23)) == date(2027, 1, 25)
    # After December's monthly has expired, normal next month is already February.
    assert safe.next_month_expiry(MONTHLY, date(2026, 12, 30)) == date(2027, 2, 23)
    assert safe.late_month_expiry(MONTHLY, date(2026, 12, 30)) == date(2027, 3, 30)
    assert not safe.late_month_available(date(2026, 12, 19))
    assert safe.late_month_available(date(2026, 12, 20))
    assert safe.resolve_month_choice(None, date(2026, 12, 19)) == safe.MONTH_CHOICE_NEXT
    assert safe.resolve_month_choice(None, date(2026, 12, 20)) == safe.MONTH_CHOICE_LATE
    assert safe.resolve_month_choice("NEXT_MONTH", date(2026, 12, 23)) == safe.MONTH_CHOICE_NEXT


# --------------------------------------------------------------------- gates

@pytest.mark.parametrize("vix,ok", [(12.0, True), (19.0, True), (15.5, True), (11.99, False), (19.01, False)])
def test_vix_gate_boundaries(vix, ok):
    assert safe.vix_gate(vix)["ok"] is ok


def test_vix_gate_messages():
    assert safe.vix_gate(20.4)["message"] == "India VIX 20.4 is above 19 (allowed 12–19)."
    assert safe.vix_gate(11.2)["message"] == "India VIX 11.2 is below 12 (allowed 12–19)."
    missing = safe.vix_gate(None)
    assert missing["ok"] is False and "unavailable" in missing["message"]


def _premium_legs(pe, ce):
    exp = date(2027, 1, 25)
    return (
        {"option_type": "PE", "strike": 26000, "expiry": exp, "ltp": pe},
        {"option_type": "CE", "strike": 26000, "expiry": exp, "ltp": ce},
    )


@pytest.mark.parametrize("pe,ce,ok", [
    (400, 400, True),
    (600, 600, True),
    (450, 420, True),
    (400, 399.95, False),
    (600, 600.05, False),
])
def test_premium_gate_boundaries(pe, ce, ok):
    assert safe.premium_gate(*_premium_legs(pe, ce))["ok"] is ok


def test_premium_gate_message_and_units():
    gate = safe.premium_gate(*_premium_legs(700, 584))
    assert gate["value"] == 1284
    assert gate["message"] == "Premium PE 26000 + CE 26000 (25-Jan-27) = 1,284 is above 1,200 (allowed 800–1,200)."
    assert "option points per unit" in gate["unit_note"]
    low = safe.premium_gate(*_premium_legs(300, 250))
    assert "is below 800" in low["message"]
    missing = safe.premium_gate(*_premium_legs(None, 420))
    assert missing["ok"] is False and missing["value"] is None
    assert missing["message"] == "Premium unavailable: no LTP for PE 26000 (25-Jan-27)."


# -------------------------------------------------------------- full preview

def test_preview_builds_legs_lots_and_passes(monkeypatch):
    calls = _market(monkeypatch)
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["late_month_available"] is False
    assert plan["expiry_options"] == []
    assert plan["can_create"] is True, plan["problems"]
    assert plan["atm"] == 25900
    assert plan["next_month_expiry"] == "2027-01-25"
    assert plan["weekly_expiry"] == "2026-12-29"
    legs = plan["legs"]
    assert [(l["side"], l["option_type"], l["strike"], l["expiry"], l["lots"], l["qty"]) for l in legs] == [
        ("BUY", "PE", 26000, "2027-01-25", 4, 260),
        ("BUY", "CE", 26000, "2027-01-25", 1, 65),
        ("SELL", "PE", 25900, "2026-12-29", 1, 65),
        ("SELL", "PE", 26200, "2026-12-29", 1, 65),
        ("SELL", "PE", 25600, "2026-12-29", 1, 65),
    ]
    assert [l["expiry_label"] for l in legs] == ["25-Jan-27"] * 2 + ["29-Dec-26"] * 3
    assert all(l["instrument_key"].startswith("NSE_FO|") for l in legs)
    assert plan["premium"]["value"] == 870 and plan["premium"]["ok"]
    assert plan["vix"]["ok"]
    # Two quote batches: spot + VIX, then the five option keys together.
    assert len(calls) == 2 and len(calls[1]) == 5


def test_preview_with_both_gates_failing_lists_both(monkeypatch):
    _market(monkeypatch, vix=20.4, prices={
        (26000, "PE", date(2027, 1, 25)): 700.0,
        (26000, "CE", date(2027, 1, 25)): 584.0,
    })
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["can_create"] is False
    assert plan["message"] == (
        "Can't create: India VIX 20.4 is above 19 (allowed 12–19). "
        "Premium PE 26000 + CE 26000 (25-Jan-27) = 1,284 is above 1,200 (allowed 800–1,200)."
    )


def test_preview_missing_spot_vix_and_ltp(monkeypatch):
    _market(monkeypatch, spot=None)
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["can_create"] is False and plan["legs"] == []
    assert any("NIFTY spot unavailable" in p for p in plan["problems"])

    _market(monkeypatch, vix=None)
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["can_create"] is False
    assert any("India VIX unavailable" in p for p in plan["problems"])

    _market(monkeypatch, prices={(25600, "PE", date(2026, 12, 29)): None})
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["can_create"] is False
    assert "No LTP for SELL PE 25600 (29-Dec-26)." in plan["problems"]

    _market(monkeypatch, rows=[])
    plan = safe.compute_plan(FRI_18_DEC)
    assert plan["can_create"] is False
    assert any("instrument master" in p for p in plan["problems"])


def test_preview_when_market_is_closed_still_allows_paper_create(monkeypatch):
    _market(monkeypatch)
    evening = IST.localize(datetime(2026, 12, 18, 20, 0))
    plan = safe.compute_plan(evening)
    assert plan["market_open"] is False and plan["can_create"] is True
    assert plan["legs"] and plan["premium"]["ok"] and plan["vix"]["ok"]
    assert all(leg["ltp"] is not None for leg in plan["legs"])
    assert not any("market is closed" in p.lower() for p in plan["problems"])
    sunday = IST.localize(datetime(2026, 12, 20, 20, 0))
    weekend = safe.compute_plan(sunday)
    assert weekend["market_open"] is False and weekend["can_create"] is True
    holiday = IST.localize(datetime(2026, 12, 25, 11, 0))
    closed_holiday = safe.compute_plan(holiday)
    assert closed_holiday["market_open"] is False and closed_holiday["can_create"] is True


def test_day_19_has_no_late_month_option(monkeypatch):
    _market(monkeypatch)
    plan = safe.compute_plan(IST.localize(datetime(2026, 12, 19, 11, 0)))
    assert plan["late_month_available"] is False
    assert plan["month_choice"] == safe.MONTH_CHOICE_NEXT
    assert plan["next_month_expiry"] == "2027-01-25"
    assert plan["expiry_options"] == []


def test_day_20_recommends_late_month_and_prices_both_choices(monkeypatch):
    calls = _market(monkeypatch)
    plan = safe.compute_plan(WED_23_DEC)
    assert plan["late_month_available"] is True
    assert plan["recommended_month_choice"] == safe.MONTH_CHOICE_LATE
    assert plan["month_choice"] == safe.MONTH_CHOICE_LATE
    assert plan["normal_next_month_expiry"] == "2027-01-25"
    assert plan["late_month_expiry"] == "2027-02-23"
    assert plan["next_month_expiry"] == "2027-02-23"
    # Sell legs use the weekly after the nearest upcoming one: 5 Jan, not 29 Dec.
    assert plan["weekly_expiry"] == "2027-01-05"
    assert {leg["expiry"] for leg in plan["legs"] if leg["side"] == "BUY"} == {"2027-02-23"}
    assert {leg["expiry"] for leg in plan["legs"] if leg["side"] == "SELL"} == {"2027-01-05"}
    # Late-month premium: PE 520 + CE 490 = 1010.
    assert plan["premium"]["value"] == 1010 and plan["premium"]["ok"]
    by_choice = {row["choice"]: row for row in plan["expiry_options"]}
    assert by_choice[safe.MONTH_CHOICE_NEXT]["expiry_label"] == "25-Jan-27"
    assert by_choice[safe.MONTH_CHOICE_LATE]["expiry_label"] == "23-Feb-27"
    assert by_choice[safe.MONTH_CHOICE_LATE]["recommended"] is True
    assert by_choice[safe.MONTH_CHOICE_NEXT]["recommended"] is False
    assert by_choice[safe.MONTH_CHOICE_NEXT]["premium"]["value"] == 870
    assert by_choice[safe.MONTH_CHOICE_LATE]["premium"]["value"] == 1010
    # One option-quote batch covers both buy expiries plus the weekly sells.
    assert len(calls) == 2 and len(calls[1]) == 7

    nxt = safe.compute_plan(WED_23_DEC, month_choice="NEXT_MONTH")
    assert nxt["month_choice"] == safe.MONTH_CHOICE_NEXT
    assert nxt["next_month_expiry"] == "2027-01-25"
    assert nxt["premium"]["value"] == 870
    assert {leg["expiry"] for leg in nxt["legs"] if leg["side"] == "SELL"} == {"2027-01-05"}


def test_premium_gate_follows_the_selected_expiry(monkeypatch):
    _market(monkeypatch, prices={
        (26000, "PE", date(2027, 2, 23)): 700.0,
        (26000, "CE", date(2027, 2, 23)): 584.0,
    })
    late = safe.compute_plan(WED_23_DEC)
    assert late["premium"]["value"] == 1284 and late["premium"]["ok"] is False
    assert "23-Feb-27" in late["premium"]["message"]
    nxt = safe.compute_plan(WED_23_DEC, month_choice="NEXT_MONTH")
    assert nxt["premium"]["value"] == 870 and nxt["premium"]["ok"] is True


def test_after_monthly_expiry_late_month_is_still_offered(monkeypatch):
    _market(monkeypatch)
    plan = safe.compute_plan(WED_30_DEC)
    assert plan["late_month_available"] is True
    assert plan["normal_next_month_expiry"] == "2027-02-23"
    assert plan["late_month_expiry"] == "2027-03-30"
    assert plan["next_month_expiry"] == "2027-03-30"
    assert plan["weekly_expiry"] == "2027-01-12"
    nxt = safe.compute_plan(WED_30_DEC, month_choice="NEXT_MONTH")
    assert nxt["next_month_expiry"] == "2027-02-23"


# -------------------------------------------------------------------- create

class _Fetch:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


class _RecordingDB:
    def __init__(self):
        self.statements = []

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.statements.append((sql, dict(params or {})))
        if "MAX(trade_no)" in sql:
            return _Fetch((41,))
        return _Fetch(None)

    def commit(self):
        return None

    def rollback(self):
        return None

    def close(self):
        return None


def _bind_db(monkeypatch):
    db = _RecordingDB()
    monkeypatch.setattr(mlo, "ensure_multi_leg_tables", lambda: None)
    monkeypatch.setattr(mlo, "SessionLocal", lambda: db)
    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: {"id": trade_id, "trade_no": 42})
    monkeypatch.setattr("backend.services.multi_leg_ws_ltp.sync_subscriptions", lambda **kwargs: None)
    return db


def _params(db, marker):
    return [params for sql, params in db.statements if marker in sql]


def test_create_records_tagged_calendar_with_lot_sizes(monkeypatch):
    _market(monkeypatch)
    db = _bind_db(monkeypatch)
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: date(2026, 12, 21))
    preview = safe.compute_plan(FRI_18_DEC)
    out = safe.create_safe_calendar(preview["signature"], FRI_18_DEC)
    assert out["created"] is True
    assert out["message"].startswith("Created PAPER Safe Calendar-NIFTY #42")
    header = _params(db, "INSERT INTO multi_leg_trades")[0]
    assert header["trade_type"] == "CALENDAR"
    assert header["strategy_tag"] == "SAFE_CALENDAR"
    assert header["is_paper"] is True
    assert header["instrument"] == "NIFTY"
    assert header["spot"] == 25868.0
    assert header["expiry_date"] == date(2026, 12, 29)
    legs = _params(db, "INSERT INTO multi_leg_trade_legs")
    assert [(l["side"], l["option_type"], l["strike_price"], l["leg_expiry_date"], l["lot_size"]) for l in legs] == [
        ("BUY", "PE", 26000, date(2027, 1, 25), 260),
        ("BUY", "CE", 26000, date(2027, 1, 25), 65),
        ("SELL", "PE", 25900, date(2026, 12, 29), 65),
        ("SELL", "PE", 26200, date(2026, 12, 29), 65),
        ("SELL", "PE", 25600, date(2026, 12, 29), 65),
    ]
    assert [l["qualifier"] for l in legs] == ["MAIN"] * 5
    assert [l["entry_price"] for l in legs] == [450.0, 420.0, 90.0, 360.0, 20.0]
    assert all(l["entry_time"] == FRI_18_DEC for l in legs)
    assert [l["leg_pnl"] for l in legs] == [0.0] * 5


def test_paper_create_after_hours_uses_ltp_and_creation_time(monkeypatch):
    _market(monkeypatch)
    db = _bind_db(monkeypatch)
    evening = IST.localize(datetime(2026, 12, 18, 20, 0))
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: evening.date())
    preview = safe.compute_plan(evening)
    assert preview["can_create"] is True
    out = safe.create_safe_calendar(preview["signature"], evening)
    assert out["created"] is True
    header = _params(db, "INSERT INTO multi_leg_trades")[0]
    assert header["is_paper"] is True
    legs = _params(db, "INSERT INTO multi_leg_trade_legs")
    assert [l["entry_price"] for l in legs] == [leg["ltp"] for leg in preview["legs"]]
    assert all(l["entry_time"] == evening for l in legs)

    sunday = IST.localize(datetime(2026, 12, 20, 20, 0))
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: sunday.date())
    weekend = safe.compute_plan(sunday)
    assert weekend["can_create"] is True
    created = safe.create_safe_calendar(weekend["signature"], sunday)
    assert created["created"] is True


def test_after_hours_still_blocks_missing_ltp_and_failed_gates(monkeypatch):
    evening = IST.localize(datetime(2026, 12, 18, 20, 0))
    _market(monkeypatch, prices={(25600, "PE", date(2026, 12, 29)): None})
    plan = safe.compute_plan(evening)
    assert plan["can_create"] is False
    assert "No LTP for SELL PE 25600 (29-Dec-26)." in plan["problems"]

    _market(monkeypatch, vix=20.4)
    plan = safe.compute_plan(evening)
    assert plan["can_create"] is False
    assert any("India VIX 20.4 is above 19" in p for p in plan["problems"])

    _market(monkeypatch, prices={
        (26000, "PE", date(2027, 1, 25)): 200.0,
        (26000, "CE", date(2027, 1, 25)): 200.0,
    })
    plan = safe.compute_plan(evening)
    assert plan["can_create"] is False
    assert plan["premium"]["ok"] is False
    assert any("Premium" in p or "premium" in p.lower() for p in plan["problems"])


def test_create_is_blocked_when_a_gate_fails_or_the_plan_moved(monkeypatch):
    created = []
    monkeypatch.setattr(mlo, "create_trade", lambda body: created.append(body) or {"trade_no": 1})
    _market(monkeypatch, vix=20.4)
    out = safe.create_safe_calendar(None, FRI_18_DEC)
    assert out["created"] is False
    assert out["message"].startswith("Not created: India VIX 20.4 is above 19")

    _market(monkeypatch)
    out = safe.create_safe_calendar("BUY:PE:25900:2027-01-25:4|stale", FRI_18_DEC)
    assert out["created"] is False and "changed since the preview" in out["message"]
    assert created == []


def test_confirm_recheck_uses_the_selected_expiry(monkeypatch):
    _market(monkeypatch)
    created = []
    monkeypatch.setattr(mlo, "create_trade", lambda body: created.append(body) or {"id": "x", "trade_no": 9})
    late = safe.compute_plan(WED_23_DEC)
    nxt = safe.compute_plan(WED_23_DEC, month_choice="NEXT_MONTH")
    # A next-month signature must not create a late-month trade.
    mismatch = safe.create_safe_calendar(nxt["signature"], WED_23_DEC, month_choice="LATE_MONTH")
    assert mismatch["created"] is False and "changed since the preview" in mismatch["message"]
    out = safe.create_safe_calendar(late["signature"], WED_23_DEC, month_choice="LATE_MONTH")
    assert out["created"] is True
    assert created[0]["legs"][0]["leg_expiry_date"] == "2027-02-23"
    assert created[0]["legs"][2]["leg_expiry_date"] == "2027-01-05"
    chosen = safe.create_safe_calendar(nxt["signature"], WED_23_DEC, month_choice="NEXT_MONTH")
    assert chosen["created"] is True
    assert created[1]["legs"][0]["leg_expiry_date"] == "2027-01-25"


def test_strategy_tag_is_validated(monkeypatch):
    _bind_db(monkeypatch)
    monkeypatch.setattr(mlo, "resolve_option_contract", lambda *a: {"lot_size": 65, "instrument_key": "NSE_FO|1"})
    body = {
        "trade_type": "STRADDLE",
        "instrument": "NIFTY",
        "spot_price_entry": 26000,
        "strategy_tag": "SAFE_CALENDAR",
        "legs": [
            {"qualifier": "MAIN", "side": "SELL", "option_type": "CE", "strike_price": 26000,
             "entry_price": 100, "entry_time": "2026-12-21T11:00:00+05:30", "leg_expiry_date": "2027-01-25"},
            {"qualifier": "MAIN", "side": "SELL", "option_type": "PE", "strike_price": 26000,
             "entry_price": 100, "entry_time": "2026-12-21T11:00:00+05:30", "leg_expiry_date": "2027-01-25"},
        ],
    }
    with pytest.raises(MultiLegValidationError, match="only valid on a CALENDAR"):
        mlo.create_trade(body)
    with pytest.raises(MultiLegValidationError, match="strategy_tag must be"):
        mlo.create_trade({**body, "trade_type": "CALENDAR", "strategy_tag": "OTHER"})


def test_calendar_keeps_whole_lot_sizes_and_straddle_is_unchanged(monkeypatch):
    monkeypatch.setattr(mlo, "resolve_option_contract", lambda *a: {"lot_size": 65, "instrument_key": "NSE_FO|1"})
    raw = {"qualifier": "MAIN", "side": "BUY", "option_type": "PE", "strike_price": 26000, "entry_price": 450,
           "entry_time": "2026-12-21T11:00:00+05:30", "leg_expiry_date": "2027-01-25", "lot_size": 260}
    exp = date(2027, 1, 25)
    cal = mlo._normalize_leg_input(raw, instrument="NIFTY", header_expiry=exp, trade_type="CALENDAR")
    assert cal["lot_size"] == 260 and cal["qty"] == 260
    with pytest.raises(MultiLegValidationError, match="whole number of lots"):
        mlo._normalize_leg_input({**raw, "lot_size": 100}, instrument="NIFTY", header_expiry=exp, trade_type="CALENDAR")
    plain = mlo._normalize_leg_input({**raw, "lot_size": None}, instrument="NIFTY", header_expiry=exp, trade_type="CALENDAR")
    assert plain["lot_size"] == 65
    straddle = mlo._normalize_leg_input(raw, instrument="NIFTY", header_expiry=exp, trade_type="STRADDLE")
    assert straddle["lot_size"] == 65


# ------------------------------------------------------------------- display

def _header(**extra):
    row = {
        "trade_id": TRADE_ID,
        "trade_type": "CALENDAR",
        "instrument": "NIFTY",
        "spot_price_entry": 25868,
        "entry_date": date(2026, 12, 16),
        "expiry_date": date(2026, 12, 22),
        "status": "ACTIVE",
        "trade_no": 123,
        "strategy_tag": "SAFE_CALENDAR",
    }
    row.update(extra)
    return row


def _row(n, side, right, strike, expiry, lot=65, **extra):
    row = {
        "leg_id": f"{n:08d}-0000-0000-0000-000000000000",
        "qualifier": "MAIN",
        "side": side,
        "option_type": right,
        "strike_price": strike,
        "leg_expiry_date": expiry,
        "entry_price": 100.0,
        "entry_time": MON_21_DEC,
        "exit_price": None,
        "exit_time": None,
        "ltp": 100.0,
        "lot_size": lot,
    }
    row.update(extra)
    return row


def _safe_rows():
    jan, dec = date(2027, 1, 25), date(2026, 12, 22)
    return [
        _row(1, "BUY", "PE", 26000, jan, lot=260),
        _row(2, "BUY", "CE", 26000, jan),
        _row(3, "SELL", "PE", 25900, dec),
        _row(4, "SELL", "PE", 26200, dec),
        _row(5, "SELL", "PE", 25600, dec),
    ]


def _public(monkeypatch, header, rows, today=date(2026, 12, 21)):
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: today)
    monkeypatch.setattr(mlo, "_resolve_contract_lot_for_legs", lambda instrument, legs: 65)
    return mlo._public_trade(header, rows)


def test_late_month_expiry_column_shows_the_chosen_dates(monkeypatch):
    jan_unused = date(2027, 2, 23)
    rows = [
        _row(1, "BUY", "PE", 26000, jan_unused, lot=260),
        _row(2, "BUY", "CE", 26000, jan_unused),
        _row(3, "SELL", "PE", 25900, date(2026, 12, 29)),
        _row(4, "SELL", "PE", 26200, date(2026, 12, 29)),
        _row(5, "SELL", "PE", 25600, date(2026, 12, 29)),
    ]
    trade = _public(monkeypatch, _header(expiry_date=date(2026, 12, 29)), rows, today=date(2026, 12, 23))
    assert trade["safe_calendar"]["expiry_text"] == "23-Feb-27 / 29-Dec-26"
    assert trade["safe_calendar"]["next_month_expiry"] == "2027-02-23"
    assert trade["safe_calendar"]["weekly_expiry"] == "2026-12-29"


def test_expiry_column_shows_next_month_then_weekly(monkeypatch):
    trade = _public(monkeypatch, _header(), _safe_rows())
    assert trade["strategy_tag"] == "SAFE_CALENDAR"
    assert trade["safe_calendar"]["expiry_text"] == "25-Jan-27 / 22-Dec-26"
    assert trade["safe_calendar"]["weekly_expiry"] == "2026-12-22"
    assert trade["safe_calendar"]["next_month_expiry"] == "2027-01-25"
    assert trade["legs"][0]["lot_size"] == 260 and trade["legs"][0]["qty"] == 260


def test_rolled_weekly_sell_legs_show_the_open_weekly(monkeypatch):
    rows = _safe_rows()
    for row in rows[2:]:
        row.update(exit_price=5.0, exit_time=IST.localize(datetime(2026, 12, 22, 15, 0)))
    rows.append(_row(6, "SELL", "PE", 25900, date(2026, 12, 29), qualifier="ADJ"))
    trade = _public(monkeypatch, _header(), rows, today=date(2026, 12, 23))
    assert trade["safe_calendar"]["expiry_text"] == "25-Jan-27 / 29-Dec-26"


def test_plain_calendar_and_other_types_have_no_safe_fields(monkeypatch):
    calendar = _public(monkeypatch, _header(strategy_tag=None), _safe_rows())
    assert "strategy_tag" not in calendar and "safe_calendar" not in calendar
    assert calendar["is_paper"] is False
    straddle = _public(monkeypatch, _header(trade_type="STRADDLE", strategy_tag=None), _safe_rows()[2:4])
    assert "strategy_tag" not in straddle and "safe_calendar" not in straddle
    assert straddle["is_paper"] is False
    # A tag on a trade later edited to another type no longer counts as Safe Calendar.
    retyped = _public(monkeypatch, _header(trade_type="IRON_FLY"), _safe_rows()[:4])
    assert "safe_calendar" not in retyped


CLOSES = [(date(2026, 12, 16), 16.4), (date(2026, 12, 17), 15.8), (date(2026, 12, 18), 15.1)]


def test_vix_history_display_live_and_pre_open():
    live = safe.vix_series(14.6, CLOSES, session_started=True, today=date(2026, 12, 18))
    assert live["text"] == "VIX 16.4 → 15.8 → 14.6 (today)"
    assert live["declining"] is True
    flat = safe.vix_series(15.1, CLOSES, session_started=True)
    assert flat["declining"] is False
    pre_open = safe.vix_series(15.1, CLOSES, session_started=False)
    assert pre_open["text"] == "VIX 16.4 → 15.8 → 15.1 (last close 18-Dec-26)"
    assert pre_open["declining"] is None
    assert safe.vix_series(None, [], session_started=True)["text"] == "VIX —"


def test_vix_chain_starts_on_the_trade_entry_day():
    entered_today = safe.vix_series(
        14.6, CLOSES, session_started=True, entry_date=date(2026, 12, 18), today=date(2026, 12, 18)
    )
    assert [p["value"] for p in entered_today["points"]] == [14.6]
    assert entered_today["declining"] is None

    one_day_old = safe.vix_series(
        14.6, CLOSES, session_started=True, entry_date=date(2026, 12, 17), today=date(2026, 12, 18)
    )
    assert [p["value"] for p in one_day_old["points"]] == [15.8, 14.6]
    assert one_day_old["declining"] is None

    two_days_old = safe.vix_series(
        14.6, CLOSES, session_started=True, entry_date=date(2026, 12, 16), today=date(2026, 12, 18)
    )
    assert [p["value"] for p in two_days_old["points"]] == [16.4, 15.8, 14.6]
    assert two_days_old["declining"] is True


def test_missing_daily_candle_keeps_the_last_trading_day(monkeypatch):
    """After the close, a missing daily candle must not shift the series back a day."""
    evening = IST.localize(datetime(2026, 12, 23, 18, 0))
    daily = [(date(2026, 12, 18), 13.39), (date(2026, 12, 21), 13.62), (date(2026, 12, 22), 13.38)]
    closes = safe.completed_vix_closes(
        evening,
        live=13.07,
        daily=daily,
        intraday_close=lambda day: 13.06 if day == date(2026, 12, 23) else None,
    )
    assert closes[-1] == (date(2026, 12, 23), 13.06)
    series = safe.vix_series(13.07, closes, session_started=False)
    assert [p["date"] for p in series["points"]] == ["2026-12-21", "2026-12-22", "2026-12-23"]
    assert [p["value"] for p in series["points"]] == [13.62, 13.38, 13.06]

    before_open = IST.localize(datetime(2026, 12, 24, 0, 5))
    filled = safe.completed_vix_closes(
        before_open,
        live=13.07,
        daily=daily,
        intraday_close=lambda day: None,
    )
    assert filled[-1] == (date(2026, 12, 23), 13.07)
    pre = safe.vix_series(13.07, filled, session_started=False)
    assert [p["date"] for p in pre["points"]] == ["2026-12-21", "2026-12-22", "2026-12-23"]
    assert pre["points"][-1]["value"] == 13.07


def test_vix_history_is_fetched_once_per_day(monkeypatch):
    monkeypatch.undo()
    monkeypatch.setattr(safe, "_VIX_CACHE", {"day": None, "closes": [], "tried_at": 0.0})
    calls = []

    def fetch(today):
        calls.append(today)
        return list(CLOSES)

    day = date(2026, 12, 21)
    assert safe.vix_closes_before(day, fetch) == CLOSES
    assert safe.vix_closes_before(day, fetch) == CLOSES
    assert len(calls) == 1
    safe.vix_closes_before(date(2026, 12, 22), fetch)
    assert len(calls) == 2


# ---------------------------------------------------------------- exit alerts

def _safe_trade(monkeypatch, **header):
    trade = _public(monkeypatch, _header(**header), _safe_rows())
    return trade


def test_vix_declining_three_days_fires_exit_alert(monkeypatch):
    trade = _safe_trade(monkeypatch)
    series = safe.vix_series(14.6, CLOSES, session_started=True)
    alerts = safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 18, 11, 0)))
    assert [a["code"] for a in alerts] == ["VIX_DECLINING"]
    assert alerts[0]["message"].startswith(
        "Exit Safe Calendar-NIFTY #123: India VIX declining 3 days (15.8 → 15.1 → 14.6)."
    )


def test_day_before_weekly_expiry_fires_exit_alert(monkeypatch):
    trade = _safe_trade(monkeypatch)
    flat = safe.vix_series(15.5, CLOSES, session_started=True)
    alerts = safe.exit_alerts(trade, flat, MON_21_DEC)
    assert [a["code"] for a in alerts] == ["DAY_BEFORE_WEEKLY"]
    assert alerts[0]["message"] == (
        "Exit Safe Calendar-NIFTY #123: last trading day before the weekly expiry 22-Dec-26 of the sell legs."
    )
    # Friday is not the day before a Tuesday expiry.
    assert safe.exit_alerts(trade, flat, IST.localize(datetime(2026, 12, 18, 11, 0))) == []
    # Expiry day itself does not fire.
    assert safe.exit_alerts(trade, flat, IST.localize(datetime(2026, 12, 22, 11, 0))) == []


def test_day_before_alert_uses_the_stored_sell_leg_weekly(monkeypatch):
    rows = [
        _row(1, "BUY", "PE", 26000, date(2027, 2, 23), lot=260),
        _row(2, "BUY", "CE", 26000, date(2027, 2, 23)),
        _row(3, "SELL", "PE", 25900, date(2027, 1, 5)),
        _row(4, "SELL", "PE", 26200, date(2027, 1, 5)),
        _row(5, "SELL", "PE", 25600, date(2027, 1, 5)),
    ]
    trade = _public(monkeypatch, _header(expiry_date=date(2027, 1, 5)), rows, today=date(2027, 1, 4))
    assert trade["safe_calendar"]["expiry_text"] == "23-Feb-27 / 05-Jan-27"
    flat = safe.vix_series(15.5, CLOSES, session_started=True)
    alerts = safe.exit_alerts(trade, flat, IST.localize(datetime(2027, 1, 4, 11, 0)))
    assert [a["code"] for a in alerts] == ["DAY_BEFORE_WEEKLY"]
    assert "05-Jan-27" in alerts[0]["message"]
    # The nearest upcoming weekly on the open day is not the alert date.
    assert safe.exit_alerts(trade, flat, IST.localize(datetime(2026, 12, 28, 11, 0))) == []


def test_day_before_weekly_respects_nse_holidays(monkeypatch):
    monkeypatch.setattr(safe, "nse_holidays", lambda year: frozenset({date(2026, 12, 21)}))
    trade = _safe_trade(monkeypatch)
    flat = safe.vix_series(15.5, CLOSES, session_started=True)
    friday = IST.localize(datetime(2026, 12, 18, 11, 0))
    assert [a["code"] for a in safe.exit_alerts(trade, flat, friday)] == ["DAY_BEFORE_WEEKLY"]


def test_exit_alerts_only_for_active_trades_in_market_hours(monkeypatch):
    trade = _safe_trade(monkeypatch)
    series = safe.vix_series(14.6, CLOSES, session_started=True)
    assert safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 21, 8, 30))) == []
    assert safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 21, 16, 0))) == []
    closed = _safe_trade(monkeypatch, status="CLOSED")
    assert safe.exit_alerts(closed, series, MON_21_DEC) == []


def test_exit_alert_keys_dedupe_per_trade_condition_and_day(monkeypatch):
    trade = _safe_trade(monkeypatch)
    series = safe.vix_series(14.6, CLOSES, session_started=True)
    morning = safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 21, 10, 0)))
    later = safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 21, 14, 0)))
    assert [a["key"] for a in morning] == [a["key"] for a in later]
    assert {a["key"] for a in morning} == {
        f"{TRADE_ID}:VIX_DECLINING:2026-12-21",
        f"{TRADE_ID}:DAY_BEFORE_WEEKLY:2026-12-21",
    }
    next_day = safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 22, 10, 0)))
    assert {a["key"] for a in next_day} == {f"{TRADE_ID}:VIX_DECLINING:2026-12-22"}


def test_annotate_adds_vix_and_alerts_and_hides_green_zone_alert(monkeypatch):
    monkeypatch.setattr(safe, "vix_closes_before", lambda today, fetch=None: list(CLOSES))
    trade = _safe_trade(monkeypatch)
    trade.update(green_zone_ce=25000, green_zone_pe=24000)
    plain = _public(monkeypatch, _header(strategy_tag=None, trade_id="eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"), _safe_rows())
    plain.update(green_zone_ce=25000, green_zone_pe=24000)
    trades = [trade, plain]
    now = IST.localize(datetime(2026, 12, 18, 11, 0))
    mlo.annotate_adjustment_alerts(trades, {"NIFTY": 25868, "INDIA_VIX": 14.6}, now=now, persist=False)
    assert trade["adjustment_alert"] is False
    assert trade["safe_calendar"]["vix"]["text"] == "VIX 16.4 → 15.8 → 14.6 (today)"
    young = _safe_trade(monkeypatch, entry_date=date(2026, 12, 18), trade_id="ffffffff-ffff-ffff-ffff-ffffffffffff")
    mlo.annotate_adjustment_alerts([young], {"NIFTY": 25868, "INDIA_VIX": 14.6}, now=now, persist=False)
    assert [p["value"] for p in young["safe_calendar"]["vix"]["points"]] == [14.6]
    assert young["safe_exit_alert"] is False
    assert trade["safe_exit_alert"] is True
    assert "India VIX declining 3 days" in trade["safe_exit_message"]
    # Plain Calendar keeps its green-zone alert and gets no Safe Calendar fields.
    assert plain["adjustment_alert"] is True
    assert "safe_calendar" not in plain and "safe_exit_alert" not in plain


def test_annotate_requests_vix_in_the_spot_batch_only_for_safe_trades(monkeypatch):
    asked = []
    monkeypatch.setattr(mlo, "underlying_spot_ltps", lambda names: asked.append(list(names)) or {})
    trade = _safe_trade(monkeypatch)
    mlo.annotate_adjustment_alerts([trade], now=MON_21_DEC, persist=False)
    assert asked == [["NIFTY", "INDIA_VIX"]]
    asked.clear()
    plain = _public(monkeypatch, _header(strategy_tag=None), _safe_rows())
    mlo.annotate_adjustment_alerts([plain], now=MON_21_DEC, persist=False)
    assert asked == [["NIFTY"]]


def test_ticker_carries_the_safe_exit_alert(monkeypatch):
    from backend.services import ticker_live

    trade = _safe_trade(monkeypatch)
    trade["total_pnl"] = 1000.0

    def fake_annotate(trades):
        for t in trades:
            t["safe_exit_alert"] = True
            t["safe_exit_message"] = "Exit Safe Calendar-NIFTY #123: test"
        return trades

    monkeypatch.setattr(mlo, "list_active", lambda: [trade])
    monkeypatch.setattr(mlo, "annotate_adjustment_alerts", fake_annotate)
    rows = ticker_live._multi_leg_trades()
    assert rows[0]["alerts"] == [{"text": "Exit Safe Calendar-NIFTY #123: test", "sound": "adjustment_exit"}]


def test_router_exposes_preview_and_create():
    from backend.routers.multi_leg_options import router

    paths = {(route.path, tuple(sorted(route.methods))) for route in router.routes}
    assert ("/multi-leg-options/safe-calendar/preview", ("GET",)) in paths
    assert ("/multi-leg-options/safe-calendar", ("POST",)) in paths
    assert ("/multi-leg-options/trades/calendar-log", ("GET",)) in paths


def test_schema_adds_strategy_tag_column():
    statements = []

    class _Conn:
        def execute(self, stmt, params=None):
            statements.append(str(stmt))

            class _R:
                def mappings(self):
                    return self

                def all(self):
                    return []

            return _R()

    mlo._ensure_trade_numbers(_Conn())
    assert any("ADD COLUMN IF NOT EXISTS strategy_tag TEXT" in s for s in statements)
    assert any("ADD COLUMN IF NOT EXISTS is_paper BOOLEAN NOT NULL DEFAULT FALSE" in s for s in statements)


def test_existing_trades_stay_live_when_is_paper_is_absent(monkeypatch):
    trade = _public(monkeypatch, _header(), _safe_rows())
    assert trade["is_paper"] is False
    live = _public(monkeypatch, _header(is_paper=False), _safe_rows())
    assert live["is_paper"] is False
    paper = _public(monkeypatch, _header(is_paper=True), _safe_rows())
    assert paper["is_paper"] is True


def test_manual_create_cannot_flag_a_non_safe_trade_as_paper(monkeypatch):
    db = _bind_db(monkeypatch)
    monkeypatch.setattr(mlo, "resolve_option_contract", lambda *a: {"lot_size": 65, "instrument_key": "NSE_FO|1"})
    mlo.create_trade({
        "trade_type": "CALENDAR",
        "instrument": "NIFTY",
        "spot_price_entry": 26000,
        "is_paper": True,
        "legs": [
            {"qualifier": "MAIN", "side": "BUY", "option_type": "CE", "strike_price": 26000,
             "entry_price": 100, "entry_time": "2026-12-21T11:00:00+05:30", "leg_expiry_date": "2027-01-25"},
            {"qualifier": "MAIN", "side": "SELL", "option_type": "CE", "strike_price": 26000,
             "entry_price": 80, "entry_time": "2026-12-21T11:00:00+05:30", "leg_expiry_date": "2026-12-29"},
        ],
    })
    header = _params(db, "INSERT INTO multi_leg_trades")[0]
    assert header["is_paper"] is False


def test_paper_exit_pnl_uses_the_same_formula(monkeypatch):
    rows = _safe_rows()
    rows[0].update(exit_price=110.0, exit_time=IST.localize(datetime(2026, 12, 22, 15, 0)))
    rows[2].update(exit_price=80.0, exit_time=IST.localize(datetime(2026, 12, 22, 15, 0)))
    trade = _public(monkeypatch, _header(is_paper=True), rows)
    assert trade["is_paper"] is True
    # Long put: (110 - 100) × 260. Short put: (100 - 80) × 65. Open legs stay at entry, so 0.
    assert trade["legs"][0]["leg_pnl"] == 2600
    assert trade["legs"][2]["leg_pnl"] == 1300
    assert trade["total_pnl"] == 3900


def test_pnl_split_keeps_paper_out_of_the_live_total():
    split = mlo.pnl_split([
        {"is_paper": False, "total_pnl": 100},
        {"is_paper": True, "total_pnl": -40},
        {"is_paper": False, "total_pnl": 25},
    ])
    assert split == {"live_pnl": 125.0, "paper_pnl": -40.0, "live_count": 2, "paper_count": 1}


def test_paper_exit_alerts_carry_paper(monkeypatch):
    trade = _safe_trade(monkeypatch, is_paper=True)
    series = safe.vix_series(14.6, CLOSES, session_started=True)
    alerts = safe.exit_alerts(trade, series, IST.localize(datetime(2026, 12, 18, 11, 0)))
    assert alerts[0]["message"].startswith("Exit PAPER Safe Calendar-NIFTY #123:")
    flat = safe.vix_series(15.5, CLOSES, session_started=True)
    weekly = safe.exit_alerts(trade, flat, MON_21_DEC)
    assert weekly[0]["message"].startswith("Exit PAPER Safe Calendar-NIFTY #123:")


def test_ticker_labels_a_paper_trade(monkeypatch):
    from backend.services import ticker_live

    trade = _safe_trade(monkeypatch, is_paper=True)
    trade["total_pnl"] = 500.0
    monkeypatch.setattr(mlo, "list_active", lambda: [trade])
    monkeypatch.setattr(mlo, "annotate_adjustment_alerts", lambda trades: trades)
    rows = ticker_live._multi_leg_trades()
    assert rows[0]["label"] == "PAPER"
    assert str(rows[0].get("symbol") or rows[0].get("sym") or "").startswith("PAPER")


def test_report_paper_filter(monkeypatch):
    seen = {}

    def capture(where, params=None):
        seen["where"] = where
        return []

    monkeypatch.setattr(mlo, "_query_trades", capture)
    mlo.list_report(paper="PAPER")
    assert "COALESCE(t.is_paper, FALSE) = TRUE" in seen["where"]
    mlo.list_report(paper="LIVE")
    assert "COALESCE(t.is_paper, FALSE) = FALSE" in seen["where"]
    mlo.list_report()
    assert "is_paper" not in seen["where"]


def test_broker_sync_ignores_paper_trades():
    from backend.services.multi_leg_upstox_sync import _load_existing

    sqls = []

    class _Rows:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return []

        def mappings(self):
            return self

        def all(self):
            return []

    class _DB:
        def execute(self, stmt, params=None):
            sqls.append(" ".join(str(stmt).split()))
            return _Rows([])

    _load_existing(_DB())
    trade_sql = [s for s in sqls if "FROM multi_leg_trades" in s]
    assert trade_sql
    assert all("COALESCE" in s and "is_paper" in s and "FALSE" in s for s in trade_sql)


def test_assign_orphan_rejects_a_paper_trade(monkeypatch):
    from backend.services.multi_leg_upstox_sync import assign_orphan

    class Result:
        rowcount = 1

        def mappings(self):
            return self

        def first(self):
            return {"is_paper": True}

    class DB:
        def execute(self, stmt, params=None):
            return Result()

        def commit(self):
            return None

        def rollback(self):
            return None

        def close(self):
            return None

    monkeypatch.setattr("backend.services.multi_leg_upstox_sync.ensure_multi_leg_tables", lambda: None)
    monkeypatch.setattr("backend.services.multi_leg_upstox_sync.SessionLocal", lambda: DB())
    with pytest.raises(MultiLegValidationError, match="paper trade"):
        assign_orphan(
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
        )


# ---------------------------------------------------------- auto exit / log

def _quote_key(instrument, strike, right, exp, stored=None):
    return f"{int(float(strike))}:{right}:{str(exp)[:10]}"


def test_weekly_square_off_starts_at_315_on_the_day_before_expiry(monkeypatch):
    trade = _safe_trade(monkeypatch)
    assert safe.weekly_exit_day(trade) == date(2026, 12, 21)
    assert safe.weekly_square_off_due(trade, IST.localize(datetime(2026, 12, 21, 15, 14))) is False
    assert safe.weekly_square_off_due(trade, IST.localize(datetime(2026, 12, 21, 15, 15))) is True
    assert safe.weekly_square_off_due(trade, IST.localize(datetime(2026, 12, 18, 15, 15))) is False
    assert safe.weekly_square_off_due(trade, IST.localize(datetime(2026, 12, 22, 10, 0))) is True
    closed = _safe_trade(monkeypatch, status="CLOSED")
    assert safe.weekly_square_off_due(closed, IST.localize(datetime(2026, 12, 21, 15, 15))) is False


def test_pnl_square_off_requires_more_than_10000():
    assert safe.pnl_square_off_due(10000) is False
    assert safe.pnl_square_off_due(10000.01) is True
    assert safe.pnl_square_off_due(9999) is False
    assert safe.pnl_square_off_due(None) is False


def test_square_off_writes_broker_ltp_as_each_exit_price(monkeypatch):
    trade = _safe_trade(monkeypatch)
    trade["is_paper"] = True
    closed_body = {}

    def fake_close(trade_id, body):
        closed_body["id"] = trade_id
        closed_body["legs"] = body["legs"]
        out = dict(trade)
        out["status"] = "CLOSED"
        out["legs"] = body["legs"]
        return out

    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: trade)
    monkeypatch.setattr(mlo, "quote_instrument_key", _quote_key)
    monkeypatch.setattr(mlo, "_fetch_ltps", lambda keys: {k: 88.5 for k in keys})
    monkeypatch.setattr(mlo, "close_trade", fake_close)
    out = safe.square_off_safe_calendar(TRADE_ID, reason="3:15 PM before weekly expiry", now=MON_21_DEC)
    assert out["closed"] is True
    assert closed_body["id"] == TRADE_ID
    assert len(closed_body["legs"]) == 5
    assert all(leg["exit_price"] == 88.5 for leg in closed_body["legs"])
    assert all(leg["exit_time"] for leg in closed_body["legs"])


def test_square_off_waits_when_a_broker_ltp_is_missing(monkeypatch):
    trade = _safe_trade(monkeypatch)
    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: trade)
    monkeypatch.setattr(mlo, "quote_instrument_key", _quote_key)
    monkeypatch.setattr(mlo, "_fetch_ltps", lambda keys: {k: (None if i == 0 else 90.0) for i, k in enumerate(keys)})
    monkeypatch.setattr(mlo, "close_trade", lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not close")))
    out = safe.square_off_safe_calendar(TRADE_ID, reason="P&L above 10,000", now=MON_21_DEC)
    assert out["closed"] is False
    assert "No LTP" in out["message"]


def test_monitor_squares_off_when_marked_pnl_exceeds_10000(monkeypatch):
    trade = _safe_trade(monkeypatch, is_paper=True)
    closed = []

    def fake_ltps(keys):
        out = {}
        for key in keys:
            out[key] = 150.0 if key.startswith("26000:PE:") else 100.0
        return out

    monkeypatch.setattr(mlo, "list_active", lambda: [trade])
    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: trade)
    monkeypatch.setattr(mlo, "quote_instrument_key", _quote_key)
    monkeypatch.setattr(mlo, "_fetch_ltps", fake_ltps)
    monkeypatch.setattr(mlo, "close_trade", lambda trade_id, body: closed.append(body) or {**trade, "status": "CLOSED", "trade_no": 123, "is_paper": True})
    # Long PE 4 lots: (150-100) × 260 = 13,000.
    assert safe.marked_trade_pnl(trade, fake_ltps([_quote_key("NIFTY", leg["strike_price"], leg["option_type"], leg["leg_expiry_date"]) for leg in trade["legs"]])) == 13000
    out = safe.monitor_safe_calendar_exits(MON_21_DEC)
    assert out["closed"] == 1
    assert closed and all(leg["exit_price"] is not None for leg in closed[0]["legs"])


def test_monitor_does_not_exit_on_pnl_of_exactly_10000(monkeypatch):
    trade = _safe_trade(monkeypatch)
    monkeypatch.setattr(mlo, "list_active", lambda: [trade])
    monkeypatch.setattr(mlo, "quote_instrument_key", _quote_key)

    def fake_ltps(keys):
        # (138.4615... - 100) × 260 ≈ 10,000. Use a mark that lands on 10,000.
        return {k: (100 + 10000 / 260) if k.startswith("26000:PE:") else 100.0 for k in keys}

    monkeypatch.setattr(mlo, "_fetch_ltps", fake_ltps)
    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: (_ for _ in ()).throw(AssertionError("no square-off")))
    out = safe.monitor_safe_calendar_exits(IST.localize(datetime(2026, 12, 18, 11, 0)))
    assert out["closed"] == 0


def test_scheduled_entry_picks_the_premium_closer_to_1000(monkeypatch):
    _market(monkeypatch)
    decision = safe.pick_scheduled_month_choice(WED_23_DEC)
    assert decision["ok"] is True
    # Next month 870, late month 1010. Late month is closer to 1,000.
    assert decision["month_choice"] == safe.MONTH_CHOICE_LATE
    assert decision["plan"]["premium"]["value"] == 1010


def test_scheduled_entry_uses_the_month_inside_the_premium_band(monkeypatch):
    _market(monkeypatch, prices={
        (26000, "PE", date(2027, 2, 23)): 700.0,
        (26000, "CE", date(2027, 2, 23)): 584.0,
    })
    decision = safe.pick_scheduled_month_choice(WED_23_DEC)
    assert decision["ok"] is True
    assert decision["month_choice"] == safe.MONTH_CHOICE_NEXT
    assert decision["plan"]["premium"]["value"] == 870


def test_scheduled_entry_skips_when_neither_month_is_in_band(monkeypatch):
    _market(monkeypatch, prices={
        (26000, "PE", date(2027, 1, 25)): 300.0,
        (26000, "CE", date(2027, 1, 25)): 250.0,
        (26000, "PE", date(2027, 2, 23)): 700.0,
        (26000, "CE", date(2027, 2, 23)): 584.0,
    })
    decision = safe.pick_scheduled_month_choice(WED_23_DEC)
    assert decision["ok"] is False
    assert decision["retry"] is False


def test_scheduled_paper_entry_creates_once_per_day(monkeypatch):
    _market(monkeypatch)
    safe._ENTRY_DECIDED["day"] = None
    created = []
    monkeypatch.setattr(safe, "paper_safe_calendar_created_on", lambda day: bool(created))

    def fake_create(signature, now, cfg=None, month_choice=None):
        created.append(month_choice)
        return {"ok": True, "created": True, "message": "created", "preview": {}}

    monkeypatch.setattr(safe, "create_safe_calendar", fake_create)
    first = safe.run_scheduled_paper_entry(IST.localize(datetime(2026, 12, 18, 10, 10)))
    second = safe.run_scheduled_paper_entry(IST.localize(datetime(2026, 12, 18, 10, 12)))
    assert first["created"] is True
    assert created == [safe.MONTH_CHOICE_NEXT]
    assert second["created"] is False
    assert "already recorded" in second["message"]


def test_new_year_special_timing_is_a_trading_day(monkeypatch):
    monkeypatch.setattr(safe, "nse_holidays", lambda year: frozenset({date(2027, 1, 26)}))
    assert safe.is_trading_day(date(2027, 1, 1)) is True
    assert safe.is_trading_day(date(2027, 1, 26)) is False


def test_calendar_log_query_keeps_closed_safe_calendars(monkeypatch):
    seen = {}

    def capture(where, params=None):
        seen["where"] = where
        seen["params"] = params
        return []

    monkeypatch.setattr(mlo, "_query_trades", capture)
    assert safe.list_safe_calendar_log() == []
    assert "CLOSED" in seen["where"]
    assert seen["params"]["tag"] == "SAFE_CALENDAR"
