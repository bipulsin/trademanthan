"""Calendar trades: legs on several expiries, adjustments, keys, P&L, near-leg expiry, sync, payoff."""
from datetime import date, datetime

import pytest

from backend.services import multi_leg_options as mlo
from backend.services.multi_leg_options import (
    IST,
    MultiLegValidationError,
    annotate_adjustment_alerts,
    assert_min_legs,
    calendar_expiry_summary,
    compact_trade_type,
    default_leg_slots,
    quote_instrument_key,
)
from backend.services.multi_leg_payoff import payoff_summary
from backend.services.multi_leg_upstox_sync import _load_existing, build_contract_index, build_sync_plan

TODAY = date(2026, 12, 23)
NEAR = date(2027, 1, 25)
FAR = date(2027, 2, 23)
THIRD = date(2027, 3, 30)
TRADE_ID = "cccccccc-cccc-cccc-cccc-cccccccccccc"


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
            return _Fetch((None,))
        return _Fetch(None)

    def commit(self):
        return None

    def rollback(self):
        return None

    def close(self):
        return None


def _leg(right, expiry, *, side="SELL", qualifier="MAIN", strike=26000, entry=100.0, **extra):
    leg = {
        "qualifier": qualifier,
        "side": side,
        "option_type": right,
        "strike_price": strike,
        "entry_price": entry,
        "entry_time": "2026-12-22T09:20:00+05:30",
        "leg_expiry_date": expiry.isoformat(),
    }
    leg.update(extra)
    return leg


def _calendar_body(legs=None, **extra):
    body = {
        "trade_type": "CALENDAR",
        "instrument": "NIFTY",
        "spot_price_entry": 26000,
        "entry_date": "2026-12-22",
        "expiry_date": FAR.isoformat(),
        "legs": legs if legs is not None else [
            _leg("CE", NEAR, side="SELL", entry=120),
            _leg("CE", FAR, side="BUY", entry=260),
        ],
    }
    body.update(extra)
    return body


def _bind(monkeypatch, db, stored=None):
    resolved_with = []

    def fake_resolve(instrument, strike, option_type, expiry):
        resolved_with.append(expiry)
        return {"lot_size": 65, "instrument_key": f"NSE_FO|{expiry.isoformat()}|{option_type}"}

    monkeypatch.setattr(mlo, "ensure_multi_leg_tables", lambda: None)
    monkeypatch.setattr(mlo, "SessionLocal", lambda: db)
    monkeypatch.setattr(mlo, "resolve_option_contract", fake_resolve)
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: TODAY)
    monkeypatch.setattr(mlo, "get_trade", lambda trade_id: stored if stored is not None else {"id": trade_id})
    monkeypatch.setattr("backend.services.multi_leg_ws_ltp.sync_subscriptions", lambda **kwargs: None)
    return resolved_with


def _params(db, marker):
    return [params for sql, params in db.statements if marker in sql]


def test_calendar_is_a_trade_type_with_two_main_legs():
    assert "CALENDAR" in mlo.TRADE_TYPES
    assert mlo.is_multi_expiry_type("calendar")
    assert not mlo.is_multi_expiry_type("STRADDLE")
    assert_min_legs("CALENDAR", 2)
    assert_min_legs("CALENDAR", 5)
    with pytest.raises(MultiLegValidationError, match="at least 2"):
        assert_min_legs("CALENDAR", 1)
    assert [slot["qualifier"] for slot in default_leg_slots("CALENDAR")] == ["MAIN", "MAIN"]
    assert compact_trade_type("CALENDAR") == "Calendar"


def test_create_calendar_keeps_each_leg_expiry_and_header_is_nearest(monkeypatch):
    db = _RecordingDB()
    resolved_with = _bind(monkeypatch, db)
    mlo.create_trade(_calendar_body())
    header = _params(db, "INSERT INTO multi_leg_trades")[0]
    assert header["trade_type"] == "CALENDAR"
    # The form's default expiry was FAR; the stored header follows the nearest open leg.
    assert header["expiry_date"] == NEAR
    legs = _params(db, "INSERT INTO multi_leg_trade_legs")
    assert [leg["leg_expiry_date"] for leg in legs] == [NEAR, FAR]
    # Contract lookup ran once per leg with that leg's own expiry.
    assert resolved_with == [NEAR, FAR]
    assert legs[0]["instrument_key"] != legs[1]["instrument_key"]


def test_calendar_adjustment_on_a_third_expiry(monkeypatch):
    near = _leg("CE", NEAR, side="SELL", entry=120, id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", lot_size=65)
    far = _leg("CE", FAR, side="BUY", entry=260, id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", lot_size=65)
    stored = _calendar_body(legs=[near, far])
    stored.update({"id": TRADE_ID, "status": "ACTIVE", "expiry_date": NEAR.isoformat()})
    db = _RecordingDB()
    resolved_with = _bind(monkeypatch, db, stored)
    adj = _leg("PE", THIRD, side="SELL", qualifier="ADJ", strike=25500, entry=300)
    mlo.update_trade(TRADE_ID, _calendar_body(legs=[near, far, adj], expiry_date=NEAR.isoformat()))
    update = _params(db, "UPDATE multi_leg_trades SET")[0]
    assert update["trade_type"] == "CALENDAR"
    assert update["status"] == "ACTIVE"
    assert update["expiry_date"] == NEAR
    legs = _params(db, "INSERT INTO multi_leg_trade_legs")
    assert [leg["leg_expiry_date"] for leg in legs] == [NEAR, FAR, THIRD]
    assert [leg["qualifier"] for leg in legs] == ["MAIN", "MAIN", "ADJ"]
    assert resolved_with == [NEAR, FAR, THIRD]


def test_single_expiry_types_keep_the_submitted_header_expiry(monkeypatch):
    db = _RecordingDB()
    _bind(monkeypatch, db)
    body = _calendar_body(trade_type="STRADDLE", legs=[
        _leg("CE", NEAR),
        _leg("PE", FAR),
    ])
    mlo.create_trade(body)
    header = _params(db, "INSERT INTO multi_leg_trades")[0]
    assert header["trade_type"] == "STRADDLE"
    assert header["expiry_date"] == FAR


def _master_rows():
    def ms(day):
        return int(IST.localize(datetime(day.year, day.month, day.day)).timestamp() * 1000)

    rows = []
    for exp, base in ((NEAR, 60000), (FAR, 70000)):
        for i, right in enumerate(("CE", "PE")):
            rows.append({
                "instrument_type": right,
                "strike_price": 26000,
                "expiry": ms(exp),
                "instrument_key": f"NSE_FO|{base + i}",
                "lot_size": 65,
                "segment": "NSE_FO",
                "weekly": False,
            })
    return rows


def test_quote_key_resolves_from_each_leg_expiry_including_holiday_shift(monkeypatch):
    monkeypatch.setattr(mlo, "_rows_for_instrument", lambda _sym: _master_rows())
    # 26 Jan 2027 (Republic Day) snaps to the listed 25 Jan contract.
    near_key = quote_instrument_key("NIFTY", 26000, "CE", date(2027, 1, 26), "NSE_FO|NIFTY27JAN26000CE")
    far_key = quote_instrument_key("NIFTY", 26000, "CE", FAR, "NSE_FO|NIFTY27FEB26000CE")
    assert near_key == "NSE_FO|60000"
    assert far_key == "NSE_FO|70000"
    # A stored numeric token is kept as-is.
    assert quote_instrument_key("NIFTY", 26000, "CE", FAR, "NSE_FO|70000") == "NSE_FO|70000"


def _header(**extra):
    row = {
        "trade_id": TRADE_ID,
        "trade_type": "CALENDAR",
        "instrument": "NIFTY",
        "spot_price_entry": 26000,
        "entry_date": date(2026, 12, 22),
        "expiry_date": NEAR,
        "status": "ACTIVE",
        "trade_no": 7,
    }
    row.update(extra)
    return row


def _row(leg_id, right, expiry, side, entry, ltp, **extra):
    row = {
        "leg_id": leg_id,
        "qualifier": "MAIN",
        "side": side,
        "option_type": right,
        "strike_price": 26000,
        "leg_expiry_date": expiry,
        "entry_price": entry,
        "entry_time": IST.localize(datetime(2026, 12, 22, 9, 20)),
        "exit_price": None,
        "exit_time": None,
        "ltp": ltp,
        "lot_size": 65,
    }
    row.update(extra)
    return row


def _public(monkeypatch, header, rows, today):
    monkeypatch.setattr(mlo, "ist_today", lambda now=None: today)
    monkeypatch.setattr(mlo, "dte_days", lambda expiry, as_of=None: (
        None if mlo._parse_date(expiry) is None else (mlo._parse_date(expiry) - (as_of or today)).days
    ))
    monkeypatch.setattr(mlo, "_resolve_contract_lot_for_legs", lambda instrument, legs: 65)
    return mlo._public_trade(header, rows)


def test_pnl_sums_across_expiries_and_header_shows_all_expiries(monkeypatch):
    rows = [
        _row("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "CE", NEAR, "SELL", 120, 100),
        _row("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "CE", FAR, "BUY", 260, 270),
    ]
    trade = _public(monkeypatch, _header(), rows, TODAY)
    pnls = [leg["leg_pnl"] for leg in trade["legs"]]
    # Short near: (120 - 100) × 65 = 1300. Long far: (270 - 260) × 65 = 650.
    assert pnls == [1300, 650]
    assert trade["total_pnl"] == 1950
    assert trade["expiries"] == [NEAR.isoformat(), FAR.isoformat()]
    assert trade["expiry_date"] == NEAR.isoformat()
    assert trade["dte"] == (NEAR - TODAY).days
    assert [leg["dte"] for leg in trade["legs"]] == [(NEAR - TODAY).days, (FAR - TODAY).days]
    assert trade["expired_open_legs"] == 0


def test_expired_near_leg_stays_open_and_header_rolls_to_far(monkeypatch):
    after_near = date(2027, 1, 27)
    rows = [
        _row("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "CE", NEAR, "SELL", 120, 5),
        _row("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "CE", FAR, "BUY", 260, 300),
    ]
    trade = _public(monkeypatch, _header(), rows, after_near)
    assert trade["status"] == "ACTIVE"
    assert [leg["expired"] for leg in trade["legs"]] == [True, False]
    assert trade["expired_open_legs"] == 1
    assert trade["expiry_date"] == FAR.isoformat()
    assert trade["dte"] == (FAR - after_near).days
    # The expired leg still counts on its last LTP until its exit is recorded.
    assert trade["total_pnl"] == (120 - 5) * 65 + (300 - 260) * 65

    rows[0]["exit_price"] = 4
    rows[0]["exit_time"] = IST.localize(datetime(2027, 1, 25, 15, 30))
    settled = _public(monkeypatch, _header(), rows, after_near)
    assert [leg["expired"] for leg in settled["legs"]] == [False, False]
    assert settled["open_expiries"] == [FAR.isoformat()]
    assert settled["expired_open_legs"] == 0
    assert settled["total_pnl"] == (120 - 4) * 65 + (300 - 260) * 65
    # Close still needs every leg exited; the far leg is open.
    assert mlo.close_block_reason(settled["legs"])


def test_existing_types_keep_their_shape(monkeypatch):
    rows = [
        _row("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "CE", NEAR, "SELL", 120, 100),
        _row("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "PE", NEAR, "SELL", 110, 90),
    ]
    trade = _public(monkeypatch, _header(trade_type="STRADDLE", expiry_date=FAR), rows, TODAY)
    assert "expiries" not in trade
    assert trade["expiry_date"] == FAR.isoformat()
    assert trade["total_pnl"] == (120 - 100) * 65 + (110 - 90) * 65


def test_calendar_expiry_summary_edges():
    legs = [
        {"leg_expiry_date": NEAR.isoformat()},
        {"leg_expiry_date": FAR.isoformat()},
        {"leg_expiry_date": FAR.isoformat(), "exit_price": 10, "exit_time": "2027-01-02T10:00:00+05:30"},
    ]
    summary = calendar_expiry_summary(legs, today=TODAY)
    assert summary["expiries"] == [NEAR, FAR]
    assert summary["nearest_expiry"] == NEAR
    everything_expired = calendar_expiry_summary(legs, today=date(2027, 3, 1))
    assert everything_expired["nearest_expiry"] == FAR
    assert everything_expired["expired_open_legs"] == 2
    assert calendar_expiry_summary([], today=TODAY, fallback=FAR)["nearest_expiry"] == FAR


def test_calendar_skips_exit_adjustment_alert_but_straddle_still_fires():
    legs = [
        {"id": "1", "qualifier": "MAIN", "option_type": "PE", "strike_price": 26000, "side": "SELL"},
        {"id": "2", "qualifier": "MAIN", "option_type": "CE", "strike_price": 26000, "side": "SELL"},
        {"id": "3", "qualifier": "ADJ", "option_type": "CE", "strike_price": 26500, "side": "SELL"},
    ]
    now = IST.localize(datetime(2026, 12, 23, 11, 0))
    calendar = [{"id": TRADE_ID, "trade_type": "CALENDAR", "instrument": "NIFTY", "status": "ACTIVE", "legs": legs}]
    annotate_adjustment_alerts(calendar, {"NIFTY": 26400}, now=now, persist=False)
    assert calendar[0]["exit_adjustment_alert"] is False
    assert calendar[0]["ltp_ratio"] is None
    iron = [{"id": TRADE_ID, "trade_type": "IRON_FLY", "instrument": "NIFTY", "status": "ACTIVE", "legs": legs}]
    annotate_adjustment_alerts(iron, {"NIFTY": 26400}, now=now, persist=False)
    assert iron[0]["exit_adjustment_alert"] is True


def test_calendar_needs_spot_for_payoff():
    assert mlo._trade_needs_spot({"status": "ACTIVE", "trade_type": "CALENDAR", "instrument": "NIFTY", "legs": []})
    assert not mlo._trade_needs_spot({"status": "ACTIVE", "trade_type": "IRON_FLY", "instrument": "NIFTY", "legs": []})


class _Rows:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return list(self._rows)

    def mappings(self):
        return self

    def all(self):
        return list(self._rows)


class _SyncDB:
    def execute(self, stmt, params=None):
        sql = " ".join(str(stmt).split())
        if "upstox_order_id" in sql:
            return _Rows([("OID-OLD",)])
        if "trade_type = 'CALENDAR'" in sql:
            return _Rows([
                {"instrument": "NIFTY", "expiry_date": NEAR},
                {"instrument": "NIFTY", "expiry_date": FAR},
            ])
        if "FROM multi_leg_trades" in sql:
            return _Rows([{"instrument": "NIFTY", "expiry_date": NEAR}])
        raise AssertionError(sql)


def test_sync_fill_on_calendar_far_expiry_becomes_assignable_orphan():
    ids, keys = _load_existing(_SyncDB())
    assert ("NIFTY", NEAR) in keys
    assert ("NIFTY", FAR) in keys
    index = build_contract_index([
        {
            "instrument_key": "NSE_FO|70000",
            "underlying_symbol": "NIFTY",
            "instrument_type": "CE",
            "strike_price": 26000,
            "expiry": FAR,
            "lot_size": 65,
        }
    ])
    order = {
        "order_id": "OID-FAR",
        "instrument_token": "NSE_FO|70000",
        "transaction_type": "BUY",
        "average_price": 255,
        "filled_quantity": 65,
        "status": "complete",
        "order_timestamp": "2026-12-23 10:05:00",
        "trading_symbol": "NIFTY27FEB26000CE",
    }
    plan = build_sync_plan([order], index, existing_order_ids=ids, existing_trades=keys, today=TODAY)
    assert plan["creates"] == []
    assert plan["orphans"] == 1
    orphan = plan["orphan_legs"][0]
    assert orphan["expiry"] == FAR
    # Lot handling is unchanged: contract units stay on the leg.
    assert orphan["lot_size"] == 65


def test_trade_type_check_constraint_accepts_calendar():
    class Conn:
        def __init__(self):
            self.sql = []

        def execute(self, stmt, params=None):
            self.sql.append(str(stmt))
            return _Rows([])

    conn = Conn()
    mlo._ensure_upstox_sync_schema(conn)
    added = [s for s in conn.sql if "ADD CONSTRAINT multi_leg_trades_trade_type_check" in s]
    assert added and "'CALENDAR'" in added[0] and "'STRADDLE'" in added[0]
    assert "'CALENDAR'" in mlo._MIGRATION.read_text(encoding="utf-8")


def _calendar_payoff_legs(ltp_far=260.0):
    return [
        {"side": "SELL", "option_type": "CE", "strike_price": 26000, "entry_price": 120, "lot_size": 65,
         "leg_expiry_date": NEAR.isoformat(), "ltp": 120},
        {"side": "BUY", "option_type": "CE", "strike_price": 26000, "entry_price": 260, "lot_size": 65,
         "leg_expiry_date": FAR.isoformat(), "ltp": ltp_far},
    ]


def test_calendar_payoff_values_far_leg_at_near_expiry():
    summary = payoff_summary(_calendar_payoff_legs(), current_spot=26000, as_of=TODAY, multi_expiry=True)
    assert summary["horizon_expiry"] == NEAR.isoformat()
    assert summary["unavailable"] is None
    # Long calendar: capped both ways, best near the shared strike, losing at the wings.
    assert summary["max_profit_unlimited"] is False
    assert summary["max_loss_unlimited"] is False
    best = summary["spots"][summary["pnl"].index(max(summary["pnl"]))]
    assert abs(best - 26000) < 300
    assert summary["max_profit"] > 0
    assert summary["max_loss"] < 0
    assert len(summary["breakevens"]) == 2
    assert summary["net_credit"] == pytest.approx((120 - 260) * 65)


def test_calendar_payoff_unavailable_without_far_leg_ltp_or_spot():
    no_ltp = payoff_summary(_calendar_payoff_legs(ltp_far=None), current_spot=26000, as_of=TODAY, multi_expiry=True)
    assert no_ltp["unavailable"]
    assert no_ltp["spots"] == []
    assert no_ltp["max_profit"] is None and no_ltp["max_loss"] is None
    no_spot = payoff_summary(_calendar_payoff_legs(), current_spot=None, as_of=TODAY, multi_expiry=True)
    assert no_spot["unavailable"]


def test_payoff_without_multi_expiry_flag_is_unchanged():
    legs = _calendar_payoff_legs()
    plain = payoff_summary(legs, current_spot=26000, as_of=TODAY)
    stripped = payoff_summary(
        [{k: v for k, v in leg.items() if k not in ("leg_expiry_date", "ltp")} for leg in legs],
        current_spot=26000,
    )
    assert plain["horizon_expiry"] is None
    assert plain["pnl"] == stripped["pnl"]
    assert plain["max_profit"] == stripped["max_profit"]


def test_calendar_with_one_unexpired_expiry_uses_intrinsic_curve():
    # Near leg already expired (not yet exited): only one live expiry is left.
    legs = _calendar_payoff_legs()
    late = payoff_summary(legs, current_spot=26000, as_of=date(2027, 2, 1), multi_expiry=True)
    assert late["horizon_expiry"] is None
    assert late["unavailable"] is None
    assert late["spots"]
