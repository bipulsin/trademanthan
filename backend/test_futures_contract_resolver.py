"""Divergence / Daily Futures picks resolve to the current-month future (no DB, no HTTP)."""
from datetime import date, datetime

import pytest

import backend.services.daily_futures_service as dfs
import backend.services.futures_contract_resolver as fcr
from backend.services.premium_futures_divergence import MemoryDivergenceStore, divergence_workspace_picks

TODAY = date(2026, 12, 20)
NMDC_MASTER = {
    "stock": "NMDC",
    "cur_symbol": "NMDC FUT 29 DEC 26",
    "cur_key": "NSE_FO|59052",
    "next_symbol": "NMDC FUT 27 JAN 27",
    "next_key": "NSE_FO|70001",
}


def _ms(d):
    return int(fcr.IST.localize(datetime(d.year, d.month, d.day, 15, 30)).timestamp() * 1000)


@pytest.fixture(autouse=True)
def _isolated(monkeypatch):
    fcr.clear_cache()
    dfs._DF_LTP_MEMO.clear()
    monkeypatch.setattr(fcr, "_load_master_rows", lambda: {"NMDC": dict(NMDC_MASTER)})
    monkeypatch.setattr(fcr, "_instrument_futs", lambda _today: {})
    yield
    fcr.clear_cache()
    dfs._DF_LTP_MEMO.clear()


def test_contract_expiry_parses_upstox_fut_symbols():
    assert fcr.contract_expiry("NMDC FUT 23 NOV 26") == date(2026, 11, 23)
    assert fcr.contract_expiry("M&M FUT 27 JAN 2027") == date(2027, 1, 27)
    assert fcr.contract_expiry("NMDC") is None
    assert fcr.contract_expiry(None) is None


def test_expired_pick_key_resolves_to_current_contract():
    rows = [
        {"underlying": "NMDC", "future_symbol": "NMDC FUT 23 NOV 26", "instrument_key": "NSE_FO|61663"},
        {"underlying": "NMDC", "future_symbol": "NMDC FUT 29 DEC 26", "instrument_key": "NSE_FO|59052"},
    ]
    assert fcr.remap_expired_contracts(rows, today=TODAY) == 1
    assert rows[0]["instrument_key"] == "NSE_FO|59052"
    assert rows[0]["future_symbol"] == "NMDC FUT 29 DEC 26"
    assert rows[0]["original_instrument_key"] == "NSE_FO|61663"
    assert "original_instrument_key" not in rows[1]


def test_rollover_after_expiry_moves_to_next_month():
    assert fcr.resolve_current_future("nmdc", today=date(2026, 12, 29))["instrument_key"] == "NSE_FO|59052"
    cur = fcr.resolve_current_future("NMDC", today=date(2026, 12, 30))
    assert cur["instrument_key"] == "NSE_FO|70001"
    assert cur["fut_symbol"] == "NMDC FUT 27 JAN 27"


def test_holiday_shifted_expiry_uses_actual_contract_date():
    # Expiry moved a day earlier for a holiday: the symbol carries the real date.
    master = dict(NMDC_MASTER, cur_symbol="NMDC FUT 24 DEC 26", cur_key="NSE_FO|58000")
    assert fcr.choose_current_contract(master, None, date(2026, 12, 24))["instrument_key"] == "NSE_FO|58000"
    assert fcr.choose_current_contract(master, None, date(2026, 12, 25))["instrument_key"] == "NSE_FO|70001"


def test_instruments_master_fallback_when_master_contracts_expired():
    master = dict(NMDC_MASTER, next_symbol="NMDC FUT 30 DEC 26", next_key="NSE_FO|old")
    futs = [
        {"instrument_key": "NSE_FO|expired", "trading_symbol": "NMDC FUT 29 DEC 26", "expiry": _ms(date(2026, 12, 29))},
        {"instrument_key": "NSE_FO|feb", "trading_symbol": "NMDC FUT 24 FEB 27", "expiry": _ms(date(2027, 2, 24))},
        {"instrument_key": "NSE_FO|jan", "trading_symbol": "NMDC FUT 27 JAN 27", "expiry": _ms(date(2027, 1, 27))},
    ]
    assert fcr.choose_current_contract(master, None, date(2027, 1, 2)) is None
    picked = fcr.choose_current_contract(None, futs, date(2027, 1, 2))
    assert picked["instrument_key"] == "NSE_FO|jan"


def test_unknown_symbol_keeps_key_and_shows_stale():
    row = {
        "screening_id": None,
        "underlying": "NOSUCH",
        "future_symbol": "NOSUCH FUT 23 NOV 20",
        "instrument_key": "NSE_FO|gone",
        "ltp": 12.5,
        "ltp_as_of": "2020-11-20T15:29:00+05:30",
        "session_vwap": None,
    }
    assert fcr.resolve_current_future("NOSUCH", today=TODAY) is None

    class _Up:
        last_http_status = None

        def get_market_quote_snapshots_batch(self, keys, max_per_request=100, *, request_timeout=20, max_retries=2):
            self.keys = list(keys)
            return {}

    up = _Up()
    dfs._apply_live_ltps_to_picks_and_running([row], [], [], persist_screening=False, upstox=up)
    assert up.keys == ["NSE_FO|gone"]
    assert row["instrument_key"] == "NSE_FO|gone"
    assert row["ltp"] == 12.5 and row["ltp_stale"] is True


def test_live_quote_path_quotes_expired_pick_on_current_contract(monkeypatch):
    monkeypatch.setattr(
        fcr,
        "_load_master_rows",
        lambda: {"NMDC": dict(NMDC_MASTER, cur_symbol="NMDC FUT 29 DEC 60", next_symbol="NMDC FUT 26 JAN 61")},
    )
    pick = {
        "screening_id": 7,
        "underlying": "NMDC",
        "future_symbol": "NMDC FUT 23 NOV 20",
        "instrument_key": "NSE_FO|61663",
        "ltp": None,
        "ltp_as_of": None,
        "session_vwap": None,
    }
    running = {"screening_id": 8, "future_symbol": "NMDC FUT 23 NOV 20", "instrument_key": "NSE_FO|61663", "underlying": "NMDC"}

    class _Up:
        last_http_status = 200

        def get_market_quote_snapshots_batch(self, keys, max_per_request=100, *, request_timeout=20, max_retries=2):
            self.keys = sorted(keys)
            return {"NSE_FO|59052": {"last_price": 81.4, "ohlc": {"close": 81.4}}}

    up = _Up()
    persisted = []
    monkeypatch.setattr(dfs, "_persist_screening_ltps", lambda by_sid, _now: persisted.append(dict(by_sid)))
    dfs._apply_live_ltps_to_picks_and_running([pick], [running], [], persist_screening=True, upstox=up)
    assert up.keys == ["NSE_FO|59052", "NSE_FO|61663"]
    assert pick["instrument_key"] == "NSE_FO|59052" and pick["ltp"] == 81.4
    assert pick["future_symbol"] == "NMDC FUT 29 DEC 60"
    assert running["instrument_key"] == "NSE_FO|61663"
    assert persisted == []


def _waiting_pick(td, und, side, fut_symbol, ik):
    return {
        "trade_date": td,
        "underlying": und,
        "side": side,
        "fut_symbol": fut_symbol,
        "instrument_key": ik,
        "contracts": 1,
        "active": True,
        "enter_enabled": False,
        "ticker_eligible": True,
        "screening_id": None,
        "action": "BULL-DIV",
        "div_at": datetime(2026, 10, 12, 10, 0),
        "updated_at": datetime(2026, 10, 12, 10, 0),
    }


def test_carried_waiting_pick_is_rolled_to_current_contract_at_source():
    store = MemoryDivergenceStore()
    store.contract_resolver = lambda und: fcr.resolve_current_future(und, today=TODAY)
    old_day, session = date(2026, 10, 12), date(2026, 12, 21)
    store.save_pick(_waiting_pick(old_day, "NMDC", "bullish", "NMDC FUT 23 NOV 26", "NSE_FO|61663"))
    store.save_pick(_waiting_pick(old_day, "NOSUCH", "bearish", "NOSUCH FUT 23 NOV 26", "NSE_FO|gone"))
    store.save_pick(dict(_waiting_pick(old_day, "NMDC", "bearish", "NMDC FUT 23 NOV 26", "NSE_FO|61663"), enter_enabled=True))

    bull, bear = divergence_workspace_picks(store, session)

    assert [(r["underlying"], r["instrument_key"], r["future_symbol"]) for r in bull] == [
        ("NMDC", "NSE_FO|59052", "NMDC FUT 29 DEC 26")
    ]
    assert [(r["underlying"], r["instrument_key"]) for r in bear] == [("NOSUCH", "NSE_FO|gone")]
    stored = store.get_pick(session, "NMDC", "bullish")
    assert stored["instrument_key"] == "NSE_FO|59052" and stored["updated_at"] == datetime(2026, 10, 12, 10, 0)
    # GO-enabled pick stays on its own day with its traded contract.
    assert store.get_pick(old_day, "NMDC", "bearish")["instrument_key"] == "NSE_FO|61663"


def test_store_without_resolver_leaves_picks_untouched():
    store = MemoryDivergenceStore()
    store.save_pick(_waiting_pick(date(2026, 10, 12), "NMDC", "bullish", "NMDC FUT 23 NOV 26", "NSE_FO|61663"))
    bull, _bear = divergence_workspace_picks(store, date(2026, 12, 21))
    assert bull[0]["instrument_key"] == "NSE_FO|61663"
