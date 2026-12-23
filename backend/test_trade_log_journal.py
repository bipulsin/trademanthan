"""Parse journal paste for trade_log UI (no DB)."""
from backend.services.trade_log_journal import normalize_underlying, parse_journal_text


ITC_NOTE = """
Trade Log — SHORT ITC (266.20 → 266.60) — 14:25:13 to 15:14:47
Symbol: ITC FUT
Setup: Pullback #6 (momentum short)
EntryTime: 2026-08-19 14:25:13
EntryPrice: 266.20
ExitTime: 2026-08-19 15:14:47
ExitPrice: 266.60
Size: 1,725
exit_trigger_type=rule_compliant
Slippage: Market exit; target 266.40 but filled at 266.60 (0.20 pts)
"""


def test_normalize_underlying_strips_fut_and_expiry():
    assert normalize_underlying("ITC FUT 25 AUG 26") == "ITC"
    assert normalize_underlying("ITCQ2026") == "ITC"
    assert normalize_underlying("COFORGE") == "COFORGE"


def test_parse_itc_journal_prompt():
    p = parse_journal_text(ITC_NOTE)
    assert p["direction"] == "SHORT"
    assert "ITC" in p["symbol"]
    assert p["session_date"] == "2026-08-19"
    assert p["entry_time"].startswith("14:25")
    assert p["exit_time"].startswith("15:14")
    assert p["entry_price"] == 266.20
    assert p["exit_price"] == 266.60
    assert p["qty"] == 1725
    assert p["slippage_pts"] == 0.20
    assert p["exit_trigger_type"] == "rule_compliant"
    assert not any(str(w).startswith("missing:") for w in p["parse_warnings"])


def test_parse_long_arrow_line():
    p = parse_journal_text(
        "COFORGE LONG 1807.40 → 1820.00 entry 10:26:29 exit 10:48:16 on 2026-08-19 qty 475"
    )
    assert p["direction"] == "LONG"
    assert p["session_date"] == "2026-08-19"
    assert p["entry_price"] == 1807.40
    assert p["exit_price"] == 1820.00


PFC_NOTE = """
trade_date : 2026-08-20
symbol : PFCQ2026
contract_month : Aug 2026
side : SHORT
entry_time : 10:25:00
entry_price : 365.80
entry_candle_type : RED
entry_trigger_type : Rule 15 - EMA5 Pullback
entry_grade : A
pullback_number : 1
exit_time : 11:45:00
exit_price : 364.20
qty : 1300
"""


def test_parse_snake_case_key_value_journal():
    p = parse_journal_text(PFC_NOTE)
    assert p["session_date"] == "2026-08-20"
    assert p["symbol"] == "PFCQ2026"
    assert normalize_underlying(p["symbol"]) == "PFC"
    assert p["direction"] == "SHORT"
    assert p["entry_time"] == "10:25:00"
    assert p["entry_price"] == 365.80
    assert p["exit_time"] == "11:45:00"
    assert p["exit_price"] == 364.20
    assert p["qty"] == 1300
    assert not any(str(w).startswith("missing:") for w in p["parse_warnings"])


def test_parse_open_trade_does_not_require_exit():
    p = parse_journal_text(
        "trade_date : 2026-08-20\nsymbol : ITC\nside : LONG\nentry_time : 10:25:00\nentry_price : 400.5\n"
    )
    assert p["symbol"] == "ITC"
    assert p["entry_time"] == "10:25:00"
    assert p["entry_price"] == 400.5
    assert p["exit_time"] is None
    assert not any(str(w).startswith("missing:") for w in p["parse_warnings"])


AXIS_NOTE = """
Session Date: 20/08/2026
Symbol: AXISBANK
direction: LONG
Entry Price: 1254.30
Entry Time: 10:17:35 IST
Entry Logic: Chased above red bar (R2 pivot resistance)
Exit Price: 1253.70
Exit Time: 10:41:53 IST
Exit Trigger: Discretionary (resistance rejection)
Confidence Grade: C (below minimum-B gate)
"""


def test_parse_dd_mm_yyyy_session_date():
    p = parse_journal_text(AXIS_NOTE)
    assert p["session_date"] == "2026-08-20"
    assert p["symbol"] == "AXISBANK"
    assert p["direction"] == "LONG"
    assert p["entry_time"] == "10:17:35"
    assert p["entry_price"] == 1254.30
    assert p["exit_time"] == "10:41:53"
    assert p["exit_price"] == 1253.70
    assert p["exit_trigger_type"] == "discretionary"
    assert not any(str(w).startswith("missing:") for w in p["parse_warnings"])


def test_date_from_val_formats():
    from backend.services.trade_log_journal import _date_from_val

    assert _date_from_val("20/08/2026") == "2026-08-20"
    assert _date_from_val("2026-08-20") == "2026-08-20"
    assert _date_from_val("20-08-2026") == "2026-08-20"
    assert _date_from_val("08/20/2026") == "2026-08-20"  # month/day when day>12


def test_parse_option_symbol_ignores_futures():
    from backend.services.trade_log_journal import parse_option_symbol

    assert parse_option_symbol("ITC") is None
    assert parse_option_symbol("ITC FUT 25 AUG 26") is None
    assert parse_option_symbol("PFCQ2026") is None
    parsed = parse_option_symbol("reliance 1200 ce")
    assert parsed["underlying"] == "RELIANCE"
    assert parsed["strike"] == 1200
    assert parsed["right"] == "CE"
    assert parsed["display"] == "RELIANCE 1200 CE"
    pe = parse_option_symbol("HDFCBANK 1520.5 PE")
    assert pe["strike"] == 1520.5
    assert pe["display"] == "HDFCBANK 1520.5 PE"


def _ms(year, month, day):
    from datetime import datetime
    import pytz

    ist = pytz.timezone("Asia/Kolkata")
    return int(ist.localize(datetime(year, month, day, 15, 30)).timestamp() * 1000)


def _sample_catalog():
    from backend.services.trade_log_instruments import build_catalog

    return build_catalog(
        [
            {
                "instrument_key": "NSE_EQ|INE154A01025",
                "trading_symbol": "ITC",
                "instrument_type": "EQ",
                "segment": "NSE_EQ",
                "lot_size": 1,
            },
            {
                "instrument_key": "NSE_EQ|INE053F01010",
                "trading_symbol": "IRFC",
                "instrument_type": "EQ",
                "segment": "NSE_EQ",
                "lot_size": 1,
                "name": "INDIAN RAILWAY FIN CORP L",
            },
            {
                "instrument_key": "NSE_FO|ITCFUTSEP",
                "trading_symbol": "ITC FUT 29 SEP 26",
                "instrument_type": "FUT",
                "segment": "NSE_FO",
                "underlying_symbol": "ITC",
                "lot_size": 1600,
                "expiry": _ms(2026, 9, 29),
            },
            {
                "instrument_key": "NSE_FO|ITCFUTOCT",
                "trading_symbol": "ITC FUT 29 OCT 26",
                "instrument_type": "FUT",
                "segment": "NSE_FO",
                "underlying_symbol": "ITC",
                "lot_size": 1600,
                "expiry": _ms(2026, 10, 29),
            },
            {
                "instrument_key": "NSE_FO|RELIANCE26SEP1200CE",
                "trading_symbol": "RELIANCE 29 SEP 26 1200 CE",
                "instrument_type": "CE",
                "segment": "NSE_FO",
                "underlying_symbol": "RELIANCE",
                "lot_size": 500,
                "expiry": _ms(2026, 9, 29),
                "strike_price": 1200,
            },
            {
                "instrument_key": "NSE_FO|RELIANCEFUTSEP",
                "trading_symbol": "RELIANCE FUT 29 SEP 26",
                "instrument_type": "FUT",
                "segment": "NSE_FO",
                "underlying_symbol": "RELIANCE",
                "lot_size": 500,
                "expiry": _ms(2026, 9, 29),
            },
            {
                "instrument_key": "NSE_FO|RELIANCEFUTOCT",
                "trading_symbol": "RELIANCE FUT 29 OCT 26",
                "instrument_type": "FUT",
                "segment": "NSE_FO",
                "underlying_symbol": "RELIANCE",
                "lot_size": 500,
                "expiry": _ms(2026, 10, 29),
            },
        ]
    )


def test_enrich_option_uses_currmth_expiry_and_option_lot(monkeypatch):
    from datetime import datetime
    import pytz
    from backend.services import trade_log_journal as j
    import backend.services.trade_log_instruments as inst
    import backend.services.stock_option_signals as sos

    cat = _sample_catalog()
    as_of = pytz.timezone("Asia/Kolkata").localize(datetime(2026, 9, 10, 10, 0))
    monkeypatch.setattr(inst, "load_catalog", lambda: cat)
    monkeypatch.setattr(
        sos,
        "lookup_option_instrument_key",
        lambda symbol, strike, right, month, instruments=None: "NSE_FO|RELIANCE26SEP1200CE",
    )
    monkeypatch.setattr(
        sos,
        "find_option_instrument_by_key",
        lambda ik, instruments=None: {
            "instrument_key": ik,
            "trading_symbol": "RELIANCE 29 SEP 26 1200 CE",
            "lot_size": 500,
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "underlying_symbol": "RELIANCE",
        },
    )
    monkeypatch.setattr(inst, "_pick_current_future", lambda contracts, as_of=None: contracts[0])
    out = j.enrich_from_master(
        None,
        {
            "symbol": "RELIANCE 1200 CE",
            "direction": "LONG",
            "entry_price": 12.15,
            "exit_price": 14.20,
            "session_date": "2026-09-25",
            "entry_time": "10:05:00",
            "parse_warnings": [],
        },
    )
    assert out["master_ok"] is True
    assert out["instrument_type"] == "OPT"
    assert out["symbol"] == "RELIANCE 1200 CE"
    assert out["contract"] == "RELIANCE 29 SEP 26 1200 CE"
    assert out["qty"] == 500
    assert out["points_captured"] == 2.05
    assert out["option_expiry"] == "SEP-2026"
    assert as_of.day == 10


def test_enrich_futures_path_still_uses_future_contract(monkeypatch):
    from backend.services import trade_log_journal as j
    import backend.services.trade_log_instruments as inst

    cat = _sample_catalog()
    monkeypatch.setattr(inst, "load_catalog", lambda: cat)
    monkeypatch.setattr(inst, "_pick_current_future", lambda contracts, as_of=None: contracts[0])
    out = j.enrich_from_master(
        None,
        {
            "symbol": "ITC",
            "direction": "SHORT",
            "entry_price": 400,
            "exit_price": 398,
            "session_date": "2026-09-25",
            "entry_time": "10:05:00",
            "parse_warnings": [],
        },
    )
    assert out["instrument_type"] == "FUT"
    assert out["symbol"] == "ITC"
    assert out["contract"] == "ITC FUT 29 SEP 26"
    assert out["qty"] == 1600
    assert out["points_captured"] == 2
    assert out["instrument_key"] == "NSE_FO|ITCFUTSEP"


def test_manual_cash_symbol_not_in_arbitrage_master_is_accepted(monkeypatch):
    from backend.services import trade_log_journal as j
    import backend.services.trade_log_instruments as inst

    monkeypatch.setattr(inst, "load_catalog", lambda: _sample_catalog())
    out = j.enrich_from_master(
        None,
        {
            "symbol": "IRFC",
            "direction": "LONG",
            "entry_price": 131.2,
            "exit_price": 133.0,
            "session_date": "2026-11-09",
            "entry_time": "09:40:00",
            "qty": 500,
            "parse_warnings": [],
        },
    )
    assert out["master_ok"] is True
    assert out["instrument_type"] == "EQ"
    assert out["symbol"] == "IRFC"
    assert out["underlying"] == "IRFC"
    assert out["instrument_key"] == "NSE_EQ|INE053F01010"
    payload = j.payload_from_enriched(out, source="tradelog_ui")
    assert payload["symbol"] == "IRFC"
    assert payload["qty"] == 500


def test_unknown_manual_symbol_is_rejected(monkeypatch):
    from backend.services import trade_log_journal as j
    import backend.services.trade_log_instruments as inst

    monkeypatch.setattr(inst, "load_catalog", lambda: _sample_catalog())
    out = j.enrich_from_master(
        None,
        {
            "symbol": "NOTAREALXYZ",
            "direction": "LONG",
            "entry_price": 10,
            "session_date": "2026-11-09",
            "entry_time": "09:40:00",
            "qty": 1,
            "parse_warnings": [],
        },
    )
    assert out["master_ok"] is False
    assert "instruments master" in " ".join(out["parse_warnings"])
    try:
        j.payload_from_enriched(out, source="tradelog_ui")
    except ValueError as exc:
        assert "instruments master" in str(exc)
    else:
        raise AssertionError("unknown symbol must be rejected")


def test_edit_of_cash_symbol_not_in_arbitrage_master_is_accepted(monkeypatch):
    from backend.services import trade_log_journal as j
    import backend.services.trade_log_instruments as inst

    monkeypatch.setattr(inst, "load_catalog", lambda: _sample_catalog())
    enriched = j.enrich_from_master(
        None,
        {
            "symbol": "IRFC",
            "direction": "SHORT",
            "session_date": "2026-11-09",
            "entry_time": "10:00:00",
            "entry_price": 130.0,
            "qty": 200,
            "parse_warnings": [],
        },
    )
    assert enriched["master_ok"] is True
    assert enriched["contract"] == "IRFC"


def test_instrument_search_finds_cash_not_in_arbitrage_master(monkeypatch):
    from backend.services.trade_log_instruments import search_instruments

    hits = search_instruments("IRF", catalog=_sample_catalog())
    symbols = [row["symbol"] for row in hits]
    assert "IRFC" in symbols


