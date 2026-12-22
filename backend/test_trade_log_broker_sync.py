"""Trade log broker sync: NSE segment filter, dedup, and insert."""
from __future__ import annotations

import contextlib
import sys
import types
from datetime import date

from backend.services.trade_log_broker_sync import (
    _stored_symbol,
    dhan_rows_for_day,
    row_to_any_fill,
    row_to_fill,
    sync_from_broker,
    upstox_today_rows,
)

DAY = date(2026, 11, 9)


class _Store:
    """In-memory trade_log. Fails on the DB unique key instead of silently upserting over a row."""

    def __init__(self, rows=None):
        self.rows = [dict(row) for row in rows or []]
        self.next_id = 1000

    @staticmethod
    def _key(row):
        return (str(row["session_date"])[:10], row["symbol"], row["direction"], row["entry_time"])

    def insert(self, payload):
        key = self._key(payload)
        assert all(self._key(row) != key for row in self.rows), f"upsert would overwrite {key}"
        row = dict(payload)
        row["id"] = self.next_id
        self.next_id += 1
        self.rows.append(row)


def _fills(rows, day=DAY):
    return [fill for fill in (row_to_any_fill(row, day) for row in rows) if fill]


def _dhan(segment, symbol, side="BUY", qty=65, price=24550.5, when="2026-11-09 10:15:03", **extra):
    row = {
        "exchangeSegment": segment,
        "transactionType": side,
        "tradingSymbol": symbol,
        "drvOptionType": extra.pop("drvOptionType", "NA"),
        "tradedQuantity": qty,
        "tradedPrice": price,
        "exchangeTime": when,
        "exchangeTradeId": extra.pop("exchangeTradeId", f"{segment}-{symbol}-{side}"),
    }
    row.update(extra)
    return row


def _upstox(segment, symbol, key, side="BUY", qty=30, price=52000, **extra):
    row = {
        "exchange": "NSE" if not str(key).startswith("BSE") and segment != "COM" else "MCX",
        "segment": segment,
        "instrument_token": key,
        "trading_symbol": symbol,
        "instrument_type": extra.pop("instrument_type", "FUT"),
        "transaction_type": side,
        "quantity": qty,
        "average_price": price,
        "order_timestamp": "2026-11-09 11:05:00",
        "trade_id": extra.pop("trade_id", f"{key}-{symbol}"),
        "status": "complete",
    }
    row.update(extra)
    return row


def test_segment_filter_keeps_nse_cash_and_fo_and_drops_mcx_bse_currency():
    nifty = row_to_fill(_dhan("NSE_FNO", "NIFTY-Nov2026-FUT", qty=65, price=24550.5), DAY)
    finnifty = row_to_fill(
        _dhan("NSE_FNO", "FINNIFTY-Nov2026-FUT", qty=40, price=21000, when="2026-11-09 10:16:00"),
        DAY,
    )
    reliance = row_to_fill(
        _dhan("NSE_FNO", "RELIANCE25NOVFUT", qty=250, price=1280.5, when="2026-11-09 10:20:00"),
        DAY,
    )
    sensex = row_to_fill(
        _dhan("BSE_FNO", "SENSEX-Nov2026-FUT", qty=10, price=80000, when="2026-11-09 10:21:00"),
        DAY,
    )
    bankex = row_to_fill(
        _upstox("FO", "BANKEX25NOVFUT", "BSE_FO|12", qty=15, price=60000),
        DAY,
    )
    banknifty = row_to_fill(
        _upstox("FO", "BANKNIFTY25NOVFUT", "NSE_FO|44088", side="SELL", qty=30, price=52100),
        DAY,
    )
    option_call = row_to_fill(
        _dhan(
            "NSE_FNO",
            "NIFTY-Nov2026-24500-CE",
            drvOptionType="CALL",
            qty=65,
            price=120,
        ),
        DAY,
    )
    option_symbol = row_to_fill(
        _upstox("FO", "NIFTY25NOV24500CE", "NSE_FO|999", instrument_type="OPTIDX", price=80),
        DAY,
    )
    opt_product = row_to_fill(
        _dhan("NSE_FNO", "RELIANCE-Nov2026-1400-PE", instrumentType="OPTSTK", drvOptionType="PUT"),
        DAY,
    )
    equity = row_to_fill(_dhan("NSE_EQ", "RELIANCE", qty=1, price=1280), DAY)
    mcx = row_to_fill(
        _dhan("MCX_COMM", "GOLDM25DECFUT", qty=1, price=72000, when="2026-11-09 11:00:00"),
        DAY,
    )
    currency = row_to_fill(
        {
            "exchange": "NSE",
            "segment": "CD",
            "instrument_token": "NCD_FO|42",
            "trading_symbol": "USDINR25NOVFUT",
            "instrument_type": "FUT",
            "transaction_type": "BUY",
            "quantity": 1,
            "average_price": 84,
            "order_timestamp": "2026-11-09 10:00:00",
            "trade_id": "fx1",
            "status": "complete",
        },
        DAY,
    )
    crude_no_exchange = row_to_fill(
        {
            "transactionType": "BUY",
            "tradingSymbol": "CRUDEOIL25NOVFUT",
            "tradedQuantity": 1,
            "tradedPrice": 5500,
            "exchangeTime": "2026-11-09 11:10:00",
            "exchangeTradeId": "crude-bare",
        },
        DAY,
    )
    gold_mislabeled_nse = row_to_fill(
        _dhan("NSE_FNO", "GOLDM25DECFUT", qty=1, price=72000, when="2026-11-09 11:11:00"),
        DAY,
    )
    nifty_no_venue = row_to_fill(
        {
            "transactionType": "BUY",
            "tradingSymbol": "NIFTY-Nov2026-FUT",
            "tradedQuantity": 65,
            "tradedPrice": 24550.5,
            "exchangeTime": "2026-11-09 10:15:03",
            "exchangeTradeId": "nifty-bare",
        },
        DAY,
    )

    assert nifty is not None and nifty.underlying == "NIFTY" and nifty.side == "BUY"
    assert finnifty is not None and finnifty.underlying == "FINNIFTY"
    assert reliance is not None and reliance.underlying == "RELIANCE"
    assert banknifty is not None and banknifty.underlying == "BANKNIFTY" and banknifty.side == "SELL"
    assert sensex is None
    assert bankex is None
    assert option_call is not None and option_call.kind == "OPT" and option_call.symbol == "NIFTY 24500 CE"
    assert option_symbol is not None and option_symbol.symbol == "NIFTY 24500 CE"
    assert opt_product is not None and opt_product.symbol == "RELIANCE 1400 PE"
    assert equity is not None and equity.kind == "EQ" and equity.segment == "NSE_EQ"
    assert equity.symbol == "RELIANCE"
    assert mcx is None
    assert currency is None
    assert crude_no_exchange is None
    assert gold_mislabeled_nse is None
    assert nifty_no_venue is None


def test_mcx_and_bse_fills_are_not_inserted():
    rows = [
        _dhan("NSE_FNO", "RELIANCE25NOVFUT", qty=250, price=1280.25, when="2026-11-09 09:20:01"),
        _dhan("NSE_FNO", "NIFTY-Nov2026-FUT", qty=65, price=24550.5),
        _dhan("MCX_COMM", "NATURALGAS25NOVFUT", qty=1, price=250, when="2026-11-09 11:20:00"),
        _dhan("BSE_FNO", "SENSEX-Nov2026-FUT", qty=10, price=80000, when="2026-11-09 10:21:00"),
        {
            "transactionType": "SELL",
            "tradingSymbol": "COPPER25NOVFUT",
            "tradedQuantity": 1,
            "tradedPrice": 800,
            "exchangeTime": "2026-11-09 11:30:00",
            "exchangeTradeId": "copper-bare",
        },
    ]
    fills = [fill for fill in (row_to_fill(row, DAY) for row in rows) if fill]
    inserted = []
    result = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=fills,
        existing=[],
        insert_fn=inserted.append,
    )
    assert sorted(row["symbol"] for row in inserted) == ["NIFTY", "RELIANCE"]
    assert result["inserted"] == 2
    assert all(row["source"] == "broker_dhan" for row in inserted)


def test_dedup_skips_same_instrument_datetime_and_entry_price():
    fill = row_to_fill(_dhan("NSE_FNO", "NIFTY-Nov2026-FUT"), DAY)
    assert fill is not None
    existing = [
        {
            "id": 9,
            "session_date": "2026-11-09",
            "symbol": "NIFTY",
            "contract": "NIFTY-Nov2026-FUT",
            "direction": "LONG",
            "entry_time": "10:15:03",
            "entry_price": 24550.5,
            "exit_time": None,
            "exit_price": None,
        }
    ]
    inserted = []
    result = sync_from_broker(
        "09/11/2026",
        "dhan",
        fills=[fill],
        existing=existing,
        insert_fn=inserted.append,
    )
    assert inserted == []
    assert result["inserted"] == 0
    assert result["skipped"] == 1
    assert "already in the trade log" in result["message"]


def test_new_futures_trade_is_inserted():
    fill = row_to_fill(
        _dhan("NSE_FNO", "RELIANCE25NOVFUT", qty=250, price=1280.25, when="2026-11-09 09:20:01"),
        DAY,
    )
    assert fill is not None
    inserted = []
    result = sync_from_broker(
        "2026-11-09",
        "upstox",
        fills=[fill],
        existing=[],
        insert_fn=inserted.append,
    )
    assert result["inserted"] == 1
    assert result["skipped"] == 0
    assert result["open_trades"] == 1
    assert len(inserted) == 1
    row = inserted[0]
    assert row["symbol"] == "RELIANCE"
    assert row["contract"] == "RELIANCE25NOVFUT"
    assert row["direction"] == "LONG"
    assert row["qty"] == 250
    assert row["entry_time"] == "09:20:01"
    assert row["entry_price"] == 1280.25
    assert row["exit_time"] is None
    assert row["exit_price"] is None
    assert row["source"] == "broker_upstox"


def test_round_trip_stores_entry_and_exit():
    buy = row_to_fill(
        _dhan("NSE_FNO", "BANKNIFTY-Nov2026-FUT", qty=15, price=52000, when="2026-11-09 10:00:00"),
        DAY,
    )
    sell = row_to_fill(
        _dhan(
            "NSE_FNO",
            "BANKNIFTY-Nov2026-FUT",
            side="SELL",
            qty=15,
            price=52150,
            when="2026-11-09 14:10:00",
            exchangeTradeId="bn-sell",
        ),
        DAY,
    )
    inserted = []
    result = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=[buy, sell],
        existing=[],
        insert_fn=inserted.append,
    )
    assert result["inserted"] == 1
    assert result["closed_trades"] == 1
    row = inserted[0]
    assert row["symbol"] == "BANKNIFTY"
    assert row["direction"] == "LONG"
    assert row["entry_time"] == "10:00:00"
    assert row["entry_price"] == 52000
    assert row["exit_time"] == "14:10:00"
    assert row["exit_price"] == 52150
    assert row["qty"] == 15


def test_nov9_screenshot_pairs_by_execution_time_and_keeps_intraday():
    """Dhan screen order is not time order. Margin and Intraday NSE futures all import.

    List order matches the 09 Nov 2026 Dhan futures screen (sell TCS first).
    Exchange timestamps are the ones returned by get_trade_history: the earlier
    fill is the entry, so TCS is LONG even though the sell row is listed first.
    """
    cnc = row_to_fill(
        _dhan("NSE_FNO", "RELIANCE25NOVFUT", productType="CNC", qty=250, price=1280),
        DAY,
    )
    assert cnc is not None

    rows = [
        _dhan(
            "NSE_FNO",
            "TCS NOV FUT NSE",
            side="SELL",
            qty=225,
            price=2480.30,
            when="2026-11-09T12:16:46",
            productType="MARGIN",
            securityId="61724",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "TCS NOV FUT NSE",
            side="BUY",
            qty=225,
            price=2485.00,
            when="2026-11-09T11:41:42",
            productType="MARGIN",
            securityId="61724",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "AMBER NOV FUT NSE",
            side="BUY",
            qty=100,
            price=6136.50,
            when="2026-11-09T10:10:15",
            productType="INTRADAY",
            securityId="61483",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "AMBER NOV FUT NSE",
            side="SELL",
            qty=100,
            price=6085.00,
            when="2026-11-09T09:59:54",
            productType="INTRADAY",
            securityId="61483",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "LAURUSLABS NOV FUT NSE",
            side="SELL",
            qty=425,
            price=2423.10,
            when="2026-11-09T09:33:52",
            productType="INTRADAY",
            securityId="61629",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "SBIN NOV FUT NSE",
            side="SELL",
            qty=750,
            price=1038.25,
            when="2026-11-09T09:33:11",
            productType="INTRADAY",
            securityId="61706",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "LAURUSLABS NOV FUT NSE",
            side="BUY",
            qty=425,
            price=2412.50,
            when="2026-11-09T09:29:41",
            productType="INTRADAY",
            securityId="61629",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "SBIN NOV FUT NSE",
            side="BUY",
            qty=750,
            price=1034.55,
            when="2026-11-09T09:24:16",
            productType="INTRADAY",
            securityId="61706",
            exchangeTradeId="0",
        ),
        _dhan(
            "MCX_COMM",
            "SILVERM NOV FUT",
            side="SELL",
            qty=5,
            price=189610,
            when="2026-11-09T16:49:48",
            productType="MARGIN",
        ),
    ]
    fills = [fill for fill in (row_to_fill(row, DAY) for row in rows) if fill]
    assert sorted(fill.underlying for fill in fills) == [
        "AMBER",
        "AMBER",
        "LAURUSLABS",
        "LAURUSLABS",
        "SBIN",
        "SBIN",
        "TCS",
        "TCS",
    ]
    inserted = []
    result = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=fills,
        existing=[],
        insert_fn=inserted.append,
    )
    by_symbol = {row["symbol"]: row for row in inserted}
    assert sorted(by_symbol) == ["AMBER", "LAURUSLABS", "SBIN", "TCS"]
    assert result["inserted"] == 4
    assert result["skipped"] == 0

    tcs = by_symbol["TCS"]
    assert tcs["direction"] == "LONG"
    assert tcs["entry_time"] == "11:41:42"
    assert tcs["entry_price"] == 2485.0
    assert tcs["exit_time"] == "12:16:46"
    assert tcs["exit_price"] == 2480.3
    assert tcs["qty"] == 225

    amber = by_symbol["AMBER"]
    assert amber["direction"] == "SHORT"
    assert amber["entry_time"] == "09:59:54"
    assert amber["entry_price"] == 6085.0
    assert amber["exit_time"] == "10:10:15"
    assert amber["exit_price"] == 6136.5
    assert amber["qty"] == 100

    laurus = by_symbol["LAURUSLABS"]
    assert laurus["direction"] == "LONG"
    assert laurus["entry_time"] == "09:29:41"
    assert laurus["entry_price"] == 2412.5
    assert laurus["exit_time"] == "09:33:52"
    assert laurus["exit_price"] == 2423.1

    sbin = by_symbol["SBIN"]
    assert sbin["direction"] == "LONG"
    assert sbin["entry_time"] == "09:24:16"
    assert sbin["entry_price"] == 1034.55
    assert sbin["exit_time"] == "09:33:11"
    assert sbin["exit_price"] == 1038.25


def test_broker_row_with_wrong_entry_is_updated_manual_row_is_kept():
    rows = [
        _dhan(
            "NSE_FNO",
            "TCS NOV FUT",
            side="SELL",
            qty=225,
            price=2480.30,
            when="2026-11-09T12:16:46",
            productType="MARGIN",
            securityId="61724",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "TCS NOV FUT",
            side="BUY",
            qty=225,
            price=2485.00,
            when="2026-11-09T11:41:42",
            productType="MARGIN",
            securityId="61724",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "SBIN NOV FUT",
            side="BUY",
            qty=750,
            price=1034.55,
            when="2026-11-09T09:24:16",
            productType="INTRADAY",
            securityId="61706",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "SBIN NOV FUT",
            side="SELL",
            qty=750,
            price=1038.25,
            when="2026-11-09T09:33:11",
            productType="INTRADAY",
            securityId="61706",
            exchangeTradeId="0",
        ),
    ]
    fills = [fill for fill in (row_to_fill(row, DAY) for row in rows) if fill]
    existing = [
        {
            "id": 191,
            "session_date": "2026-11-09",
            "symbol": "TCS",
            "contract": "TCS FUT 23 NOV 26",
            "direction": "SHORT",
            "qty": 225,
            "entry_time": "12:16:46",
            "entry_price": 2480.3,
            "exit_time": None,
            "exit_price": None,
            "source": "broker_dhan",
        },
        {
            "id": 50,
            "session_date": "2026-11-09",
            "symbol": "SBIN",
            "contract": "SBIN",
            "direction": "SHORT",
            "qty": 1,
            "entry_time": "09:00:00",
            "entry_price": 1000,
            "exit_time": None,
            "exit_price": None,
            "source": "tradelog_ui",
        },
    ]
    updated = []
    inserted = []

    def update_fn(row, plan):
        updated.append(
            (
                row["id"],
                plan.underlying,
                plan.direction,
                plan.entry_time,
                plan.entry_price,
                plan.exit_time,
                plan.exit_price,
            )
        )

    result = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=fills,
        existing=existing,
        insert_fn=inserted.append,
        update_fn=update_fn,
    )
    assert updated == [(191, "TCS", "LONG", "11:41:42", 2485.0, "12:16:46", 2480.3)]
    assert [row["symbol"] for row in inserted] == ["SBIN"]
    assert inserted[0]["direction"] == "LONG"
    assert inserted[0]["entry_price"] == 1034.55
    assert result["updated"] == 1
    assert result["inserted"] == 1
    assert updated[0][0] != 50


def test_past_day_keeps_trade_book_rows_until_the_statement_is_posted():
    day = date(2026, 12, 4)
    book = [
        _dhan(
            "NSE_FNO",
            "LAURUSLABS-Dec2026-FUT",
            side="BUY",
            qty=1700,
            price=1000,
            when="2026-12-04 10:31:52",
            orderId="111",
            exchangeTradeId="0",
            customSymbol=None,
            drvOptionType="NA",
        ),
        _dhan(
            "NSE_FNO",
            "LAURUSLABS-Dec2026-FUT",
            side="SELL",
            qty=1700,
            price=1002,
            when="2026-12-04 11:38:59",
            orderId="112",
            exchangeTradeId="0",
        ),
        _dhan(
            "NSE_FNO",
            "LODHA-Dec2026-FUT",
            side="BUY",
            qty=300,
            price=1100,
            when="2026-12-04 10:02:08",
            orderId="221",
        ),
        _dhan("MCX_COMM", "CRUDEOIL-18Dec2026-FUT", when="2026-12-04 18:32:04", orderId="900"),
        _dhan("NSE_EQ", "BHARTIARTL", when="2026-12-04 10:00:00", orderId="901"),
        _dhan("NSE_FNO", "TCS-Dec2026-FUT", when="2026-12-05 09:20:00", orderId="902"),
    ]
    merged = dhan_rows_for_day([], book, day)
    fills = [row_to_fill(row, day) for row in merged]
    kept = [fill for fill in fills if fill]
    assert sorted(fill.underlying for fill in kept) == ["BHARTIARTL", "LAURUSLABS", "LAURUSLABS", "LODHA"]

    history = [
        _dhan(
            "NSE_FNO",
            "LAURUSLABS-Dec2026-FUT",
            side="BUY",
            when="2026-12-04 10:31:52",
            orderId="111",
        )
    ]
    again = dhan_rows_for_day(history, book, day)
    order_ids = [row["orderId"] for row in again]
    assert order_ids.count("111") == 1
    assert "112" in order_ids
    assert "902" not in order_ids


def test_nse_cash_symbol_not_in_arbitrage_master_is_synced():
    rows = [
        _dhan("NSE_EQ", "IRFC", qty=500, price=131.2, when="2026-11-09 09:40:00", securityId="2029"),
        _dhan(
            "NSE_EQ",
            "IRFC",
            side="SELL",
            qty=500,
            price=133.05,
            when="2026-11-09 13:05:10",
            securityId="2029",
        ),
        _upstox("EQ", "SUZLON-EQ", "NSE_EQ|INE040H01021", qty=1000, price=61.5, instrument_type="EQ"),
    ]
    store = _Store()
    result = sync_from_broker("2026-11-09", "dhan", fills=_fills(rows), existing=[], insert_fn=store.insert)

    by_symbol = {row["symbol"]: row for row in store.rows}
    assert sorted(by_symbol) == ["IRFC", "SUZLON"]
    irfc = by_symbol["IRFC"]
    assert irfc["contract"] == "IRFC-EQ"
    assert irfc["direction"] == "LONG"
    assert irfc["qty"] == 500
    assert (irfc["entry_time"], irfc["entry_price"]) == ("09:40:00", 131.2)
    assert (irfc["exit_time"], irfc["exit_price"]) == ("13:05:10", 133.05)
    assert irfc["notes"] == "Synced from Dhan (NSE cash)"
    assert by_symbol["SUZLON"]["contract"] == "SUZLON-EQ"
    assert by_symbol["SUZLON"]["exit_price"] is None
    assert result["inserted"] == 2
    assert result["fetched_by_segment"] == {"NSE_EQ": 3}
    assert result["skipped_by_segment"] == {}


def test_nfo_options_and_futures_not_in_arbitrage_master_are_synced():
    rows = [
        # Upstox order book: exchange NFO, trading symbol in the instruments-master format.
        {
            "exchange": "NFO",
            "instrument_token": "NSE_FO|59306",
            "trading_symbol": "NIFTY 28700 CE 22 DEC 26",
            "transaction_type": "BUY",
            "quantity": 65,
            "average_price": 42.5,
            "order_timestamp": "2026-11-09 10:01:00",
            "trade_id": "ux-opt-1",
            "status": "complete",
        },
        {
            "exchange": "NFO",
            "instrument_token": "NSE_FO|59306",
            "trading_symbol": "NIFTY 28700 CE 22 DEC 26",
            "transaction_type": "SELL",
            "quantity": 65,
            "average_price": 61.0,
            "order_timestamp": "2026-11-09 11:15:30",
            "trade_id": "ux-opt-2",
            "status": "complete",
        },
        _upstox("FO", "VEDL FUT 29 DEC 26", "NSE_FO|59150", qty=1150, price=470.4),
        _dhan(
            "NSE_FNO",
            "IREDA-Dec2026-150-CE",
            drvOptionType="CALL",
            qty=3450,
            price=4.2,
            when="2026-11-09 09:30:00",
        ),
        # MCX the NSE-listed stock, not the commodity exchange.
        _dhan("NSE_FNO", "MCX-Dec2026-FUT", qty=125, price=9800, when="2026-11-09 09:45:00"),
    ]
    fills = _fills(rows)
    assert [fill.segment for fill in fills] == ["NSE_FO"] * 5
    store = _Store()
    result = sync_from_broker("2026-11-09", "upstox", fills=fills, existing=[], insert_fn=store.insert)

    by_symbol = {row["symbol"]: row for row in store.rows}
    assert sorted(by_symbol) == ["IREDA 150 CE", "MCX", "NIFTY 28700 CE", "VEDL"]
    nifty = by_symbol["NIFTY 28700 CE"]
    assert nifty["contract"] == "NIFTY 28700 CE 22 DEC 26"
    assert nifty["direction"] == "LONG"
    assert (nifty["entry_price"], nifty["exit_price"]) == (42.5, 61.0)
    assert nifty["notes"] == "Synced from Upstox (NSE option)"
    assert by_symbol["VEDL"]["contract"] == "VEDL FUT 29 DEC 26"
    assert by_symbol["VEDL"]["notes"] == "Synced from Upstox"
    assert by_symbol["MCX"]["contract"] == "MCX-Dec2026-FUT"
    assert result["inserted"] == 4
    assert result["skipped_mcx"] == 0


def test_mcx_trades_are_skipped_by_segment_and_counted():
    rows = [
        _dhan("MCX_COMM", "CRUDEOIL-18Dec2026-FUT", qty=100, price=5500, when="2026-11-09 18:32:04"),
        _upstox("COM", "GOLDM25DECFUT", "MCX_FO|451666", qty=1, price=72000),
        {
            "exchange": "NSE",
            "segment": "COM",
            "instrument_token": "NSE_COM|132844",
            "trading_symbol": "GOLD FUT 05 FEB 27",
            "transaction_type": "BUY",
            "quantity": 1,
            "average_price": 99000,
            "order_timestamp": "2026-11-09 12:00:00",
            "trade_id": "nse-com-1",
            "status": "complete",
        },
        _dhan("BSE_EQ", "RELIANCE", qty=1, price=1280, when="2026-11-09 10:20:00"),
        _dhan("BSE_FNO", "SENSEX-Nov2026-FUT", qty=10, price=80000, when="2026-11-09 10:21:00"),
        _dhan("NSE_CURRENCY", "USDINR-Nov2026-FUT", qty=1, price=84, when="2026-11-09 10:22:00"),
        _dhan("NSE_FNO", "SBIN-Nov2026-FUT", qty=750, price=1034.55),
        _dhan("NSE_EQ", "SBIN", qty=100, price=1030.1),
    ]
    fills = _fills(rows)
    assert [row_to_fill(row, DAY) is None for row in rows] == [True] * 6 + [False, False]
    store = _Store()
    result = sync_from_broker("2026-11-09", "dhan", fills=fills, existing=[], insert_fn=store.insert)

    assert result["fetched_by_segment"] == {
        "BSE_EQ": 1,
        "BSE_FO": 1,
        "CDS": 1,
        "MCX": 2,
        "NSE_COM": 1,
        "NSE_EQ": 1,
        "NSE_FO": 1,
    }
    assert result["skipped_mcx"] == 2
    assert result["skipped_by_segment"]["NSE_COM"] == 1
    assert result["inserted"] == 2
    assert "Skipped 2 MCX fill(s)." in result["message"]
    assert sorted(row["contract"] for row in store.rows) == ["SBIN-EQ", "SBIN-Nov2026-FUT"]
    # Cash and future share symbol, side, and second: the second one takes the next second.
    assert sorted(row["entry_time"] for row in store.rows) == ["10:15:03", "10:15:04"]


def test_resync_does_not_duplicate_cash_options_or_repeat_round_trips():
    def leg(side, when, price):
        return _dhan(
            "NSE_FNO",
            "NIFTY-Nov2026-24500-CE",
            side=side,
            qty=65,
            price=price,
            when=f"2026-11-09 {when}",
            drvOptionType="CALL",
            securityId="45001",
            exchangeTradeId="0",
        )

    rows = [
        leg("BUY", "09:20:00", 100),
        leg("SELL", "09:25:00", 110),
        leg("BUY", "10:00:00", 105),
        leg("SELL", "10:10:00", 98),
        leg("BUY", "11:00:00", 90),
        leg("SELL", "11:30:00", 120),
        _dhan("NSE_EQ", "RELIANCE", qty=50, price=1280, when="2026-11-09 09:20:01"),
        _dhan("NSE_FNO", "RELIANCE25NOVFUT", qty=250, price=1281, when="2026-11-09 09:20:01"),
    ]
    store = _Store()
    first = sync_from_broker("2026-11-09", "dhan", fills=_fills(rows), existing=[], insert_fn=store.insert)
    assert first["inserted"] == 5
    assert [row["entry_time"] for row in store.rows if row["symbol"] == "NIFTY 24500 CE"] == [
        "09:20:00",
        "10:00:00",
        "11:00:00",
    ]

    updates = []
    second = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=_fills(rows),
        existing=[dict(row) for row in store.rows],
        insert_fn=store.insert,
        update_fn=lambda row, plan: updates.append(row["id"]),
    )
    assert second["inserted"] == 0
    assert second["updated"] == 0
    assert second["skipped"] == second["duplicates"] == 5
    assert updates == []
    assert len(store.rows) == 5


def test_option_never_rewrites_a_futures_broker_row():
    existing = [
        {
            "id": 7,
            "session_date": "2026-11-09",
            "symbol": "NIFTY",
            "contract": "NIFTY-Nov2026-FUT",
            "direction": "LONG",
            "entry_time": "09:15:00",
            "entry_price": 24500,
            "exit_time": None,
            "exit_price": None,
            "source": "broker_dhan",
        }
    ]
    fills = _fills(
        [
            _dhan(
                "NSE_FNO",
                "NIFTY-Nov2026-24500-CE",
                drvOptionType="CALL",
                qty=65,
                price=120,
                when="2026-11-09 10:00:00",
            )
        ]
    )
    updates = []
    inserted = []
    result = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=fills,
        existing=existing,
        insert_fn=inserted.append,
        update_fn=lambda row, plan: updates.append(row["id"]),
    )
    assert updates == []
    assert [row["symbol"] for row in inserted] == ["NIFTY 24500 CE"]
    assert result["updated"] == 0


def test_manual_row_on_the_same_second_is_not_overwritten():
    manual = {
        "id": 50,
        "session_date": "2026-11-09",
        "symbol": "RELIANCE",
        "contract": "RELIANCE FUT 25 NOV 26",
        "direction": "LONG",
        "entry_time": "09:20:01",
        "entry_price": 1280,
        "exit_time": None,
        "exit_price": None,
        "source": "tradelog_ui",
    }
    rows = [_dhan("NSE_FNO", "RELIANCE25NOVFUT", qty=250, price=1281, when="2026-11-09 09:20:01")]
    store = _Store([manual])
    first = sync_from_broker("2026-11-09", "dhan", fills=_fills(rows), existing=store.rows, insert_fn=store.insert)
    assert first["inserted"] == 1
    assert store.rows[0] == manual
    assert store.rows[1]["entry_time"] == "09:20:02"

    updates = []
    second = sync_from_broker(
        "2026-11-09",
        "dhan",
        fills=_fills(rows),
        existing=[dict(row) for row in store.rows],
        insert_fn=store.insert,
        update_fn=lambda row, plan: updates.append(row["id"]),
    )
    assert (second["inserted"], second["updated"], second["skipped"]) == (0, 0, 1)
    assert updates == []


def test_missing_metadata_does_not_crash_or_skip(monkeypatch):
    rows = [
        # Venue says only NSE: cash vs F&O comes from the symbol.
        {
            "exchange": "NSE",
            "transaction_type": "BUY",
            "trading_symbol": "NEWLISTING",
            "quantity": 10,
            "average_price": 99.5,
            "order_timestamp": "2026-11-09 10:00:00",
            "status": "complete",
        },
        # Option with no strike anywhere: stored under the broker's symbol.
        {
            "exchangeSegment": "NSE_FNO",
            "transactionType": "SELL",
            "tradingSymbol": "ODDSTOCK WEEKLY CE",
            "drvOptionType": "CALL",
            "tradedQuantity": 50,
            "tradedPrice": 3.5,
            "exchangeTime": "2026-11-09 11:00:00",
        },
        # No security id, trade id, instrument type, or timestamp.
        {
            "exchangeSegment": "NSE_FNO",
            "transactionType": "BUY",
            "tradingSymbol": "NEWCO-Dec2026-FUT",
            "tradedQuantity": 100,
            "tradedPrice": 250,
        },
    ]
    store = _Store()
    result = sync_from_broker("2026-11-09", "upstox", fills=_fills(rows), existing=[], insert_fn=store.insert)
    assert result["inserted"] == 3
    by_symbol = {row["symbol"]: row for row in store.rows}
    assert sorted(by_symbol) == ["NEWCO", "NEWLISTING", "ODDSTOCK WEEKLY CE"]
    assert by_symbol["NEWLISTING"]["contract"] == "NEWLISTING-EQ"
    assert by_symbol["ODDSTOCK WEEKLY CE"]["direction"] == "SHORT"
    assert by_symbol["NEWCO"]["entry_time"] == "15:30:00"

    def boom(_db, _symbol):
        raise RuntimeError("relation arbitrage_master does not exist")

    calls = []

    class _Db:
        def begin_nested(self):
            calls.append("savepoint")
            return contextlib.nullcontext()

    journal = types.ModuleType("backend.services.trade_log_journal")
    journal.lookup_master = boom
    monkeypatch.setitem(sys.modules, "backend.services.trade_log_journal", journal)
    assert _stored_symbol(_Db(), "FUT", "NEWCO") == "NEWCO"
    assert calls == ["savepoint"]
    assert _stored_symbol(_Db(), "EQ", "NEWLISTING") == "NEWLISTING"
    assert _stored_symbol(_Db(), "OPT", "ODDSTOCK WEEKLY CE") == "ODDSTOCK WEEKLY CE"
    assert calls == ["savepoint"]


def test_partial_fills_of_one_order_make_one_trade():
    """22 Dec HARSHA: one 200-share buy, exit order filled in five parts in the same second."""
    rows = [_dhan("NSE_EQ", "HARSHA", qty=200, price=492, when="2026-11-09 13:11:58", orderId="B1")]
    for qty, price in ((12, 504.6), (45, 504.6), (2, 504.55), (50, 504.55), (91, 504.55)):
        rows.append(
            _dhan(
                "NSE_EQ",
                "HARSHA",
                side="SELL",
                qty=qty,
                price=price,
                when="2026-11-09 13:35:52",
                orderId="S1",
                exchangeTradeId=f"S1-{qty}",
            )
        )
    store = _Store()
    result = sync_from_broker("2026-11-09", "dhan", fills=_fills(rows), existing=[], insert_fn=store.insert)
    assert result["inserted"] == 1
    assert result["nse_fills"] == 6
    [row] = store.rows
    assert (row["symbol"], row["contract"], row["direction"], row["qty"]) == ("HARSHA", "HARSHA-EQ", "LONG", 200)
    assert (row["entry_time"], row["entry_price"]) == ("13:11:58", 492.0)
    assert row["exit_time"] == "13:35:52"
    assert row["exit_price"] == round((57 * 504.6 + 143 * 504.55) / 200, 4)


def test_reversal_order_keeps_exact_close_and_open_prices():
    """22 Dec MPHASIS: one BUY order filled in two parts covers the short, then opens a long."""
    rows = [
        _dhan("NSE_FNO", "MPHASIS-Dec2026-FUT", side="SELL", qty=275, price=2372.5,
              when="2026-11-09 09:47:00", orderId="O1", securityId="59043", exchangeTradeId="s1"),
        _dhan("NSE_FNO", "MPHASIS-Dec2026-FUT", side="BUY", qty=275, price=2387.6,
              when="2026-11-09 14:00:24", orderId="O2", securityId="59043", exchangeTradeId="t1"),
        _dhan("NSE_FNO", "MPHASIS-Dec2026-FUT", side="BUY", qty=275, price=2387.9,
              when="2026-11-09 14:00:24", orderId="O2", securityId="59043", exchangeTradeId="t2"),
        _dhan("NSE_FNO", "MPHASIS-Dec2026-FUT", side="SELL", qty=275, price=2388.3,
              when="2026-11-09 14:19:18", orderId="O3", securityId="59043", exchangeTradeId="s2"),
    ]
    store = _Store()
    sync_from_broker("2026-11-09", "dhan", fills=_fills(rows), existing=[], insert_fn=store.insert)
    trades = [(r["direction"], r["entry_time"], r["entry_price"], r["exit_time"], r["exit_price"]) for r in store.rows]
    assert trades == [
        ("SHORT", "09:47:00", 2372.5, "14:00:24", 2387.6),
        ("LONG", "14:00:24", 2387.9, "14:19:18", 2388.3),
    ]


def test_dhan_statement_cash_row_uses_the_nse_ticker_from_the_isin(monkeypatch):
    import backend.services.trade_log_broker_sync as sync

    monkeypatch.setattr(sync, "_isin_index", lambda: {"INE429E01023": "SAFARI"})
    statement = {
        "exchangeSegment": "NSE_EQ",
        "transactionType": "BUY",
        "tradingSymbol": None,
        "customSymbol": "Safari Industries",
        "isin": "INE429E01023",
        "instrument": "EQUITY",
        "securityId": "13035",
        "tradedQuantity": 100,
        "tradedPrice": 1634.79,
        "exchangeTime": "2026-11-09T11:22:20",
        "exchangeTradeId": "0",
    }
    fill = row_to_fill(statement, DAY)
    assert fill is not None and (fill.symbol, fill.kind) == ("SAFARI", "EQ")
    unknown = row_to_fill(dict(statement, isin="INE000000000", customSymbol="Brand New Listing"), DAY)
    assert unknown is not None and unknown.symbol == "BRAND NEW LISTING"
    inserted = []
    sync_from_broker("2026-11-09", "dhan", fills=[fill], existing=[], insert_fn=inserted.append)
    assert (inserted[0]["symbol"], inserted[0]["contract"]) == ("SAFARI", "SAFARI-EQ")


def test_upstox_order_book_row_is_dropped_when_its_trades_are_listed():
    trades = [
        {"order_id": "U1", "trade_id": "t1", "quantity": 40},
        {"order_id": "U1", "trade_id": "t2", "quantity": 60},
    ]
    orders = [
        {"order_id": "U1", "quantity": 100, "filled_quantity": 100},
        {"order_id": "U2", "quantity": 25, "filled_quantity": 25},
    ]
    kept = upstox_today_rows(trades, orders)
    assert [row.get("trade_id") or row["order_id"] for row in kept] == ["t1", "t2", "U2"]
