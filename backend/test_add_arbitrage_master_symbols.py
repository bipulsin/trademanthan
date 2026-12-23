"""arbitrage_master add-script derives NOT NULL sector fields before insert."""
from backend.scripts.add_arbitrage_master_symbols import (
    resolve_sector_fields,
    sector_label_from_instrument_key,
)


def test_wipro_sector_is_nifty_it():
    fields = resolve_sector_fields("wipro")
    assert fields["stock"] == "WIPRO"
    assert fields["sector"] == "IT"
    assert fields["sector_index"] == "NSE_INDEX|Nifty IT"
    assert fields["sector_instrument_key"] == "NSE_INDEX|Nifty IT"


def test_other_it_name_uses_same_sector_index_key():
    tcs = resolve_sector_fields("TCS")
    infy = resolve_sector_fields("INFY")
    assert tcs["sector_instrument_key"] == "NSE_INDEX|Nifty IT"
    assert infy["sector_instrument_key"] == tcs["sector_instrument_key"]
    assert tcs["sector"] == "IT"


def test_unknown_symbol_cannot_insert_without_sector():
    try:
        resolve_sector_fields("NOTAREALSTOCKXYZ")
    except ValueError as exc:
        assert "sector_instrument_key" in str(exc)
    else:
        raise AssertionError("expected ValueError for unmapped symbol")


def test_sector_label_from_nifty_it_key():
    assert sector_label_from_instrument_key("NSE_INDEX|Nifty IT") == "IT"
