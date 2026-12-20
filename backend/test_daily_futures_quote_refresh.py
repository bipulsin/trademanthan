"""Premium Futures quote refresh: batch-only auto path, partial capture, paced manual single fills (no DB / no HTTP)."""
from datetime import timedelta

import pytest

import backend.services.daily_futures_service as dfs


def _snap(px, vwap=None):
    return {"last_price": px, "ohlc": {"close": px}, "average_price": vwap}


class FakeUpstox:
    """Mimics UpstoxService.get_market_quote_snapshots_batch + last_http_status."""

    def __init__(self, batch, batch_status=200, singles=None, single_status=None):
        self.batch = batch
        self.batch_status = batch_status
        self.singles = singles or {}
        self.single_status = single_status or {}
        self.batch_calls = []
        self.single_calls = []
        self.last_http_status = None

    def get_market_quote_snapshots_batch(self, keys, max_per_request=100, *, request_timeout=20, max_retries=2):
        assert max_retries == 1, "daily futures quote requests must be single-attempt"
        if request_timeout == dfs.DF_MANUAL_SINGLE_TIMEOUT_S:
            assert len(keys) == 1
            k = keys[0]
            self.single_calls.append(k)
            self.last_http_status = self.single_status.get(k, 200)
            return {k: self.singles[k]} if k in self.singles else {}
        self.batch_calls.append(list(keys))
        self.last_http_status = self.batch_status
        return {k: v for k, v in self.batch.items() if k in keys}

    def get_market_quote_by_key(self, instrument_key):
        raise AssertionError("per-symbol quote fallback must not run")

    def get_market_quotes_batch_by_keys(self, instrument_keys, max_per_request=500):
        raise AssertionError("duplicate LTP batch must not run")


def _row(sid, ik, ltp=None, as_of=None):
    return {"screening_id": sid, "instrument_key": ik, "ltp": ltp, "ltp_as_of": as_of, "session_vwap": None}


@pytest.fixture(autouse=True)
def _clear_ltp_memo():
    dfs._DF_LTP_MEMO.clear()
    yield
    dfs._DF_LTP_MEMO.clear()


def test_auto_path_captures_partial_batch_and_marks_missing_stale():
    old = (dfs.datetime.now(dfs.IST) - timedelta(hours=1)).isoformat()
    picks = [_row(1, "NSE_FO|A", 10.0, old), _row(2, "NSE_FO|B", 100.0, old), _row(3, "NSE_FO|C")]
    up = FakeUpstox({"NSE_FO|A": _snap(11.5, vwap=11.2), "NSE_FO|C": _snap(33.0)})

    summary = dfs._apply_live_ltps_to_picks_and_running(picks, [], [], persist_screening=False, upstox=up)

    assert len(up.batch_calls) == 1 and up.single_calls == []
    assert summary["updated"] == 2 and summary["missing"] == ["NSE_FO|B"]
    a, b, c = picks
    assert a["ltp"] == 11.5 and a["ltp_stale"] is False and a["ltp_as_of"] != old
    assert a["session_vwap"] == 11.2
    assert c["ltp"] == 33.0 and c["ltp_stale"] is False
    assert b["ltp"] == 100.0 and b["ltp_stale"] is True and b["ltp_as_of"] == old


def test_auto_path_no_single_fallback_when_batch_fails():
    picks = [_row(1, "NSE_FO|A", 10.0), _row(2, "NSE_FO|B", 20.0)]
    running = [_row(3, "NSE_FO|R", 30.0)]
    up = FakeUpstox({}, batch_status=429)

    summary = dfs._apply_live_ltps_to_picks_and_running(picks, running, [], persist_screening=False, upstox=up)

    assert len(up.batch_calls) == 1
    assert up.single_calls == []
    assert summary["updated"] == 0 and len(summary["missing"]) == 3
    assert [r["ltp"] for r in picks + running] == [10.0, 20.0, 30.0]
    assert all(r["ltp_stale"] for r in picks + running)


def test_auto_path_recent_as_of_not_flagged_stale():
    recent = (dfs.datetime.now(dfs.IST) - timedelta(minutes=1)).isoformat()
    picks = [_row(1, "NSE_FO|A", 10.0, recent)]
    up = FakeUpstox({})
    dfs._apply_live_ltps_to_picks_and_running(picks, [], [], persist_screening=False, upstox=up)
    assert picks[0]["ltp_stale"] is False


def test_auto_path_keeps_previous_memo_value_for_unpersisted_rows():
    first = [_row(None, "NSE_FO|D", None)]
    dfs._apply_live_ltps_to_picks_and_running(
        first, [], [], persist_screening=False, upstox=FakeUpstox({"NSE_FO|D": _snap(50.0)})
    )
    assert first[0]["ltp"] == 50.0

    later = [_row(None, "NSE_FO|D", None)]
    up = FakeUpstox({}, batch_status=429)
    dfs._apply_live_ltps_to_picks_and_running(later, [], [], persist_screening=False, upstox=up)
    assert up.single_calls == []
    assert later[0]["ltp"] == 50.0
    assert later[0]["ltp_as_of"] == first[0]["ltp_as_of"]


def test_auto_path_persists_only_returned_rows(monkeypatch):
    saved = {}
    monkeypatch.setattr(dfs, "_persist_screening_ltps", lambda by_sid, as_of: saved.update(by_sid))
    picks = [_row(1, "NSE_FO|A", 10.0), _row(2, "NSE_FO|B", 20.0)]
    up = FakeUpstox({"NSE_FO|A": _snap(12.0)})
    dfs._apply_live_ltps_to_picks_and_running(picks, [], [], persist_screening=True, upstox=up)
    assert saved == {1: 12.0}


def test_manual_refresh_single_fetches_only_missing_symbols():
    keys = ["NSE_FO|A", "NSE_FO|B", "NSE_FO|C", "NSE_FO|D"]
    up = FakeUpstox(
        {"NSE_FO|A": _snap(1.0), "NSE_FO|C": _snap(3.0)},
        singles={"NSE_FO|B": _snap(2.0)},
    )
    sleeps = []
    res = dfs.refresh_quotes_batch_then_single(up, keys, sleep=sleeps.append)

    assert len(up.batch_calls) == 1
    assert up.single_calls == ["NSE_FO|B", "NSE_FO|D"]
    assert res["batch_updated"] == ["NSE_FO|A", "NSE_FO|C"]
    assert res["single_updated"] == ["NSE_FO|B"]
    assert res["single_failed"] == ["NSE_FO|D"]
    assert res["skipped"] == []
    assert res["rate_limited"] is False
    assert sleeps == [dfs.DF_MANUAL_SINGLE_DELAY_S]
    assert set(res["snaps"]) == {"NSE_FO|A", "NSE_FO|B", "NSE_FO|C"}


def test_manual_refresh_429_stops_single_loop():
    keys = ["NSE_FO|A", "NSE_FO|B", "NSE_FO|C", "NSE_FO|D"]
    up = FakeUpstox(
        {"NSE_FO|A": _snap(1.0)},
        singles={"NSE_FO|C": _snap(3.0), "NSE_FO|D": _snap(4.0)},
        single_status={"NSE_FO|B": 429},
    )
    res = dfs.refresh_quotes_batch_then_single(up, keys, sleep=lambda s: None)

    assert up.single_calls == ["NSE_FO|B"]
    assert res["rate_limited"] is True
    assert res["single_failed"] == ["NSE_FO|B"]
    assert res["skipped"] == ["NSE_FO|C", "NSE_FO|D"]


def test_manual_refresh_batch_429_skips_singles():
    up = FakeUpstox({}, batch_status=429, singles={"NSE_FO|A": _snap(1.0)})
    res = dfs.refresh_quotes_batch_then_single(up, ["NSE_FO|A", "NSE_FO|B"], sleep=lambda s: None)
    assert up.single_calls == []
    assert res["rate_limited"] is True
    assert res["skipped"] == ["NSE_FO|A", "NSE_FO|B"]


def test_manual_refresh_single_cap():
    keys = [f"NSE_FO|K{i}" for i in range(5)]
    up = FakeUpstox({}, singles={k: _snap(1.0) for k in keys})
    res = dfs.refresh_quotes_batch_then_single(up, keys, single_cap=2, sleep=lambda s: None)
    assert up.single_calls == keys[:2]
    assert res["skipped"] == keys[2:]


@pytest.fixture
def _manual_env(monkeypatch):
    saved = {}
    monkeypatch.setattr(dfs, "ensure_daily_futures_tables", lambda: None)
    monkeypatch.setattr(dfs, "_workspace_trade_date_ist", lambda: dfs.date(2026, 12, 18))
    monkeypatch.setattr(
        dfs,
        "_workspace_quote_targets",
        lambda uid, td: [(10, "NSE_FO|R"), (1, "NSE_FO|A"), (2, "NSE_FO|B"), (None, "NSE_FO|DIV")],
    )
    monkeypatch.setattr(dfs, "_persist_screening_ltps", lambda by_sid, as_of: saved.update(by_sid))
    monkeypatch.setattr(dfs, "_DF_MANUAL_RATE_LIMITED_UNTIL", 0.0)
    return saved


def test_manual_refresh_workspace_quotes_counts_and_persists(_manual_env):
    up = FakeUpstox(
        {"NSE_FO|R": _snap(5.0), "NSE_FO|A": _snap(6.0)},
        singles={"NSE_FO|B": _snap(7.0), "NSE_FO|DIV": _snap(8.0)},
    )
    out = dfs.manual_refresh_workspace_quotes(42, upstox=up)
    assert out["requested"] == 4 and out["updated"] == 4
    assert out["batch_updated"] == 2 and out["single_updated"] == 2
    assert out["message"] == "Updated 4/4"
    assert up.single_calls == ["NSE_FO|B", "NSE_FO|DIV"]
    assert _manual_env == {10: 5.0, 1: 6.0, 2: 7.0}
    assert dfs._DF_LTP_MEMO["NSE_FO|DIV"][0] == 8.0


def test_manual_refresh_rate_limit_sets_cooldown(_manual_env):
    up = FakeUpstox({}, batch_status=429)
    out = dfs.manual_refresh_workspace_quotes(42, upstox=up)
    assert out["rate_limited"] is True and out["updated"] == 0
    assert "Rate limited" in out["message"]

    up2 = FakeUpstox({"NSE_FO|A": _snap(1.0)})
    out2 = dfs.manual_refresh_workspace_quotes(42, upstox=up2)
    assert out2["rate_limited"] is True and out2.get("retry_after_s", 0) > 0
    assert up2.batch_calls == [] and up2.single_calls == []


def test_manual_refresh_rejects_concurrent_run(_manual_env):
    assert dfs._DF_MANUAL_REFRESH_LOCK.acquire(blocking=False)
    try:
        with pytest.raises(dfs.DailyFuturesQuoteRefreshBusy):
            dfs.manual_refresh_workspace_quotes(42, upstox=FakeUpstox({}))
    finally:
        dfs._DF_MANUAL_REFRESH_LOCK.release()
