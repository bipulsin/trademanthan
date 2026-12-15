"""Deploy-day legacy Morning Setup records (uploaded by pre-hash code: csv_sha256 IS NULL).

Same-day uploads that hit a legacy session must never auto-replace, migrate or delete
Stage 1 candidates, Stage 2 events, C3/C4 state, trades or a frozen session. Isolated
local Postgres only.
"""

from __future__ import annotations

from contextlib import ExitStack
from datetime import timedelta
from typing import Any, Dict
from unittest import mock

import pytest

from backend.services.kairos import service as svc
from backend.services.kairos.config import UPLOAD_OUTCOME_REPLACED
from backend.services.kairos.persistence import KairosUploadConflict
from backend.test_kairos_upload_remediation import (  # noqa: F401 - `pg` is a fixture
    CSV_A,
    CSV_B,
    TD,
    _ist,
    _make_app,
    _persist,
    _service_mocks,
    _start_stage2,
    pg,
    requires_staging_pg,
)

pytestmark = requires_staging_pg
PREV = TD - timedelta(days=1)


def _make_legacy(pg, *, duplicate_rows: bool = False) -> None:
    """Today's data as written by the old upload path, plus an older historical day."""
    _persist(CSV_A)
    pg.q("UPDATE kairos_uploads SET csv_sha256 = NULL, request_id = NULL")
    if duplicate_rows:  # old path inserted a fresh upload row per click
        pg.q(
            "INSERT INTO kairos_uploads (trade_date, filename, total_rows, superseded) "
            "VALUES (:td, 'legacy-dup.csv', 16, FALSE)", td=TD,
        )
    pg.q(
        "INSERT INTO kairos_uploads (trade_date, filename, total_rows, superseded) "
        "VALUES (:td, 'history.csv', 1, FALSE)", td=PREV,
    )
    pg.q(
        "INSERT INTO kairos_preopen_stocks (trade_date, symbol, bias, stage2_state, confirmation_3) "
        "VALUES (:td, 'HIST1', 'BULLISH', 'CONFIRMED_BUY', 'PASS')", td=PREV,
    )
    pg.q(
        "INSERT INTO kairos_stage2_sessions (trade_date, frozen, frozen_at, final_snapshot) "
        "VALUES (:td, TRUE, NOW(), '[{\"symbol\": \"HIST1\"}]'::jsonb)", td=PREV,
    )


def _full_snapshot(pg) -> Dict[str, Any]:
    return {
        "uploads": pg.q("SELECT id, trade_date, csv_sha256, superseded, filename FROM kairos_uploads ORDER BY id"),
        "stocks": pg.q(
            "SELECT id, trade_date, symbol, stage2_selected, confirmation_3, confirmation_4, "
            "stage2_state, evaluated_at FROM kairos_preopen_stocks ORDER BY id"
        ),
        "events": pg.q("SELECT id, trade_date, symbol, new_state FROM kairos_stage2_events ORDER BY id"),
        "sessions": pg.q(
            "SELECT trade_date, frozen, frozen_at, final_snapshot::text AS snap, created_at "
            "FROM kairos_stage2_sessions ORDER BY trade_date"
        ),
        "trades": pg.q("SELECT id, trade_date, symbol, status FROM kairos_trades ORDER BY id"),
    }


@pytest.mark.parametrize("window", [True, False])
@pytest.mark.parametrize("csv", [CSV_A, CSV_B], ids=["same_csv", "different_csv"])
def test_legacy_with_stage2_events_and_c3_is_409_and_untouched(pg, csv, window):
    _make_legacy(pg)
    _start_stage2(pg)
    before = _full_snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(csv, window=window)
    assert ei.value.code == "STAGE2_STARTED"
    assert ei.value.existing_upload["csv_sha256"] is None
    assert _full_snapshot(pg) == before


def test_legacy_frozen_session_is_409_and_snapshot_preserved(pg):
    _make_legacy(pg)
    pg.q(
        "UPDATE kairos_stage2_sessions SET frozen = TRUE, frozen_at = NOW(), "
        "final_snapshot = '[{\"symbol\": \"BULL1\"}]'::jsonb WHERE trade_date = :td", td=TD,
    )
    before = _full_snapshot(pg)
    for csv in (CSV_A, CSV_B):
        with pytest.raises(KairosUploadConflict) as ei:
            _persist(csv, window=True)
        assert ei.value.code == "STAGE2_STARTED" and ei.value.evidence["frozen_sessions"] == 1
    assert _full_snapshot(pg) == before


def test_legacy_with_trade_only_is_409(pg):
    _make_legacy(pg)
    pg.q(
        "INSERT INTO kairos_trades (trade_date, symbol, side, trade_type, entry_price) "
        "VALUES (:td, 'BULL1', 'BUY', 'PAPER', 101.0)", td=TD,
    )
    before = _full_snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(CSV_B, window=True)
    assert ei.value.code == "STAGE2_STARTED" and ei.value.evidence["trades"] == 1
    assert _full_snapshot(pg) == before


@pytest.mark.parametrize("csv", [CSV_A, CSV_B], ids=["same_csv", "different_csv"])
def test_legacy_without_stage2_after_window_is_409_and_untouched(pg, csv):
    """Unknown hash can't prove 'same file', so after 09:15 even an identical CSV is refused."""
    _make_legacy(pg, duplicate_rows=True)
    before = _full_snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(csv, window=False)
    assert ei.value.code == "DIFFERENT_CSV_EXISTS"
    assert _full_snapshot(pg) == before


def test_legacy_premarket_without_stage2_replace_keeps_audit_rows_and_history(pg):
    """Only write path for a legacy day: pre-09:15, zero Stage 2 evidence (normal replace rule)."""
    _make_legacy(pg, duplicate_rows=True)
    before = _full_snapshot(pg)
    res = _persist(CSV_B, window=True)
    assert res["outcome"] == UPLOAD_OUTCOME_REPLACED
    after = _full_snapshot(pg)
    old_ids = {u["id"] for u in before["uploads"]}
    kept = [u for u in after["uploads"] if u["id"] in old_ids]
    assert len(kept) == len(before["uploads"])  # legacy upload rows never deleted
    assert all(u["superseded"] for u in kept if u["trade_date"] == TD)
    assert [u for u in kept if u["trade_date"] == PREV] == [u for u in before["uploads"] if u["trade_date"] == PREV]
    for key in ("stocks", "sessions"):
        hist_before = [r for r in before[key] if r["trade_date"] == PREV]
        assert [r for r in after[key] if r["trade_date"] == PREV] == hist_before


def test_legacy_http_409_body_reports_existing_kept(pg):
    from fastapi.testclient import TestClient

    _make_legacy(pg)
    _start_stage2(pg)
    before = _full_snapshot(pg)
    with ExitStack() as st:
        for p in _service_mocks(_ist(9, 20)):
            st.enter_context(p)
        st.enter_context(mock.patch("backend.services.upstox_market_feed.set_priority_feed_provider_keys"))
        client = TestClient(_make_app())
        for csv in (CSV_A, CSV_B):
            r = client.post("/api/kairos/upload", files={"file": ("x.csv", csv, "text/csv")},
                            data={"trade_date": TD.isoformat()})
            assert r.status_code == 409, r.text
            d = r.json()["detail"]
            assert d["code"] == "STAGE2_STARTED"
            assert d["existing_upload"]["csv_sha256"] is None
            assert d["status"]["stage1"] == "EXISTING_KEPT" and d["status"]["session"] == "EXISTING_KEPT"
            assert d["stage2_evidence"]["events"] == 1
        assert _full_snapshot(pg) == before
        live = client.get(f"/api/kairos/live?trade_date={TD.isoformat()}").json()
    assert live["setup"]["csv_uploaded"] is True and live["setup"]["csv_sha256"] is None
