"""Gate 2A: run the NEW ensure_tables() + 16-Dec /live read path on a LOCAL restore of the
incident pg_dump. Refuses anything but a local *_test / *staging* database.

    KAIROS_RESTORE_DB_URL=postgresql://kairos@127.0.0.1:55433/kairos_restore_test \
    DATABASE_URL=$KAIROS_RESTORE_DB_URL PYTHONPATH=. python3 \
      docs/kairos-reports/2026-12-16/raw/gate2a/migration_rehearsal_on_restored_backup.py
"""
from __future__ import annotations

import json
import os
from datetime import date

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

URL = os.environ["KAIROS_RESTORE_DB_URL"]
u = make_url(URL)
assert u.host in ("127.0.0.1", "localhost"), "local restore DB only"
assert any(t in (u.database or "") for t in ("staging", "test")), "refusing non-test database"

from backend.services.kairos import persistence as pers  # noqa: E402
from backend.services.kairos import service as svc  # noqa: E402

TABLES = ["kairos_stage2_sessions", "kairos_preopen_stocks", "kairos_stage2_events", "kairos_uploads", "kairos_trades"]
TD = date(2026, 12, 16)
eng = create_engine(URL)


def cols(c, t):
    return [r[0] for r in c.execute(text(
        "SELECT column_name FROM information_schema.columns WHERE table_name=:t ORDER BY ordinal_position"), {"t": t})]


def fingerprint(c, t, columns):
    collist = ", ".join(f'"{x}"' for x in columns)
    q = f"SELECT count(*), md5(coalesce(string_agg(r::text, '|' ORDER BY r::text), '')) FROM (SELECT {collist} FROM {t}) r"
    n, h = c.execute(text(q)).one()
    return int(n), h


with eng.connect() as c:
    c.execute(text("SET TimeZone='UTC'"))
    before_cols = {t: cols(c, t) for t in TABLES}
    before = {t: fingerprint(c, t, before_cols[t]) for t in TABLES}
    sess_before = dict(c.execute(text("SELECT * FROM kairos_stage2_sessions WHERE trade_date=:d"), {"d": TD}).mappings().one())

SL = sessionmaker(bind=eng, autocommit=False, autoflush=False, expire_on_commit=False)
pers.SessionLocal = SL
svc.SessionLocal = SL
pers._tables_ready = False
pers.ensure_tables()
pers._tables_ready = False
pers.ensure_tables()  # idempotent second run

with eng.connect() as c:
    c.execute(text("SET TimeZone='UTC'"))
    after_cols = {t: cols(c, t) for t in TABLES}
    after = {t: fingerprint(c, t, before_cols[t]) for t in TABLES}
    added = {t: [x for x in after_cols[t] if x not in before_cols[t]] for t in TABLES}
    removed = {t: [x for x in before_cols[t] if x not in after_cols[t]] for t in TABLES}

# 16-Dec read path with the NEW code at the real wall clock (after close): must not freeze.
live = svc.get_live_payload(trade_date=TD)
with eng.connect() as c:
    sess_after = dict(c.execute(text("SELECT * FROM kairos_stage2_sessions WHERE trade_date=:d"), {"d": TD}).mappings().one())
    n_after = {t: c.execute(text(f"SELECT count(*) FROM {t}")).scalar() for t in TABLES}

orig_keys = [k for k in sess_before]
fz = live.get("stage2_session") or {}
report = {
    "existing_data_unchanged": {t: before[t] == after[t] for t in TABLES},
    "row_counts": {t: before[t][0] for t in TABLES},
    "row_counts_after_live_read": n_after,
    "columns_added": added,
    "columns_removed": removed,
    "session_1612_original_columns_unchanged": all(sess_before[k] == sess_after[k] for k in orig_keys if k != "updated_at"),
    "session_1612_updated_at_unchanged": sess_before["updated_at"] == sess_after["updated_at"],
    "session_1612_frozen_after_live_read": sess_after["frozen"],
    "live_freeze_status": fz.get("freeze_status"),
    "live_freeze_failure_reason": fz.get("freeze_failure_reason"),
    "live_frozen": fz.get("frozen"),
}
print(json.dumps(report, indent=1, default=str))
