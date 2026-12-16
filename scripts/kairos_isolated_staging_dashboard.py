#!/usr/bin/env python3
"""Isolated local KAIROS dashboard against staging Postgres only.

Binds 127.0.0.1. Refuses any DB other than 127.0.0.1:55433 / kairos_staging_local.
Does not start production, live feed arm, KAIROS scheduler activation, or broker orders.

  PYTHONPATH=. python3 scripts/kairos_isolated_staging_dashboard.py
"""
from __future__ import annotations

import os
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Optional

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STAGING_URL = "postgresql://kairos@127.0.0.1:55433/kairos_staging_local"
HOST = "127.0.0.1"
PORT = 8000
TD = date(2026, 12, 16)


def _die(msg: str) -> None:
    print("STAGING_GUARD_FAIL:", msg, file=sys.stderr)
    raise SystemExit(2)


def assert_staging_identity(url: str = STAGING_URL) -> Dict[str, Any]:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    u = make_url(url)
    if u.host not in ("127.0.0.1", "localhost"):
        _die(f"refusing non-local host {u.host}")
    if int(u.port or 0) != 55433:
        _die(f"refusing port {u.port}")
    if u.database != "kairos_staging_local":
        _die(f"refusing database {u.database}")
    lowered = (url or "").lower()
    if "tradewithcto" in lowered or "amazonaws" in lowered or "paperclip" in lowered:
        _die("refusing production-looking URL")

    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as c:
            row = c.execute(
                text(
                    "SELECT current_database(), current_user, inet_server_addr()::text, "
                    "inet_server_port(), current_setting('listen_addresses')"
                )
            ).one()
    finally:
        engine.dispose()
    db, user, addr, port, listen = row
    if db != "kairos_staging_local":
        _die(f"current_database={db}")
    if not str(addr).startswith("127.0.0.1"):
        _die(f"inet_server_addr={addr}")
    if int(port) != 55433:
        _die(f"inet_server_port={port}")
    print(
        f"IDENTITY_OK db={db} user={user} addr={addr} port={port} listen={listen}",
        flush=True,
    )
    return {"db": db, "user": user, "addr": addr, "port": int(port), "listen": listen}


def _bind_staging_env() -> None:
    os.environ["DATABASE_URL"] = STAGING_URL
    os.environ["KAIROS_STAGING_DATABASE_URL"] = STAGING_URL
    os.environ.setdefault("KAIROS_OBSERVATION_ONLY", "true")
    os.environ["KAIROS_AUTO_BROKER_ORDERS"] = "false"


def seed_csv_a() -> Dict[str, Any]:
    from contextlib import ExitStack
    from unittest import mock

    from backend.services.kairos import persistence as pers
    from backend.services.kairos import service as svc
    from backend.test_kairos_upload_remediation import CSV_A, _ist, _service_mocks

    pers.ensure_tables()
    with ExitStack() as st:
        for p in _service_mocks(_ist(8, 55)):
            st.enter_context(p)
        return svc.process_csv_upload(
            raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="stg-dash"
        )


def seed_zero() -> Dict[str, Any]:
    from contextlib import ExitStack

    from backend.services.kairos import service as svc
    from backend.test_kairos_upload_remediation import _csv, _ist, _service_mocks

    csv_zero = _csv(
        [
            ("NEUTA", 50, 500, 600, 0.1),
            ("NEUTB", 80, 400, 400, -0.2),
            ("NEUTC", 90, 2500, 10, 0.0),
        ]
    )
    with ExitStack() as st:
        for p in _service_mocks(_ist(8, 55)):
            st.enter_context(p)
        return svc.process_csv_upload(
            raw_bytes=csv_zero, filename="zero.csv", trade_date=TD, request_id="stg-zero"
        )


def create_app():
    from fastapi import FastAPI
    from fastapi.responses import FileResponse
    from fastapi.staticfiles import StaticFiles
    import pytz

    import backend.routers.kairos as kr
    from backend.services.kairos import exclusive_window as ew
    from backend.services.kairos import service as svc

    IST = pytz.timezone("Asia/Kolkata")
    frozen = {"now": IST.localize(datetime(2026, 12, 16, 8, 50, 0))}

    def _clock():
        return frozen["now"]

    ew.set_clock(_clock)
    ew.set_sleep(lambda _s: None)

    app = FastAPI(title="KAIROS isolated staging dashboard")
    app.include_router(kr.router, prefix="/api")
    app.dependency_overrides[kr._auth_user] = lambda: SimpleNamespace(id=7, email="staging@local")

    public = ROOT / "frontend" / "public"

    @app.get("/scan/health")
    def health():
        ident = assert_staging_identity()
        return {"ok": True, "staging": True, "identity": ident}

    @app.get("/staging/identity")
    def identity():
        return assert_staging_identity()

    @app.post("/staging/clock")
    def set_clock(hh: int, mm: int, ss: int = 0):
        frozen["now"] = IST.localize(datetime(2026, 12, 16, hh, mm, ss))
        ew.set_clock(_clock)
        svc._now_ist = _clock  # type: ignore[method-assign]
        return {"ok": True, "now": frozen["now"].isoformat()}

    @app.post("/staging/seed-csv-a")
    def api_seed_a():
        assert_staging_identity()
        from sqlalchemy import text
        from backend.database import engine

        with engine.begin() as c:
            c.execute(
                text(
                    "TRUNCATE kairos_uploads, kairos_preopen_stocks, kairos_stage2_sessions, "
                    "kairos_stage2_events, kairos_trades RESTART IDENTITY CASCADE"
                )
            )
        return seed_csv_a()

    @app.post("/staging/seed-zero")
    def api_seed_zero():
        assert_staging_identity()
        from sqlalchemy import text
        from backend.database import engine

        with engine.begin() as c:
            c.execute(
                text(
                    "TRUNCATE kairos_uploads, kairos_preopen_stocks, kairos_stage2_sessions, "
                    "kairos_stage2_events, kairos_trades RESTART IDENTITY CASCADE"
                )
            )
        return seed_zero()

    @app.post("/staging/window/begin")
    def window_begin():
        # Never arm the live feed in this isolated process.
        return ew.begin_exclusive_window(now=frozen["now"], arm_ws=False)

    @app.post("/staging/window/defer-probe")
    def defer_probe():
        ran = {"n": 0}

        def scanner():
            ran["n"] += 1

        wrapped = ew.wrap_callable("relative_strength_scanner_10m", scanner)
        out = wrapped()
        return {"deferred": out, "ran": ran["n"], "ids": ew.deferred_job_ids()}

    @app.post("/staging/window/end")
    def window_end():
        return ew.end_exclusive_window(now=frozen["now"], resume=True, stagger=False)

    @app.post("/staging/mark-c3-drop")
    def mark_c3_drop(symbol: str = "BEAR1"):
        """Staging-only C3 telemetry seed. Does not change C3/C4 rules."""
        assert_staging_identity()
        from sqlalchemy import text
        from backend.database import engine

        with engine.begin() as c:
            c.execute(
                text(
                    "UPDATE kairos_preopen_stocks SET confirmation_3='FAIL', "
                    "stage2_state='DROPPED_CONFIRMATION_3', stage2_active=FALSE, evaluated_at=NOW() "
                    "WHERE trade_date=:td AND symbol=:s"
                ),
                {"td": TD, "s": symbol},
            )
        return {"ok": True, "symbol": symbol}

    @app.post("/staging/register-selected-ws-keys")
    def register_selected_ws_keys():
        """Publish selected FUT keys into in-process feed status. Does not arm the live socket."""
        assert_staging_identity()
        from backend.services.kairos.persistence import list_stocks_for_date
        from backend.services import upstox_market_feed as umf

        rows = list_stocks_for_date(TD, filtered_only=True, stage2_selected_only=True)
        keys = tuple(
            str(r.get("fut_instrument_key"))
            for r in rows
            if r.get("fut_instrument_key")
        )
        umf._PROVIDER_KEYS = dict(getattr(umf, "_PROVIDER_KEYS", {}) or {})
        umf._PROVIDER_KEYS["kairos"] = keys
        return {"ok": True, "keys": len(keys), "armed_live_feed": False}

    @app.get("/kairos.html")
    def kairos_page():
        return FileResponse(public / "kairos.html")

    app.mount("/", StaticFiles(directory=str(public), html=True), name="static")
    return app


def main() -> None:
    _bind_staging_env()
    assert_staging_identity()
    # Import DB-backed modules only after DATABASE_URL is the staging target.
    from backend.services.kairos import persistence as pers
    from backend.services.kairos import service as svc

    pers.ensure_tables()
    svc._now_ist = lambda: __import__("pytz").timezone("Asia/Kolkata").localize(  # type: ignore
        datetime(2026, 12, 16, 8, 50, 0)
    )
    import uvicorn

    uvicorn.run(create_app(), host=HOST, port=PORT, log_level="info")


if __name__ == "__main__":
    main()
