# KAIROS final staging quality gate — exclusive window + 10+10

| Field | Value |
|---|---|
| Date | 2026-12-16 (local / staging only) |
| Repo | `/Users/bipulsahay/TradeManthan` |
| Base production commit | `b576f69c` (`fix(kairos): stop candle write storm, bound freeze, reject late C4`) |
| Scope | Local code + isolated staging Postgres + isolated local uvicorn. **No commit, push, merge, deploy, production SSH, production CSV upload, live feed arm, KAIROS activation, or production DB.** |
| Requested cap | **10/side** (ranking and Stage 1 thresholds unchanged) |
| **Staging quality-gate verdict** | **PASS** |
| **KAIROS / production** | **NO-GO** |

Successful staging verification is **not** production deployment approval. Production deployment and live KAIROS activation remain **NO-GO** and require separate approval.

This run did **not**: connect to or modify production data; upload CSV to production; arm or activate live KAIROS; restart production; change production config; modify strategy rules, ranking, thresholds, C1–C4, or freeze time; commit; push; merge; deploy; or SSH to paperclip.

---

## 1. Environment identity and database target

### Host / process

| Item | Value |
|---|---|
| Machine | local macOS (`darwin 25.6.0`) |
| Python | 3.13.2 |
| Node | v18.20.8 |
| pytest | 7.4.3 |
| Git HEAD | `b576f69c` (unchanged; working tree dirty with exclusive-window work) |

### Database

| Check | Result |
|---|---|
| Data directory | `/tmp/kairos_pg_gate2a` |
| Binaries | `/tmp/pgsrv/pgserver/pginstall/bin` (PostgreSQL **16.2**) |
| Listen | **`127.0.0.1:55433` only** (`listen_addresses=127.0.0.1`) |
| `current_database()` | **`kairos_staging_local`** |
| `current_user` | `kairos` |
| `inet_server_addr()` | `127.0.0.1` |
| `inet_server_port()` | `55433` |
| Production URL used? | **No**. Process env `DATABASE_URL` / `KAIROS_STAGING_DATABASE_URL` were unset before identity checks. Local `.env` has **no** `DATABASE_URL`. Default `localhost/trademanthan` (port 5432) was closed and unused. |

Identity was re-checked before destructive staging setup, before PG tests, during isolated uvicorn, and after the run:

```text
kairos_staging_local|127.0.0.1/32|55433|kairos
IDENTITY_OK db=kairos_staging_local user=kairos addr=127.0.0.1/32 port=55433 listen=127.0.0.1
```

URLs used:

```bash
export KAIROS_STAGING_DATABASE_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local
export DATABASE_URL="$KAIROS_STAGING_DATABASE_URL"
export PYTHONPATH=/Users/bipulsahay/TradeManthan
```

macOS in this environment has no `timeout`/`gtimeout` binary. Blocking remote/log tails were not used. Local `psql`/`pytest`/`curl`-equivalent Python calls used process timeouts.

---

## 2. Code / fixture changes persisted in the repo

Working tree only. Nothing was committed.

| Item | Change |
|---|---|
| Gate 2A fixture | `docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py` no longer asserts `len(sel) == 12`. Selection is grounded in `CSV_A` qualifying candidates under cap 10: 8 bull + 7 bear = 15, `NEUT1` excluded. The `/tmp/kairos_pg_verify` copy is no longer required. |
| Tautological banner test | `test_03b` now calls `get_live_payload`. Added `test_03c` (no banner without upload / with candidates) and `test_03d` (uploaded staging session, zero qualify). |
| Frontend | `frontend/test_kairos_exclusive_dashboard.js` loads real `kairos.js` against `kairos.html` ids. |
| Isolated app | `scripts/kairos_isolated_staging_dashboard.py` — loopback uvicorn, staging identity guard, no scheduler, no live feed arm. |
| Freeze banner CSS | `.kr-freeze-banner { display:flex }` overrode `[hidden]`, so a NOT_DUE session still painted “DAILY SCAN COMPLETED – FROZEN”. Added `.kr-freeze-banner[hidden] { display:none !important; }` and bumped `kairos.css?v=12`. Freeze rules/time unchanged. |

Unrelated freeze SQL inputs such as `selected_bullish_count=6` in Gate 2A persist calls were left unchanged.

---

## 3. Exact commands

### Start / identity

```bash
/tmp/pgsrv/pgserver/pginstall/bin/pg_ctl -D /tmp/kairos_pg_gate2a status

/tmp/pgsrv/pgserver/pginstall/bin/psql -h 127.0.0.1 -p 55433 -U kairos -d kairos_staging_local \
  -c "SELECT current_database(), current_user, inet_server_addr(), inet_server_port(), version();"
```

Cluster was already running (PID 8157) from the prior staging verification. Listen remained loopback-only.

### Combined backend without staging URL (baseline)

```bash
python3 -m pytest \
  backend/test_kairos_exclusive_window.py \
  backend/test_kairos.py backend/test_kairos_stage2.py \
  backend/test_kairos_upload_remediation.py \
  backend/test_kairos_incident_20261216.py \
  backend/test_kairos_remediation.py \
  backend/test_ws_candle_writer.py \
  backend/test_upstox_market_feed_providers.py \
  backend/test_kairos_legacy_upload_protection.py \
  backend/test_kairos_advisory_lock_concurrency.py \
  backend/test_kairos_staging_lifecycle.py \
  backend/test_kairos_verification_hardening.py \
  backend/test_olh_candle_builder.py \
  backend/test_upstox_orderflow_history.py \
  -q -rs --tb=no
```

Result: **167 passed, 51 skipped, 0 failed** (218 collected). Skip delta vs the prior 50: +1 new staging-PG banner test (`test_03d`). The historical 49 PG skips remain.

### Previously skipped PG files, with staging URL

```bash
python3 -m pytest \
  backend/test_kairos_upload_remediation.py \
  backend/test_kairos_legacy_upload_protection.py \
  backend/test_kairos_advisory_lock_concurrency.py \
  backend/test_kairos_staging_lifecycle.py \
  backend/test_kairos_verification_hardening.py \
  -q --tb=line -rs
```

Result: **109 passed, 0 skipped, 0 failed**. Includes the historical **49** PG tests.

### Combined backend with staging URL

Same file set as above, with staging URLs exported.

Result: **217 passed, 1 skipped, 0 failed** (218 collected).

A first combined attempt was invalid because two pytest processes were started in parallel against the same staging cluster and deadlocked on `ensure_tables`. Those overlapping runs were discarded. Sequential re-run: **217 passed, 1 skipped, 0 failed**.

### Exclusive window / banner / Gate 2A / locks / frontend

```bash
python3 -m pytest backend/test_kairos_exclusive_window.py -v --tb=short -rs
# 22 passed

python3 -m pytest \
  backend/test_kairos_advisory_lock_concurrency.py \
  backend/test_kairos_staging_lifecycle.py::test_multi_process_advisory_lock_exclusive \
  backend/test_kairos_staging_lifecycle.py::test_multi_process_lock_release_allows_second \
  backend/test_kairos_verification_hardening.py::test_advisory_lock_exclusive_across_threads \
  backend/test_kairos_verification_hardening.py::test_advisory_unlock_allows_second_worker \
  -q --tb=line -rs
# 22 passed

python3 -m pytest \
  docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py \
  backend/test_kairos_exclusive_window.py::test_03d_uploaded_zero_qualify_session_live_payload_banner \
  -q --tb=line -rs
# 14 passed  (Gate 2A 13 + uploaded banner 1)

node --test frontend/test_kairos_setup_status.js \
  frontend/test_kairos_freeze_status.js \
  frontend/test_kairos_exclusive_dashboard.js
# 19 passed
```

### Isolated staging dashboard

```bash
PYTHONPATH=. \
DATABASE_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local \
KAIROS_STAGING_DATABASE_URL="$DATABASE_URL" \
python3 scripts/kairos_isolated_staging_dashboard.py
# binds 127.0.0.1:8000 only; identity-guarded; arm_ws=False; no KAIROS scheduler
```

Browser verification used `http://localhost:8000/kairos.html` (same origin as `kairos.js` localhost API base). `http://127.0.0.1:8000` is a different origin and was not used for UI evidence.

Qualification / threshold diff vs production commit:

```bash
git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py
# empty
```

In-process constants: `MAX_STAGE2_CANDIDATES_PER_SIDE=10`, `MIN_BID_ASK_QTY=1000.0`, `MIN_QTY_RATIO=20.0`, `STAGE2_FREEZE_HHMM=(9, 45)`.

---

## 4. Totals

| Suite | Passed | Skipped | Failed / error | Collected |
|---|---:|---:|---:|---:|
| Combined backend **without** staging URL | 167 | 51 | 0 | 218 |
| Previously skipped PG files **with** staging URL | 109 | 0 | 0 | 109 |
| Historical 49 PG tests (subset of the 109) | **49** | 0 | 0 | 49 |
| Combined backend **with** staging URL | **217** | **1** | **0** | 218 |
| Exclusive-window file | **22** | 0 | 0 | 22 |
| Concurrency / lock subset | **22** | 0 | 0 | 22 |
| Gate 2A PG remediation (repo fixture, cap-10 grounded) | **13** | 0 | 0 | 13 |
| Uploaded zero-qualify banner PG test | **1** | 0 | 0 | 1 |
| Frontend freeze + setup + exclusive dashboard JS | **19** | 0 | 0 | 19 |

### Combined backend file breakdown (with staging PG)

| File | Passed | Skipped | Failed |
|---|---:|---:|---:|
| `test_kairos.py` | 7 | 0 | 0 |
| `test_kairos_exclusive_window.py` | 22 | 0 | 0 |
| `test_kairos_stage2.py` | 14 | 1 | 0 |
| `test_kairos_upload_remediation.py` | 38 | 0 | 0 |
| `test_kairos_incident_20261216.py` | 23 | 0 | 0 |
| `test_kairos_remediation.py` | 17 | 0 | 0 |
| `test_kairos_legacy_upload_protection.py` | 10 | 0 | 0 |
| `test_kairos_advisory_lock_concurrency.py` | 18 | 0 | 0 |
| `test_kairos_staging_lifecycle.py` | 4 | 0 | 0 |
| `test_kairos_verification_hardening.py` | 39 | 0 | 0 |
| `test_ws_candle_writer.py` | 9 | 0 | 0 |
| `test_upstox_market_feed_providers.py` | 2 | 0 | 0 |
| `test_olh_candle_builder.py` | 11 | 0 | 0 |
| `test_upstox_orderflow_history.py` | 3 | 0 | 0 |
| **Total** | **217** | **1** | **0** |

Remaining skip: `test_kairos_stage2.py::test_replay_2026_12_11_hindpetro_techm_wipro_kalyankjil` — 11 Dec 2026 historical JSON fixture is not in the repo.

---

## 5. Banner evidence

`get_live_payload` is the live-payload builder.

| Case | Result |
|---|---|
| Mocked uploaded session, both sides empty | `qualified_banner == "NO QUALIFIED CANDIDATES"` |
| No upload | banner `None` |
| Upload with a bullish candidate | banner `None` |
| Staging PG upload of NEUT-only CSV (`NEUTA/B/C`) | selected rows `[]`; payload banner exactly `NO QUALIFIED CANDIDATES` |
| Frontend JS empty state | bull/bear tables and ops warn render `NO QUALIFIED CANDIDATES` |
| Isolated dashboard, zero-qualify upload | Bullish 0/10, Bearish 0/10, both tables and `#krOpsWarn` = `NO QUALIFIED CANDIDATES` |

---

## 6. Browser / isolated dashboard evidence

Isolated app: `scripts/kairos_isolated_staging_dashboard.py` on `127.0.0.1:8000`, staging PG only. Clock frozen. Live feed **not** armed. KAIROS scheduler **not** started.

`CSV_A` upload on staging: 8 bull + 7 bear selected (never padded). After a staging C3 drop of `BEAR1` and a C4 drop of `BEAR2`, displayed book was **8+6**.

### Window ON at frozen 09:16 IST

CDP read of `#krExclusiveBar` / tables:

| Field | Observed |
|---|---|
| Window | `ON 09:10–09:25` |
| Countdown | `540s` (09:16 → 09:25) |
| Selected | `8+6` |
| List | `BULL1`…`BULL8`, `BEAR3`…`BEAR7`, `BEAR2` |
| WS keys | `15` (in-process selected FUT keys published; live socket not armed) |
| Deferred | `relative_strength_scanner_10m` |
| Feed lag | `—` (no live frames) |
| Writes | `— / — c/s` (writer idle; live feed not armed) |
| Scheduler | `STOPPED` (isolated app does not start KAIROS scheduler) |
| C3/C4 | `C3−0 C4−1 BUY 0 SELL 0` |
| Contention | `feed=0 writer=0 restarts=1` |

Bullish heading `8/10`. Bearish heading `6/10 (top 6 of 7 Stage 1)` after the C3 drop. Symbols visible: BULL1–BULL8, BEAR2–BEAR7.

### Restoration after frozen 09:25 IST

| Field | Observed |
|---|---|
| Window | `OFF` |
| Countdown | `0s` |
| Deferred | `none` |
| Resume | `relative_strength_scanner_10m` ran once; `max_concurrent=1`; `backlog_storm=false` |
| Exclusive bar class | `is-active` cleared |

### Zero-qualify empty state

Ops warn and both empty tables: **`NO QUALIFIED CANDIDATES`**. After the CSS fix, freeze banner `hidden=true`, `display=none`, status `NOT_DUE`. Session row remained `frozen=false`.

Observation mode remained **OBSERVATION**. WS status **NOT ARMED**. Retry WS Arm was visible and was **not** clicked.

---

## 7. Qualification rules / thresholds vs `b576f69c`

`git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py` is **empty**.

| Constant / rule | Production `b576f69c` | Working tree |
|---|---|---|
| `MIN_BID_ASK_QTY` | `1000.0` | `1000.0` |
| `MIN_QTY_RATIO` | `20.0` | `20.0` |
| Ranking / C1–C4 / freeze 09:45 | unchanged | unchanged |
| `MAX_STAGE2_CANDIDATES_PER_SIDE` | 6 | **10** (intended) |

---

## 8. Unresolved limitations

| Item | Notes |
|---|---|
| Live 09:10–09:25 market session | Not run. Clock freeze + isolated app exercised real payload + UI. |
| Live Upstox feed | Not armed. Feed lag and write/commit rates stayed empty/`—`. WS keys were published in-process from selected FUT keys only. |
| KAIROS scheduler | Not started (activation forbidden). Dashboard scheduler field correctly showed `STOPPED`. |
| C3 telemetry on the exclusive bar | C3 drops leave the displayed selected list, so `c3_c4.dropped_c3` stayed 0 after `BEAR1` C3 drop. C4 drop remained visible (`C4−1`). |
| `kairos.js` localhost API base | Page must be opened as `http://localhost:8000`, not `http://127.0.0.1:8000`. |
| Historical 11-Dec replay fixture | Still skipped; file not in repo. |
| Isolated uvicorn | Stopped after verification. Staging Postgres left running on loopback `127.0.0.1:55433`. |
| Working tree | Exclusive-window work remains uncommitted, as required. |
| Parallel pytest on one staging cluster | Unsafe; sequential runs only. |

No strategy-rule, ranking, threshold, C1–C4, or freeze-time regression was found versus `b576f69c`.

---

## 9. PASS / FAIL / BLOCKED

| Gate | Verdict |
|---|---|
| Isolated staging Postgres identity `127.0.0.1:55433` / `kairos_staging_local` | **PASS** |
| Gate 2A fixture persisted in repo, grounded in qualifying candidates | **PASS** (13/13) |
| Zero-candidate banner via real `get_live_payload` + dashboard empty state | **PASS** |
| Isolated exclusive-window dashboard (ON/OFF, countdown, counts/symbols, telemetry fields, 09:25 restoration) | **PASS** |
| Historical 49 PG tests | **PASS** (49/49) |
| Combined backend with staging PG | **PASS** (217 passed, 1 fixture skip, 0 failed) |
| Exclusive window / 10+10 | **PASS** (22/22) |
| Concurrency / advisory locks | **PASS** (22/22) |
| Frontend unit tests | **PASS** (19/19) |
| Qualification rules vs `b576f69c` | **PASS** |
| Production deploy / live KAIROS | **NO-GO** |

**Overall staging quality gate: PASS.**

**Production deployment and live KAIROS activation remain NO-GO and require separate approval.**
