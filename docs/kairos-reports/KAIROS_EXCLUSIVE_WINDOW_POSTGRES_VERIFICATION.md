# KAIROS exclusive window — staging PostgreSQL verification

| Field | Value |
|---|---|
| Date | 2026-12-16 (local / staging only) |
| Repo | `/Users/bipulsahay/TradeManthan` |
| Working tree base | `b576f69c` (`fix(kairos): stop candle write storm, bound freeze, reject late C4`) |
| Scope | Local code + isolated staging Postgres. **No commit, push, merge, deploy, production SSH, CSV upload, KAIROS arm, live activation, or production DB.** |
| Production Gate 1 cap | 6/side |
| Requested cap | **10/side** (ranking and Stage 1 thresholds unchanged) |
| **Staging verification verdict** | **PASS** |
| **KAIROS / production** | **NO-GO** |

Successful staging verification is **not** production deployment approval. KAIROS remains **NO-GO**. Commit, push, deploy, and live activation each need separate approval.

This run did **not**: connect to or modify production data; upload CSV to production; arm or activate live KAIROS; restart production; change production config; modify strategy rules, ranking, or thresholds; commit; push; merge; deploy; or SSH to paperclip.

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

### Database (reused leftover cluster from earlier Gate 2A sessions)

The cluster at `/tmp/kairos_pg_gate2a` was present and **stopped**. It was started for this verification only.

| Check | Result |
|---|---|
| Data directory | `/tmp/kairos_pg_gate2a` |
| Binaries | `/tmp/pgsrv/pgserver/pginstall/bin` (PostgreSQL **16.2**) |
| Listen | **`127.0.0.1:55433` only** (`listen_addresses=127.0.0.1`) |
| `current_database()` | **`kairos_staging_local`** (name contains `staging`) |
| `current_user` | `kairos` |
| `inet_server_addr()` | `127.0.0.1` |
| `inet_server_port()` | `55433` |
| Other DBs on cluster | `postgres`, `template0`, `template1` |
| Production URL used? | **No**. Process env `DATABASE_URL` / `KAIROS_STAGING_DATABASE_URL` were unset before the run. Local `.env` has **no** `DATABASE_URL`. |
| Default app URL `localhost/trademanthan` used? | **No**. Both URLs were set to the staging target after the identity guard. |

Identity guard (refuses non-local hosts and DB names without `staging`/`test`):

```text
guard: host=127.0.0.1 port=55433 db=kairos_staging_local user=kairos
IDENTITY_OK
kairos_staging_local|127.0.0.1/32|55433|kairos
```

After tests, identity was re-checked and still `kairos_staging_local` on `127.0.0.1:55433`. Tables created/truncated by the suite: `kairos_uploads`, `kairos_preopen_stocks`, `kairos_stage2_sessions`, `kairos_stage2_events`, `kairos_trades`.

URLs used for the PG run:

```bash
export KAIROS_STAGING_DATABASE_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local
export DATABASE_URL="$KAIROS_STAGING_DATABASE_URL"
export PYTHONPATH=/Users/bipulsahay/TradeManthan
```

`DATABASE_URL` was pointed at the same staging DB so `test_kairos_verification_hardening.py` advisory-lock cases (`_db_available()` → app `SessionLocal`) would run against isolated local Postgres, not the default `trademanthan` database.

The PG tests themselves also assert:

- host in (`127.0.0.1`, `localhost`)
- database name contains `staging` or `test`

---

## 2. Exact commands

### Start / identity

```bash
/tmp/pgsrv/pgserver/pginstall/bin/pg_ctl -D /tmp/kairos_pg_gate2a \
  -o "-p 55433 -k /tmp -c listen_addresses=127.0.0.1 -c max_connections=200" \
  -l /tmp/kairos_pg_gate2a.log -w start

/tmp/pgsrv/pgserver/pginstall/bin/psql -h 127.0.0.1 -p 55433 -U kairos -d kairos_staging_local \
  -c "SELECT current_database(), current_user, inet_server_addr(), inet_server_port(), version();"
```

### Baseline without staging URL (reproduce the 50 skips)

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

Result: **166 passed, 50 skipped, 0 failed** (216 collected). Matches the exclusive-window implementation report.

### Previously skipped PG files, with staging URL

```bash
python3 -m pytest \
  backend/test_kairos_upload_remediation.py \
  backend/test_kairos_legacy_upload_protection.py \
  backend/test_kairos_advisory_lock_concurrency.py \
  backend/test_kairos_staging_lifecycle.py \
  backend/test_kairos_verification_hardening.py \
  -v --tb=short -rs
```

Result: **109 passed, 0 skipped, 0 failed**.

### Combined backend (same file set as the exclusive-window report)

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
  -v --tb=short -rs
```

Result: **215 passed, 1 skipped, 0 failed**.

### Frontend

```bash
node --test frontend/test_kairos_setup_status.js frontend/test_kairos_freeze_status.js
```

Result: **16 passed, 0 failed**.

### Extra freeze / writer evidence on real PG

Unmodified historical file (fixture still expects the old 6+6 book):

```bash
python3 -m pytest docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py -v --tb=short -rs
```

Result: **2 passed, 11 errors** (setup `assert len(sel) == 12`; CSV_A now selects 8+7=15 under cap 10).

Re-run from a `/tmp` copy with the seed count updated to 15 (repo file untouched):

```bash
python3 -m pytest /tmp/kairos_pg_verify/test_gate2a_pg_remediation_cap10.py -v --tb=short
```

Result: **13 passed, 0 failed**.

### Qualification / threshold diff vs production commit

```bash
git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py
git diff b576f69c -- backend/services/kairos/config.py
git show b576f69c:backend/services/kairos/config.py
```

---

## 3. Previously skipped tests and individual outcomes

Without `KAIROS_STAGING_DATABASE_URL`, **50** tests skipped:

- **49** staging-Postgres cases (`Set KAIROS_STAGING_DATABASE_URL …` or `Postgres not available …`)
- **1** historical fixture skip (`backend/test_kairos_stage2.py::test_replay_2026_12_11_hindpetro_techm_wipro_kalyankjil` — `backend/tests/fixtures/kairos_2026_12_11_replay.json` not in the repo; not a Postgres test)

Against isolated staging PG, **all 49 PG tests PASSED**. The fixture skip remains.

### 3.1 `test_kairos_upload_remediation.py` (17)

| Test | Outcome |
|---|---|
| `test_pg_concurrent_cold_ensure_tables_does_not_deadlock[ensure_tables]` | PASS |
| `test_pg_concurrent_cold_ensure_tables_does_not_deadlock[_ensure_tables_locked]` | PASS |
| `test_pg_first_upload_creates_stage1_and_session_atomically` | PASS |
| `test_pg_same_csv_is_idempotent_no_writes` | PASS |
| `test_pg_same_csv_after_stage2_started_keeps_c3_c4_and_events` | PASS |
| `test_pg_different_csv_after_stage2_started_is_conflict_and_nothing_changes` | PASS |
| `test_pg_different_csv_after_window_closed_is_conflict` | PASS |
| `test_pg_different_csv_premarket_without_stage2_replaces_safely` | PASS |
| `test_pg_frozen_session_is_never_replaced` | PASS |
| `test_pg_legacy_unhashed_upload_with_stage2_is_protected` | PASS |
| `test_pg_concurrent_duplicate_uploads_create_exactly_one` | PASS |
| `test_pg_unique_index_allows_only_one_active_hashed_upload_per_day` | PASS |
| `test_pg_replace_refused_while_stage2_cycle_lock_held` | PASS |
| `test_pg_replace_refused_while_other_worker_holds_cycle_lock` | PASS |
| `test_pg_upload_lock_timeout_reports_in_progress` | PASS |
| `test_pg_service_end_to_end_idempotent_then_protected` | PASS |
| `test_pg_http_upload_then_ws_arm_with_persisted_keys_and_live_reconcile` | PASS |

`CSV_A` is 8 bull / 7 bear. Under cap 10 the PG end-to-end tests now expect **8+7 / 15 selected**, not the old 6+6 / 12. That is the never-pad rule.

### 3.2 `test_kairos_legacy_upload_protection.py` (10)

| Test | Outcome |
|---|---|
| `test_legacy_with_stage2_events_and_c3_is_409_and_untouched[same_csv-True]` | PASS |
| `test_legacy_with_stage2_events_and_c3_is_409_and_untouched[same_csv-False]` | PASS |
| `test_legacy_with_stage2_events_and_c3_is_409_and_untouched[different_csv-True]` | PASS |
| `test_legacy_with_stage2_events_and_c3_is_409_and_untouched[different_csv-False]` | PASS |
| `test_legacy_frozen_session_is_409_and_snapshot_preserved` | PASS |
| `test_legacy_with_trade_only_is_409` | PASS |
| `test_legacy_without_stage2_after_window_is_409_and_untouched[same_csv]` | PASS |
| `test_legacy_without_stage2_after_window_is_409_and_untouched[different_csv]` | PASS |
| `test_legacy_premarket_without_stage2_replace_keeps_audit_rows_and_history` | PASS |
| `test_legacy_http_409_body_reports_existing_kept` | PASS |

### 3.3 `test_kairos_advisory_lock_concurrency.py` (18)

| Test | Outcome |
|---|---|
| `test_unlock_really_releases_on_server[81452001]` | PASS |
| `test_unlock_really_releases_on_server[81452002]` | PASS |
| `test_held_lock_cannot_be_reentered_through_the_app_pool[81452001]` | PASS |
| `test_held_lock_cannot_be_reentered_through_the_app_pool[81452002]` | PASS |
| `test_repeated_cycles_always_reacquire_and_never_leak` | PASS |
| `test_other_worker_excluded_while_held_and_admitted_after_unlock` | PASS |
| `test_in_process_threads_get_exactly_one_holder` | PASS |
| `test_nested_cycle_then_freeze_locks_do_not_block_or_leak` | PASS |
| `test_lock_survives_dead_backend_and_unlock_does_not_raise` | PASS |
| `test_lock_connections_do_not_consume_app_pool` | PASS |
| `test_sequential_1m_cycles_are_never_skipped` | PASS |
| `test_concurrent_1m_cycles_run_exactly_once` | PASS |
| `test_cycle_excluded_while_other_worker_runs_cycle` | PASS |
| `test_concurrent_freeze_triggers_freeze_exactly_once` | PASS |
| `test_cycle_at_cutoff_nests_freeze_and_releases_both` | PASS |
| `test_upload_replace_not_falsely_refused_after_cycles_ran` | PASS |
| `test_upload_replace_refused_while_cycle_or_freeze_running_in_process[81452001]` | PASS |
| `test_upload_replace_refused_while_cycle_or_freeze_running_in_process[81452002]` | PASS |

### 3.4 `test_kairos_staging_lifecycle.py` (2 PG)

| Test | Outcome |
|---|---|
| `test_multi_process_advisory_lock_exclusive` | PASS |
| `test_multi_process_lock_release_allows_second` | PASS |

### 3.5 `test_kairos_verification_hardening.py` (2 PG)

| Test | Outcome |
|---|---|
| `test_advisory_lock_exclusive_across_threads` | PASS |
| `test_advisory_unlock_allows_second_worker` | PASS |

### 3.6 Remaining non-PG skip

| Test | Outcome | Reason |
|---|---|---|
| `test_kairos_stage2.py::test_replay_2026_12_11_hindpetro_techm_wipro_kalyankjil` | SKIPPED | 11 Dec 2026 historical fixture not available |

---

## 4. Totals

| Suite | Passed | Skipped | Failed / error | Collected |
|---|---:|---:|---:|---:|
| Combined backend **without** staging URL (baseline) | 166 | 50 | 0 | 216 |
| Previously skipped PG files **with** staging URL | 109 | 0 | 0 | 109 |
| Combined backend **with** staging URL | **215** | **1** | **0** | 216 |
| Exclusive-window file | 20 | 0 | 0 | 20 |
| PG integration (the 49 previously skipped) | **49** | 0 | 0 | 49 |
| Concurrency / lock subset (advisory 18 + multiprocess 2 + hardening 2) | **22** | 0 | 0 | 22 |
| Frontend freeze + setup JS | **16** | 0 | 0 | 16 |
| Gate 2A PG remediation, unmodified fixture (`len(sel)==12`) | 2 | 0 | 11 errors | 13 |
| Gate 2A PG remediation, `/tmp` seed count 15 | **13** | 0 | 0 | 13 |

### Combined backend file breakdown (with staging PG)

| File | Passed | Skipped | Failed |
|---|---:|---:|---:|
| `test_kairos.py` | 7 | 0 | 0 |
| `test_kairos_exclusive_window.py` | 20 | 0 | 0 |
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
| **Total** | **215** | **1** | **0** |

---

## 5. Remaining skipped / failed with reasons

| Item | Status | Reason |
|---|---|---|
| `test_replay_2026_12_11_hindpetro_techm_wipro_kalyankjil` | SKIPPED | Historical JSON fixture is not in the repo. Same skip as prior Gate 2A / exclusive-window runs. |
| Unmodified `raw/gate2a/test_gate2a_pg_remediation.py` (11 tests) | ERROR at setup | Fixture still asserts `len(selected) == 12` (old 6+6). Under cap 10, `CSV_A` selects **15** (8+7). Not a product assertion failure. |
| Same 11 tests after `/tmp` seed-count update | PASS | Freeze / lock / write-once / writer behaviour on real staging PG still holds with the 15-name book. |
| Browser / live dashboard | NOT RUN | Local-only verification; production was not restarted. Frontend JS unit tests 16/16. Dashboard telemetry verified by exclusive-window snapshot test + HTML/JS inspection. |
| Live 09:10–09:25 session | NOT RUN | Would require a market session and production/staging app process. Scheduler/window behaviour is covered by unit tests with a frozen clock. |

No combined-suite test **failed**.

---

## 6. Qualification rules / thresholds vs `b576f69c`

`git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py` is **empty**.

Production (`b576f69c`) and working tree both have:

| Constant / rule | Production `b576f69c` | Working tree |
|---|---|---|
| `MIN_BID_ASK_QTY` | `1000.0` | `1000.0` |
| `MIN_QTY_RATIO` | `20.0` | `20.0` |
| Bullish rule | `pct_change > 0` and `best_bid_qty > MIN_BID_ASK_QTY` and (`qty_ratio_infinite` or `qty_ratio > MIN_QTY_RATIO`) | unchanged (`csv_processor.classify_row`) |
| Ranking | `qty_ratio_infinite` DESC, `qty_ratio` DESC, symbol ASC | unchanged (`engine.rank_stage1_candidates`) |
| C1–C4 / official candles / `C4_DETECTION_GRACE_SEC=120` | unchanged | unchanged |
| `STAGE2_FREEZE_HHMM` | `(9, 45)` | `(9, 45)` |
| `EXIT_MONITOR_INTERVAL_SEC` | `30` | `30` |
| Observation default | `KAIROS_OBSERVATION_ONLY` default true; auto broker orders off | same (`observation True`, `auto False` in this process) |
| `MAX_STAGE2_CANDIDATES_PER_SIDE` | **6** | **10** (intended exclusive-window / 10+10 change) |
| `FREEZE_MAX_SYMBOLS` | 24 | **32** (10+10 + active-trade keys) |
| `KAIROS_WS_KEY_TARGET` | n/a on production commit | **20** |

In-process classify checks on the working tree:

- bid 1001, ratio 21, pct +1 → `BULLISH`
- bid 1000 (not `> 1000`) → `NONE`
- ratio 20 (not `> 20`) → `NONE`

---

## 7. Required verification items

| # | Requirement | Evidence | Result |
|---|---|---|---|
| 1 | Defer window 09:10–09:25; scheduler stays up; non-critical jobs deferred | `EXCLUSIVE_WINDOW_START/END_HHMM`; `test_05_*` defers `relative_strength_scanner_10m` and coalesces repeats; `test_05b` lists exempt vs defer; `install_job_guards` in `backend/main.py` wraps jobs after schedulers start | **PASS** |
| 2 | 10+10 cap, ranking preserved | `MAX_STAGE2_CANDIDATES_PER_SIDE == 10`; `test_01` selects top 10/side from 14/13 with Stage 1 rank order; in-process 14/13 → 10+10 `BULL01`…`BULL10` | **PASS** |
| 3 | Never pad to 10 | `test_02` 4+3 stays 4+3; `CSV_A` 8+7 stays 8+7; stage2 test now expects 8 selected when only 8 qualify | **PASS** |
| 4 | C3 replenishment never beyond 10/side | `promote_c3` loop breaks at `MAX_STAGE2_CANDIDATES_PER_SIDE`; `test_12` fill with `max_per_side=10` yields 10 displayed after dropping `BULL02` and promoting `BULL11`; in-process replenish length 10 | **PASS** |
| 5 | Zero qualify → **NO QUALIFIED CANDIDATES** | `test_03` selects nothing; `get_live_payload` sets `qualified_banner = "NO QUALIFIED CANDIDATES"` when upload exists and both sides empty; `kairos.js` empty-state and ops warn use that string. (`test_03b` itself is a tautology; payload/UI code is the real evidence.) | **PASS** |
| 6 | One WS owner | `OWNER = "kairos_exclusive_window"`; `begin_exclusive_ws_window(owner=…)`; non-owner subscribe changes increment `deferred_changes` (`test_07b`) | **PASS** |
| 7 | KAIROS selected FUT ≤ 20 | `KAIROS_WS_KEY_TARGET = 20`; arm path truncates selected keys; `test_04` / `test_15` keep 20 KAIROS FUT keys. After truncation, **active-trade** FUT keys may still be appended for independent exit monitoring (existing behaviour). | **PASS** |
| 8 | Essential consumers kept | `ESSENTIAL_FEED_PROVIDERS = ("kairos", "open_low_high")`; exclusive universe keeps OLH keys + `NSE_INDEX`; `test_04` keeps OLH EQ/INDEX and drops MomentX / base F&O | **PASS** |
| 9 | No unnecessary feed restart | identical live universe is a no-op (`test_07`); exclusive begin prefers incremental apply; non-owner changes deferred rather than restarting (`test_07b`) | **PASS** |
| 10 | 09:25 stagger, no backlog storm | `end_exclusive_window(..., stagger=True)`; `RESUME_MAX_CONCURRENT=1`; `RESUME_BATCH_GAP_SEC=8`; OLH catch-up first (`test_10`); serial max concurrent 1 (`test_11`) | **PASS** |
| 11 | Dashboard telemetry | `exclusive_window` payload + `#krExclusiveBar` fields: ON/OFF, seconds to 09:25, selected counts/list, WS keys, deferred jobs, feed lag, write/commit rates, scheduler, C3/C4, contention. `test_dashboard_snapshot_has_required_fields` | **PASS** |
| 12 | Health + independent exit continue in-window | `test_06`: health, pool watchdog, `kairos_1m_cycle`, `kairos_exit_monitor` run; exit interval still 30s | **PASS** |
| 13 | Freeze 09:45 + observation unchanged | `test_13`; freeze jobs exempt; PG concurrent freeze exactly-once PASS; Gate 2A freeze SQL 13/13 after cap-10 seed | **PASS** |

Exclusive-window file: **20/20 PASS**.

---

## 8. Regressions / risks

| Risk | Notes |
|---|---|
| Gate 2A evidence fixture still expects 12 selected rows | Unmodified file errors at setup after the 6→10 cap. Product tests were updated (`CSV_A` 8+7). Follow-up: change that fixture assert to `<= 20` or `15` for `CSV_A`. Not done in this verification (no extra code edits requested beyond the report). |
| `test_03b_live_payload_banner_constant` is tautological | Banner requirement is still met by `service.get_live_payload` and `kairos.js`; a stronger test would call the payload builder. |
| `test_f_confirmation_3_replenishment_no_duplicates_max_six` still passes `max_per_side=6` | Function-level test of replenishment mechanics. Live cap is 10 via `MAX_STAGE2_CANDIDATES_PER_SIDE`. Exclusive-window `test_12` covers replenishment at 10. |
| OLH Phase A deferred until 09:25 | Morning OLH cards will print later than the historical 09:20 time. Catch-up is first in the resume batch. |
| OLH FUT keys stay subscribed | Exclusive universe can exceed 20 keys when OLH has registered FUTs. KAIROS **selected** FUT count remains ≤20. |
| Active-trade FUT keys appended after the 20-key truncate | Needed so independent exit monitoring keeps ticks. Selected Stage 2 set is still capped. |
| `CREATE TABLE` default `max_per_side` 10 | Existing production rows keep stored values. No production `ALTER` was run. |
| Unknown scheduler jobs deferred by default | Safer for KAIROS; a new critical job must be listed exempt. |
| Frontend exclusive-window UI not covered by JS unit tests | 16 existing freeze/setup tests pass. No browser pass against a running app. |
| Unrelated dirty file `docs/PAPERCLIP_DEPLOY.md` | Present before this verification; not part of exclusive-window behaviour. |
| This work is undeployed | Production still runs `b576f69c` without the exclusive window / 10+10 cap. |

No strategy-rule, ranking, or threshold regression was found versus `b576f69c`.

---

## 9. PASS / FAIL / BLOCKED

| Gate | Verdict |
|---|---|
| Isolated staging Postgres identity | **PASS** |
| Previously skipped 49 PG tests | **PASS** (49/49) |
| Combined backend with staging PG | **PASS** (215 passed, 1 fixture skip, 0 failed) |
| Exclusive window / 10+10 / feed / scheduler / freeze / exit | **PASS** (20/20 exclusive-window + supporting suites) |
| Concurrency / advisory locks on real PG | **PASS** (22/22) |
| Frontend unit tests | **PASS** (16/16) |
| Qualification rules vs `b576f69c` | **PASS** (engine + csv_processor unchanged; thresholds unchanged; cap 6→10 intended) |
| Required exclusive-window items (§7) | **PASS** |
| Unmodified Gate 2A evidence file | **BLOCKED** on stale `len(sel)==12` fixture; re-run with seed 15 **PASS** 13/13 |
| Production deploy / live KAIROS | **NO-GO** |

**Overall staging verification: PASS.**

**KAIROS remains NO-GO.** Successful staging verification is **not** production deployment approval. Commit, push, deploy, and live activation each need separate approval.

Local staging cluster was left running on `127.0.0.1:55433` after this verification (`pg_ctl` PID at start: 8157). It is loopback-only and is not production.
