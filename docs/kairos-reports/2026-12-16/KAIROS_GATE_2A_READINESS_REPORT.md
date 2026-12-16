# TWCTO KAIROS — Gate 2A: Staging Verification and Deployment Prep

**Date:** 16-Dec-2026, written ~21:00 IST
**Reference:** `KAIROS_RECOVERY_AND_REMEDIATION_FINAL.md` (same folder)
**Production commit / image:** `ddf728c0` / app `sha256:d39d38bb…`, nginx `sha256:d88e79bb…`
**Evidence folder:** `raw/gate2a/`

## Verdict

**READY for Gate 2B approval.** Every test and deployment prerequisite passed.

One decision is needed at approval time. The brief says "restart only app". The scripted `REBUILD=1` deploy recreates **app and nginx**, and nginx has to be recreated to ship the frontend polling fix (see section 8.1). Postgres and Redis are not touched.

### What was and was not done in Gate 2A

| Forbidden action | Done? |
|---|---|
| Restart production | No |
| Commit or push | No |
| Deploy, or `REBUILD=0` | No |
| Upload or arm KAIROS | No |
| Change OBSERVATION mode or auto orders | No (both env vars still unset, so the defaults apply: observation on, auto orders off) |
| Modify the 16-Dec session | No (still `frozen=f` at 20:52 IST) |
| Kill production Postgres connections | No |

Production access was read-only only:
- `ls` and `sha256sum` on the backup;
- `docker inspect` and `md5sum` inside the containers;
- `SELECT`s inside `BEGIN TRANSACTION READ ONLY` with `statement_timeout = 20 s`.

Uncommitted remediation work is intact. `git diff --stat` is the same before and after (12 files, +2058/−745). No stash was used. The two temporary worktrees under `/tmp` were removed.

---

## 1. PASS/FAIL summary

| # | Test or prerequisite | Result | Evidence |
|---|---|---|---|
| 1 | Postgres-dependent backend tests on a real, isolated PostgreSQL 16 | **PASS** | 49 of 49 PG tests pass. Suite total: 193 passed, 1 skipped (§2). |
| 2 | Tests refuse production hosts | **PASS** | The `pg` fixture asserts the host is `127.0.0.1`/`localhost` and the DB name contains "staging" or "test". `DATABASE_URL` was set explicitly to the staging DB. `.env` has no `DATABASE_URL`, and nothing listens on local 5432 (no tunnel). |
| 3 | New remediation SQL and freeze behaviour on real PG (13 Gate 2A evidence tests) | **PASS** | 13 of 13 (§2.3) |
| 4 | No new failures vs production `ddf728c0` (full backend suite, 151 files) | **PASS** | The same 15 failing test IDs on both trees; 0 new, 0 fixed (§3) |
| 5 | The four previously reported failures explained | **PASS** | 3 reproduce on `ddf728c0` (pre-existing). 1 only fails in the old `/tmp/kfvenv` environment (§3). |
| 6 | Backup checksums (server and local mirror) | **PASS** | `sha256sum -c` OK for all 10 files on both, plus the log extract (§4) |
| 7 | Backup restore integrity (throwaway local DB) | **PASS** | `pg_restore --exit-on-error` OK. Counts 7 / 1308 / 109 / 9 / 0. 16-Dec CSVs regenerated from the restore are **byte-identical** (SHA-256) (§4). |
| 8 | Additive migration on restored production data | **PASS** | 10 columns added and none removed; existing rows hash-identical; idempotent on a second run (§4.3) |
| 9 | New code leaves 16-Dec alone | **PASS** | After a `/live` read on the restored DB: still `frozen=f`, `updated_at` unchanged, shown as `FAILED — MISSED` (§4.3) |
| 10 | 180-PARTIAL storm sim (in-memory, the original script) | **PASS** | Old 18,706 writes/s and commits/s; new 105 writes/s and 1.7 commits/s (§5) |
| 11 | 180-PARTIAL storm sim on real PG with feed latency | **PASS** | Storm phase old: 2.0 s per frame, lag 75 s and growing. New: 4.5 ms per frame, lag 0 (§5) |
| 12 | Freeze timeout (bounded final evaluation) | **PASS** | §6 |
| 13 | Advisory lock always released | **PASS** | §6 |
| 14 | Honest `frozen_at` / `freeze_on_time` | **PASS** | §6 |
| 15 | Late C4 rejection | **PASS** | §6 |
| 16 | Exit monitoring independent of the freeze | **PASS** | §6 |
| 17 | KAIROS qualification rules and thresholds unchanged | **PASS** | §7.2 |
| 18 | Review of every changed file, lints, `py_compile`, JS parse | **PASS** | §7 |
| 19 | Commit set self-contained (only the listed files overlaid on clean `ddf728c0`) | **PASS** | 193 passed / 1 skipped on PG; frontend 22/22; `backend.main` imports with 26 KAIROS routes |
| 20 | Frontend tests | **PASS** | 22 of 22 (`node --test`) |
| 21 | Deploy-path preconditions (as of 20:54 IST) | **PASS** | `origin/main` = `ddf728c0`; `twcto_docker` remote `main` = server checkout `40deff90`; currently outside the 08:45–09:50 guard window |
| 22 | Restart scope "app only" | **DECISION** | Not compatible with shipping the frontend fix, and risky with nginx's static upstream (§8.1). Recommended: scripted app + nginx recreate. |

---

## 2. PostgreSQL tests

### 2.1 Environment
- Throwaway PostgreSQL **16.2** (arm64): `/tmp/pgsrv/pgserver/pginstall/bin`, data directory `/tmp/kairos_pg_gate2a`, `127.0.0.1:55433`, trust auth, listening on loopback only.
- Databases used:
  - `kairos_staging_local` for the tests;
  - `kairos_restore_test` for the backup restore.
- `DATABASE_URL` and `KAIROS_STAGING_DATABASE_URL` were both set to `postgresql://kairos@127.0.0.1:55433/kairos_staging_local`. System `python3` 3.13.2 with SQLAlchemy 2.0.43.

### 2.2 Counts — "the 50 skipped" is 49 PG tests plus 1 fixture skip

| Run | Passed | Skipped | Failed |
|---|---|---|---|
| No DB (the reproduced baseline) | 144 | 50 | 0 |
| **Real staging PG** | **193** | **1** | **0** |

Breakdown of the 49 PG-dependent tests, all passing:

| File | PG tests |
|---|---|
| `test_kairos_advisory_lock_concurrency.py` | 18 |
| `test_kairos_upload_remediation.py` | 17 |
| `test_kairos_legacy_upload_protection.py` | 10 |
| `test_kairos_staging_lifecycle.py` (multi-process locks) | 2 |
| `test_kairos_verification_hardening.py` (thread locks) | 2 |

The one remaining skip is `test_kairos_stage2.py:549`. It needs the `backend/tests/fixtures/kairos_2026_12_11_replay.json` fixture, which is not in the repo. It is not a Postgres test.

Suites run: `test_kairos*.py`, `test_olh_candle_builder.py`, `test_upstox_orderflow_history.py`, `test_ws_candle_writer.py`.

### 2.3 Gap in the existing PG tests, and how it was closed
The existing PG tests mock `_evaluate_and_persist_selected`, so they do not exercise the new write-once / monotonic SQL.

In addition, `test_concurrent_freeze_triggers_freeze_exactly_once` still asserts that the **legacy** key 81452002 is released. The freeze now uses the per-date key, so that assertion passes trivially. The 6-way concurrency test itself does run the per-date lock on real PG: exactly one persist happens.

To close the gap, `raw/gate2a/test_gate2a_pg_remediation.py` runs against real PG with the same host/DB guard. **13 of 13 passed:**

| Test | Proves on real PG |
|---|---|
| `test_detection_timing_is_write_once_and_lateness_monotonic` | `signal_late` can only go false→true. `tradable` can only go true→false. `detected_at`, `c4_candle_close_at` and `detection_lag_ms` are write-once (the 389 s ITC signature survives later re-evaluations). |
| `test_events_persist_detection_columns` | `record_stage2_events` writes and reads `detected_at` / `detection_lag_ms` |
| `test_paper_entry_refused_for_late_signal_from_real_db_row` | `open_tracked_trade` PAPER on a late DB row raises "detected late" |
| `test_mark_freeze_status_never_touches_frozen_row` | IN_PROGRESS / FAILED update an unfrozen row only. A frozen row returns 0 rows. A re-persist keeps the original `frozen_at` and trigger. |
| `test_per_date_lock_not_blocked_by_legacy_or_other_day_holder` | Another backend holds **81452002** (the pid 618191 situation) plus the previous day's key. Today's freeze still completes, and its key is released afterwards. |
| `test_freeze_skipped_while_same_day_key_held_by_other_worker` | A same-day holder causes `skipped`, and no freeze is written |
| `test_bounded_final_eval_times_out_and_records_honest_late_timestamp` | A hung final evaluation is cut off at the 0.5 s budget (whole freeze < 6 s). `final_eval_partial=true`. Claimed 09:45:02 but persisted at the real 20:xx wall clock, so it is recorded **late** (`freeze_on_time=false`, `missed_freeze=true`, "MISSED 09:45 FREEZE"). Lock released. |
| `test_on_time_freeze_when_persist_clock_within_grace` | A persist at 09:45:05 is recorded on time |
| `test_lock_released_and_status_failed_on_exception` | An exception during persist leaves `freeze_status=FAILED` with the reason, `frozen=f`, and the lock released |
| `test_watchdog_cancels_stuck_run_and_freezes_from_db` | Live run younger than the stuck threshold: `wait_live`. Older: `fallback_freeze` (`watchdog_fallback`, `final_eval_partial`). The stuck thread finishes later without overwriting. Lock released. |
| `test_page_view_never_freezes_past_or_after_close_session` | `/live` lazy freeze is refused for a past date or after close, and allowed only in-session |
| `test_writer_batches_dedupes_and_commits_once_per_batch_on_real_pg` | 540 submits are coalesced to 180 rows in **1 commit**. 180 unchanged resubmits produce 0 SQL. |
| `test_writer_failure_rolls_back_requeues_and_recovers_on_real_pg` | A DB error rolls back, requeues and raises the `write_errors` alert; the row lands on recovery |

Recommended follow-up (not blocking): change the release assertion in `test_concurrent_freeze_triggers_freeze_exactly_once` to `freeze_lock_key(TD)`.

---

## 3. The four existing failures

**Method:** a clean `git worktree` at `ddf728c0` in `/tmp` (the uncommitted work was untouched). Both trees use the same `.env` (symlinked) and the same Python. Every `backend/test_*.py` file ran in its own process with a 180 s timeout, with no DB.

| Tree | Files | Passed | Failed | Skipped |
|---|---|---|---|---|
| `ddf728c0` (production) | 149 | 1318 | 15 | 51 |
| Remediation working tree | 151 | 1350 | 15 | 51 |

- The **15 failing test IDs are identical** on both trees: 0 new failures and 0 fixed. No file timed out.
- The +32 passes are exactly the two new files: `test_ws_candle_writer.py` (9) and `test_kairos_incident_20261216.py` (23).
- The wider OLH / Upstox / market-data / Kavach subset in a single process gives 184 passed / 3 failed on **both** trees, with both no DB and staging PG.

### The four failures from the prior report

| Test | On `ddf728c0`? | Root cause | Caused by remediation? |
|---|---|---|---|
| `test_olh_after_close_20261123::test_a_phase_a_refill_stops_by_092450_phase_b_gets_budget` | **Yes, identical** | `cb.usage_snapshot()` has no `phase_a`/`shared` usage (`assert None or None`). The OLH candle-pool accounting does not match the test's expectations. The test file and `upstox_rate_limiter.py` are unchanged vs `ddf728c0`. | No |
| `…::test_e2e_ws_drop_8_of_20_phase_a_denied_phase_b_partial` | **Yes, identical** | Same cause: Phase A denials are counted as 0 (`assert 0 >= 40`) | No |
| `…::test_e_phase_a_budget_denied_phase_b_unaffected` | **Yes, identical** | Same cause (`assert 0 >= 50`) | No |
| `test_kavach_momentum_ignition::test_fii_multiplier_defaults` | Same behaviour on both | Fails **only in the prior session's `/tmp/kfvenv`**. There `backend.database.SessionLocal` is `None`, and `get_fii_dii_multiplier` calls `SessionLocal()` outside its `try`, so it raises `TypeError` at line 67. It fails identically on `ddf728c0` in that venv and passes on both trees in the system Python env. | No (environment artifact) |

The other 12 failures in the full suite also exist on `ddf728c0` and are outside the KAIROS / feed area:
- arbitrage roll ×1;
- BTST ×1;
- Camarilla ×2;
- commodities DIV ×4;
- `test_open_low_high` ×3;
- stock option ×1.

---

## 4. Incident backup verification

Backup location: `paperclip:/home/ubuntu/kairos_backups/kairos_20261216_incident_20261216_194011_IST/`. It is mode `drwx------`, and its files are `-r--------`.

### 4.1 Checksums
- **Server:** `sha256sum -c SHA256SUMS` returns OK for all 10 files. The hashes equal the values printed in the remediation report.
- **Local mirror** (`~/kairos_backups/…`): `shasum -a 256 -c` OK. A recomputed hash list equals the manifest.
- **Log extract** (`kairos_20261216_applog_extract/…log.gz`): OK.
- `state_at_backup.txt`: lock 81452002 held by pid 618191 since 04:15:02 UTC; session `2026-12-16 frozen=f`, `updated_at 03:48:31 UTC`.

### 4.2 Row counts and restore integrity
The dump header is `PGDMP` archive v1.15. It was restored with local `pg_restore` 16.2 into `kairos_restore_test` (a local throwaway DB, **never production**). For each table, the 16-Dec rows were then re-extracted with the backup's own query (`COPY (SELECT * … WHERE trade_date='2026-12-16' ORDER BY 1) … CSV HEADER`, TZ=UTC) and hash-compared with the backed-up CSV.

| Table | Manifest (16-Dec / all) | Restored (16-Dec / all) | Regenerated 16-Dec CSV vs backup |
|---|---|---|---|
| `kairos_stage2_sessions` | 1 / 7 | 1 / 7 | **SHA-256 identical** |
| `kairos_preopen_stocks` | 218 / 1308 | 218 / 1308 | **SHA-256 identical** |
| `kairos_stage2_events` | 32 / 109 | 32 / 109 | **SHA-256 identical** |
| `kairos_uploads` | 1 / 9 | 1 / 9 | **SHA-256 identical** |
| `kairos_trades` | 0 / 0 | 0 / 0 | **SHA-256 identical** |

### 4.3 Migration rehearsal on the restored production data
Script: `raw/gate2a/migration_rehearsal_on_restored_backup.py`. Output: `raw/gate2a/migration_rehearsal_output.json`.

- The new `ensure_tables()` was run twice. It added exactly 10 columns:
  - stocks: `detected_at`, `c4_candle_close_at`, `detection_lag_ms`, `tradable`;
  - events: `detected_at`, `detection_lag_ms`;
  - sessions: `freeze_status`, `freeze_started_at`, `freeze_failure_reason`, `final_eval_partial`.
- **No column was removed.** An md5 over all original columns is **unchanged** for all 5 tables.
- `get_live_payload(16-Dec)` was called at the real wall clock (after close):
  - no freeze was written, and the row counts are unchanged;
  - the 16-Dec row is unchanged, including `updated_at`;
  - the UI status is **`FAILED` — "MISSED — session closed without a persisted freeze"**.

---

## 5. 180-PARTIAL candle write-storm simulation

Scenario: 300 instruments; the feed restarts at 09:18:31 with 180 PARTIAL bars; 60 ticks per 0.3 s frame.

### 5.1 In-memory (`scripts/kairos_candle_write_storm_sim.py`, unchanged, 200 frames = 60 s simulated)

| Build | Row writes | Commits | Writes/s | Commits/s | CPU |
|---|---|---|---|---|---|
| Old `ddf728c0` | 1,122,360 | 1,122,360 | **18,706** | **18,706** | 4.1 s |
| New | 6,299 | 103 | **105** | **1.7** | 0.15 s |

New builder: `closed_total=300`, `closed_partial_total=180`, `emits_total=300`, `partial_open=0`, `unchanged_skipped=181`. This exactly reproduces the remediation report.

### 5.2 Real PostgreSQL, with feed latency (`raw/gate2a/pg_storm_sim.py`, output `pg_storm_sim_output.json`)
- **Old path:** the `ddf728c0` builder plus a synchronous upsert + COMMIT per emit and per debounced open-bar persist, on the feed thread. The SQL is the `ddf728c0` statement.
- **New path:** the working-tree builder and feed, with the real `WsCandleWriter` thread and `umf._batch_write`, paced in real time.
- **Storm phase** means frames at or after 09:19:00, when the PARTIAL bars should have closed. In the old code, every tick's `flush_closed()` then re-emits all 180 PARTIAL bars.

| Metric (storm phase) | Old `ddf728c0` | New |
|---|---|---|
| Commits per 0.3 s frame | **10,868** | 0.5 |
| Commit demand per simulated second | **36,227/s** | **1.72/s** |
| Commits actually achieved by PG | 5,363/s (DB-bound) | 1.72/s |
| Candle rows written per simulated second | (same as commits) | 106.8/s (debounced open-bar changes) |
| Feed processing per frame (p50 / max) | **2,020 ms / 2,158 ms** (300 ms budget) | **4.5 ms / 12 ms** |
| Feed lag behind the frame schedule | **75 s after 47 s simulated**, growing about 1.7 s per frame; run stopped at the 120 s wall cap | **0 s** |

| Metric (whole run) | Old (156 frames) | New (200 frames) |
|---|---|---|
| `pg_stat_database.xact_commit` delta | 644,529 | 110 |
| `upstox_ws_intraday_1m` ins + upd delta | 644,520 | 6,599 |
| Write errors | n/a | 0 |
| PARTIAL bars still open at the end | (never close) | 0 |

**Production baseline** (read-only sample, 20:52 IST, market closed): **~994 commits/s** and **~280 candle rows/s** (15 s sample). Lock 81452002 is still held by pid 618191 (idle 11 h 07 m); 25 sessions are idle in transaction. On the new build, after close no bar changes, so the expected candle rows/s is about 0.

---

## 6. Behaviour verification (tests plus code review)

| Property | Code (working tree) | Tests |
|---|---|---|
| **Freeze timeout** | `_bounded_final_eval`: worker thread, `join(budget)` with `FREEZE_FINAL_EVAL_BUDGET_SEC=20` and at most `FREEZE_MAX_SYMBOLS=24`. On timeout it sets `cancel` and takes the persist gate (5 s), so no evaluation write can land after the snapshot. Then it persists from DB state with `final_eval_partial=true`. Late path: no re-evaluation or REST. | Incident: `test_freeze_bounded_when_final_eval_hangs_and_timestamps_honest`. Real PG: `test_bounded_final_eval_times_out…` |
| **Advisory lock release** | Per-date key `freeze_lock_key(td)=81452002·10⁸+yyyymmdd`, taken on a dedicated AUTOCOMMIT NullPool connection. Released in `finally` (after `_finish_freeze_run`). An exception also marks FAILED and re-raises. An abandoned lock whose owner thread is dead is reaped (`_reap_abandoned_advisory_lock`). A process exit ends the backend, which drops any lock. | Incident: `test_freeze_lock_released_when_freeze_raises`, `test_abandoned_advisory_lock_is_reaped…`, `test_next_day_freeze_not_blocked…`. Real PG: `test_per_date_lock_not_blocked_by_legacy…`, `test_lock_released_and_status_failed_on_exception`. The 18 concurrency PG tests also pass. |
| **Honest timestamps** | `_persist_freeze_from_db`: `persist_at = max(wall clock, claimed)`, and `on_time = persist_at ≤ 09:45 + 90 s`. `freeze_started_at` is recorded separately. `persist_stage2_freeze` keeps the first `frozen_at` on re-persist. | Incident: `test_freeze_on_time_is_computed_at_persist_not_job_start`. Real PG: `…records_honest_late_timestamp`, `test_on_time_freeze_when_persist_clock_within_grace`, `test_mark_freeze_status_never_touches_frozen_row` |
| **Late C4 rejection** | `engine.evaluate_stage2`: for CONFIRMED states, `lag = detected_at − candle close`, `signal_late = lag > 120 s`, `tradable = not late`; the detection time carries forward. SQL: `signal_late = signal_late OR …`; `tradable` can only go true→false; the timing columns are write-once. `open_tracked_trade`: PAPER on a late signal raises; ACTUAL is tagged "[LATE SIGNAL — not tradable]" (auto orders stay off). UI: paper button disabled with a "LATE · NOT TRADABLE" chip. | Incident: `test_late_c4_is_confirmed_but_late_and_not_tradable_and_preserved`, `test_on_time_c4_is_tradable…`, `test_paper_entry_refused_for_late_signal`. Real PG: write-once / monotonic test and the paper refusal from a real DB row. |
| **Independent exit monitoring** | `run_exit_monitor` uses its own non-blocking `threading.Lock` (never the freeze or cycle lock) and a heartbeat. Scheduler job `kairos_exit_monitor` runs every 30 s, gated to 09:15–15:30:30 by `_within_session()`, with `max_instances=1`. The 1-minute cycle calls it **before** `freeze_stage2_session`. The tick hook backs off 30 s when the trade-cache reload fails. | Incident: `test_exit_monitor_runs_while_freeze_is_stuck`, `test_scheduler_registers_independent_exit_monitor_job`, `test_kairos_tick_hook_backs_off…`. PG concurrency: `FROZEN_TRADE_MONITOR` every tick. |

---

## 7. Changed-file review

### 7.1 Files in the commit set (17 code/test files plus docs)

| File | Change | Review |
|---|---|---|
| `backend/services/ws_candle_writer.py` (new) | Single coalescing writer: fingerprint dedupe, one commit per batch, rollback + requeue (up to 3 retries) and alert, bounded pending map (50k) with counted drops, duplicate-start guard, metrics, safeguard thresholds | OK |
| `backend/services/open_low_high/candle_builder.py` | Strict IN_PROGRESS/PARTIAL → CLOSED exactly once; idempotent `flush_closed`; 10 s late-tick correction window; side-effect-free `snapshot_for`; `stats()` | OK |
| `backend/services/upstox_market_feed.py` | No DB I/O under `_CACHE_LOCK`; KAIROS hook called after the lock is released; generation fence; incremental resubscribe; writer submit; metrics in `feed_status()["write_path"]`. The upsert SET clause is **identical** to `ddf728c0` plus a `WHERE <changed>` guard: stored values are the same, and no-op updates (and their `updated_at` bump) are skipped. No reader uses `upstox_ws_intraday_1m.updated_at`. | OK |
| `backend/services/kairos/config.py` | Additions only: `freeze_lock_key`, `FREEZE_FINAL_EVAL_BUDGET_SEC=20`, `FREEZE_MAX_SYMBOLS=24`, `FREEZE_STUCK_SEC=120`, `FREEZE_PENDING_FROM_HHMM`, `C4_DETECTION_GRACE_SEC=120`, `EXIT_MONITOR_INTERVAL_SEC=30`, `CYCLE_EVAL_BUDGET_SEC=45` | OK, no existing constant changed |
| `backend/services/kairos/persistence.py` | 10 additive `ADD COLUMN IF NOT EXISTS`; write-once / monotonic SQL; `mark_stage2_freeze_status` (`WHERE frozen=FALSE`); lock ownership metadata and reaper; the upload guard also checks the per-date key | OK, verified on real PG and on restored production data |
| `backend/services/kairos/engine.py` | Audit and timing fields only (§7.2) | OK |
| `backend/services/kairos/service.py` | Bounded freeze, run registry, watchdog tick, honest persist time, exit monitor, per-symbol persist with cancel/deadline, `_lazy_live_freeze_allowed`, `freeze_display_status`, late-signal paper refusal | OK |
| `backend/services/kairos/scheduler.py` | The watchdog delegates to `freeze_watchdog_tick`; new `kairos_exit_monitor` job | OK |
| `backend/test_ws_candle_writer.py`, `backend/test_kairos_incident_20261216.py` (new) | 9 + 23 regression tests | Pass |
| `backend/test_kairos_remediation.py` | Clock 15:32 → 11:00 in one test. The intent is unchanged, because 15:32 is now deliberately outside the lazy-freeze window. | OK |
| `frontend/public/kairosFreezeStatus.js` (new), `kairos.js`, `kairos.html`, `kairos.css` | Banner states (FROZEN only when `frozen===true`); self-scheduling poll with no overlap, a 15 s timeout and backoff to 60 s; late chip and disabled paper button. Cache-bust `kairosFreezeStatus.js?v=1`, `kairos.js?v=11`. `fetchWithTimeout` and `safeJson` exist. | OK, 22/22 tests, parses |
| `frontend/test_kairos_freeze_status.js` (new) | Frontend tests | Pass |
| `scripts/kairos_candle_write_storm_sim.py` (new) | Offline sim (no DB, no network) | OK |

Lints are clean on all changed Python and JS files, and `py_compile` succeeds.

**Excluded from the commit (not part of this change):**
- `docs/PAPERCLIP_DEPLOY.md` (15-Dec note);
- `backtesting/…`, `bowarrow/`, `.agents/`, `skills-lock.json`;
- `frontend/public/kairos-reports/`;
- `scripts/kairos_session_monitor*.sh`, `scripts/trigger-twcto-docker-build.sh`, `scripts/wait-twcto-docker-build.sh`;
- `docs/kairos-reports/2026-12-15_evening_baseline.md`;
- `docs/kairos-reports/2026-12-16/.state/`, `ALERTS.md`, the first-session / incident-plan reports, `*.log`, `raw/incident_forensics_*`.

### 7.2 KAIROS qualification rules and thresholds: unchanged
- `config.py` has **no removed or modified lines**. These values are unchanged:
  - `MAX_STAGE2_CANDIDATES_PER_SIDE=6`;
  - `STAGE2_FREEZE_HHMM=(9,45)`;
  - `CONF4_CANDLE_MINUTES=(16,17)`;
  - `MIN_BID_ASK_QTY=1000`, `MIN_QTY_RATIO=20`;
  - the VOL / OPEN_STRENGTH classes;
  - `FREEZE_ON_TIME_GRACE_SEC=90`.
- `engine.py` removes only 3 lines, all of them the `signal_late` audit flag. The C1–C4 evaluation, state transitions, slot rules and ranking are untouched. The old 2-minute lateness test (`timedelta(minutes=2)`) is now `C4_DETECTION_GRACE_SEC=120`, which is the same value.
- `csv_processor.py` (Stage 1 qualification), `routers/kairos.py`, `ops_log.py` and `version.py` are unchanged. The selection and replenishment functions in `service.py` are not in the diff.

These are **behaviour changes that are not rule changes** (all part of the approved remediation):
- a late C4 is not tradable, and PAPER entry on it is refused;
- in late-freeze recovery, a previously on-time CONFIRMED symbol keeps its `signal_late` value; only DATA_INCOMPLETE is forced late;
- the final evaluation at the freeze is time-boxed (20 s, at most 24 symbols);
- the 1-minute cycle has a 45 s evaluation budget;
- a page view no longer freezes a past date or an after-close session.

---

## 8. Gate 2B plan (prepared, NOT executed)

### 8.1 Restart scope: decision required
1. The KAIROS frontend files are baked into the **nginx image**. `Dockerfile.nginx` clones `frontend/public` at `TRADEMANTHAN_REF`. Shipping `kairos.js`, `kairosFreezeStatus.js` and the HTML changes requires rebuilding **and recreating nginx**.
2. `docker/nginx/default.conf` uses a static `upstream twcto_backend { server app:8000; }` with no `resolver`. Nginx resolves `app` only at startup, so recreating only `app` (new container, possibly a new IP) can leave nginx returning 502s until nginx is reloaded or recreated.
3. `trigger-paperclip-deploy.sh` with `REBUILD=1` builds both images first, while the old containers keep serving. It then stops and recreates **app and nginx**. **Postgres and Redis are never touched.** Expected downtime is about 30–90 s plus the health wait.

**Recommendation:** approve the scripted app + nginx recreate. Nginx is a stateless proxy; the database and cache are untouched.

An "app only" alternative is possible: build both, `up -d --no-deps --force-recreate app`, then `nginx -s reload`. It **does not ship the frontend fix** (the old `kairos.js` would keep polling without a timeout) and is not scripted. It is not recommended.

Recreating `app` is the recovery restart:
- the app process exits, so pid 618191's session ends and **lock 81452002 is released by Postgres** (no `pg_terminate_backend`);
- the 25 idle-in-transaction sessions close;
- the storm stops;
- the additive migrations run on startup.

### 8.2 Timing and preconditions
- Run **after approval tonight**, and before 08:45 IST on 17-Dec; the script blocks 08:45–09:50. Do **not** use `FORCE_DEPLOY` or `OLH_DEPLOY_GUARD_FORCE`.
- Sooner is better. The storm is still running (~994 commits/s), and the old 16-Dec freeze thread could still self-complete with a dishonest `frozen_at=09:45:02`, which would change the gate 4 decision.
- **Never `REBUILD=0`**: GHCR `:latest` is pre-KAIROS.
- Gate 2B does **not** upload or arm KAIROS. 17-Dec stays NO-GO until gate 3. Gate 4 (the 16-Dec record) is still open; the new code shows 16-Dec as FAILED/MISSED and never freezes it from a page view.

### 8.3 Exact commands

```bash
cd /Users/bipulsahay/TradeManthan

# 0. Preconditions (all must hold)
TZ=Asia/Kolkata date                                   # outside 08:45–09:50 IST
git fetch origin && git rev-parse origin/main          # == ddf728c0d71246fb43b8f2b32bd2a8786b792fe9
git ls-remote https://github.com/bipulsin/twcto_docker.git refs/heads/main
                                                       # == 40deff903b2401c307aabd5b366c78fd5ffac95e (server checkout)
git status --short -- backend/services frontend/public scripts | grep -v '^??'   # only the files below show as M
git diff --cached --quiet && echo "index empty"        # nothing pre-staged

# 1. Stage reviewed files ONLY (explicit paths; never -A / -u / release-push-and-deploy.sh -m)
git add -- \
  backend/services/ws_candle_writer.py \
  backend/services/open_low_high/candle_builder.py \
  backend/services/upstox_market_feed.py \
  backend/services/kairos/config.py \
  backend/services/kairos/persistence.py \
  backend/services/kairos/engine.py \
  backend/services/kairos/service.py \
  backend/services/kairos/scheduler.py \
  backend/test_ws_candle_writer.py \
  backend/test_kairos_incident_20261216.py \
  backend/test_kairos_remediation.py \
  frontend/public/kairosFreezeStatus.js \
  frontend/public/kairos.js \
  frontend/public/kairos.html \
  frontend/public/kairos.css \
  frontend/test_kairos_freeze_status.js \
  scripts/kairos_candle_write_storm_sim.py \
  docs/kairos-reports/2026-12-16/KAIROS_RECOVERY_AND_REMEDIATION_FINAL.md \
  docs/kairos-reports/2026-12-16/KAIROS_GATE_2A_READINESS_REPORT.md \
  docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py \
  docs/kairos-reports/2026-12-16/raw/gate2a/migration_rehearsal_on_restored_backup.py \
  docs/kairos-reports/2026-12-16/raw/gate2a/migration_rehearsal_output.json \
  docs/kairos-reports/2026-12-16/raw/gate2a/pg_storm_sim.py \
  docs/kairos-reports/2026-12-16/raw/gate2a/pg_storm_sim_output.json \
  docs/kairos-reports/2026-12-16/raw/gate2a/gate2b_verify_ro.sql

# 2. Review the index: exactly 25 paths, and none of the excluded ones
git diff --cached --name-only | wc -l                  # == 25
git diff --cached --name-only | grep -E '^(backtesting/|bowarrow/|\.agents/|skills-lock\.json|docs/PAPERCLIP_DEPLOY\.md|frontend/public/kairos-reports/|scripts/(kairos_session_monitor|trigger-twcto|wait-twcto))|\.state/|\.log$' \
  && echo "STOP: excluded file staged" || echo "index clean"
git diff --cached --stat

# 3. Commit and push
git commit -m "fix(kairos): strict candle lifecycle + batched writer; bounded freeze, honest timestamps, C4 timing, independent exit monitor"
git push origin main
git rev-parse HEAD origin/main                         # equal; record NEW_SHA

# 4. Deploy: local build on paperclip, recreates app + nginx only (postgres/redis untouched)
REBUILD=1 ./scripts/trigger-paperclip-deploy.sh 2>&1 | tee ~/kairos_backups/gate2b_deploy_$(date +%Y%m%d_%H%M%S).log
```

### 8.4 Post-deploy verification

```bash
# a) New images and fresh containers (app != sha256:d39d38bb…, nginx != sha256:d88e79bb…)
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose ps && docker inspect --format "{{.Name}} {{.Image}} {{.State.StartedAt}} restarts={{.RestartCount}}" $(docker compose ps -q app nginx postgres redis)'
#    postgres / redis StartedAt must be unchanged (postgres up 9 days)

# b) Running source == commit (expected md5 = working-tree files reviewed in Gate 2A)
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose exec -T app md5sum backend/services/ws_candle_writer.py backend/services/upstox_market_feed.py backend/services/open_low_high/candle_builder.py backend/services/kairos/service.py backend/services/kairos/persistence.py backend/services/kairos/engine.py backend/services/kairos/scheduler.py backend/services/kairos/config.py && docker compose exec -T nginx md5sum /usr/share/nginx/html/kairos.js /usr/share/nginx/html/kairosFreezeStatus.js /usr/share/nginx/html/kairos.html /usr/share/nginx/html/kairos.css'
#   46546933499e60228b91f7162cf9dc8b  ws_candle_writer.py
#   352f8ea8c84f29c7f66cb2c6b8d47c59  upstox_market_feed.py
#   51ff6f4e39a18c83182c1e8849f332d5  candle_builder.py
#   cebc7f7041ae79dadef380d76b02a057  kairos/service.py
#   307d7c369cf8ffe37861975ee7617c88  kairos/persistence.py
#   662d5a75468990419a08d2446a18ea38  kairos/engine.py
#   399421d2d614261c056f665ac52b2966  kairos/scheduler.py
#   88a5564093113223c7f2396f18b6f169  kairos/config.py
#   76526b5fd2014b27f345cd3b4ace1fde  kairos.js
#   b647e0a24eab70876caa54f65da08dca  kairosFreezeStatus.js
#   bc4fea60918fa38c919fae275cf9edb8  kairos.html
#   7d5c1f0fca2656fe2be3fcb1eab16e6b  kairos.css

# c) Health and static assets
curl -s https://www.tradewithcto.com/scan/health
curl -s -o /dev/null -w "%{http_code}\n" https://www.tradewithcto.com/kairosFreezeStatus.js   # 200

# d) Read-only DB checks: lock 81452002 gone, per-date locks idle, idle-in-tx ~0, 16-Dec untouched,
#    10 new columns, row counts 7/1308/109/9/0, 15 s write-rate sample
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose exec -T postgres psql -U trademanthan -d trademanthan -X -v ON_ERROR_STOP=1 -f -' \
  < docs/kairos-reports/2026-12-16/raw/gate2a/gate2b_verify_ro.sql
#    Pass: 0 rows for lock 81452002; (w1-w0)/15 ≈ 0 candle rows/s after close (was ~280/s);
#          (c1-c0)/15 commits/s far below the ~994/s baseline; 16-Dec frozen=f, frozen_at NULL.

# e) App logs: writer started, no write alerts, no tracebacks; flags unchanged
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose logs --since 15m app 2>&1 | grep -E "ws_candle_writer|ALERT|Traceback|kairos" | tail -40'
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose exec -T app env | grep -E "^KAIROS_(OBSERVATION_ONLY|AUTO_BROKER_ORDERS)=" || echo "KAIROS flags unset (observation on, auto orders off)"'

# f) Optional, authenticated: GET /api/kairos/status → ws.write_path.writer.upserts_per_sec_60s ≈ 0,
#    ws.write_path.builder.partial_open == 0, ws.concurrent_feed_threads <= 1;
#    kairos.html shows 16-Dec as FREEZE MISSED / FAILED.
```

**Rollback** (only if verification fails): `TRADEMANTHAN_REF=ddf728c0d71246fb43b8f2b32bd2a8786b792fe9 REBUILD=1 ./scripts/trigger-paperclip-deploy.sh`.
- The new columns are additive, and the old code ignores them.
- Caution: the old code brings the storm risk back.
- Caution: on the old code before 00:00 IST, a `/live` page view late-freezes 16-Dec, so keep `kairos.html` closed.

---

## 9. Evidence index (`raw/gate2a/`)

| File | Content |
|---|---|
| `test_gate2a_pg_remediation.py` | 13 real-PG remediation tests (guarded to local staging DBs) |
| `migration_rehearsal_on_restored_backup.py` / `migration_rehearsal_output.json` | Additive migration and the 16-Dec `/live` read on a local restore of the incident dump |
| `pg_storm_sim.py` / `pg_storm_sim_output.json` | Old vs new write path on real PG: commits, rows, feed latency and lag |
| `gate2b_verify_ro.sql` | Read-only post-deploy verification SQL |

Re-run the local staging cluster (left stopped):

```bash
/tmp/pgsrv/pgserver/pginstall/bin/pg_ctl -D /tmp/kairos_pg_gate2a \
  -o "-p 55433 -k /tmp -c listen_addresses=127.0.0.1 -c max_connections=200" \
  -l /tmp/kairos_pg_gate2a.log -w start
```

`/tmp` is cleared on reboot. If that happens, re-create the cluster with `initdb` and `createdb kairos_staging_local`.

**Overall: READY for Gate 2B approval.** The approver must confirm the app + nginx recreate (section 8.1). Gates 3 and 4 remain open; KAIROS is NO-GO for 17-Dec until gate 3.
