# TWCTO KAIROS — Controlled Recovery PREP + Permanent Candle-Writer Remediation

**Date:** 16-Dec-2026 (report written ~20:15 IST)
**Incident analysis (approved):** `KAIROS_INCIDENT_ROOT_CAUSE_AND_REMEDIATION_PLAN.md`, `raw/incident_forensics_1842IST/`
**Root cause (accepted):** the live-feed candle writer entered a write storm after the 09:18:31 feed restart. PARTIAL 1-minute bars were never CLOSED and were re-upserted and committed on every tick and live read. It was not caused by Upstox REST rate limits.

| Item | Outcome |
|---|---|
| **Restart outcome** | **NOT EXECUTED — awaiting approval** |
| Production changes made in this task | **None.** All production work was read-only: queries, `pg_dump`, log grep. |
| Code remediation | Done locally, uncommitted (working tree only) |
| Commit / push / deploy | Not done (not approved) |
| KAIROS 17-Dec activation | Not done (not approved); no CSV uploaded, not armed |
| OBSERVATION mode / auto orders | Unchanged: `KAIROS_OBSERVATION_ONLY` unset, defaulting to `True`; `KAIROS_AUTO_BROKER_ORDERS` defaults to `False` |
| 16-Dec records | Preserved and backed up; not frozen, deleted or modified by this task |
| **KAIROS GO / NO-GO** | **NO-GO** |

---

## 1. Current production state (Part A, read-only)

Fresh read-only snapshot taken at **20:08:44 IST** in a `BEGIN READ ONLY` transaction with `statement_timeout=20s`.

| Check | Value |
|---|---|
| Freeze advisory lock `81452002` | **Held** by Postgres backend **pid 618191** (`granted=t`, state `idle`, wait `ClientRead`). Backend started 09:45:02 IST and has been idle **37,422 s** (since 09:45:02). |
| `kairos_stage2_sessions` for 2026-12-16 | `frozen=false`, `frozen_at` NULL, `freeze_trigger` NULL, `freeze_on_time` NULL, `missed_freeze=false`, `updated_at` 09:18:32 IST |
| DB connections (app DB) | 27 **idle in transaction**, 9 idle, 1 active (37 of `max_connections=100`) |
| DB-wide commit rate (15 s sample) | **952 commits/s** (14,282 in 15 s) |
| `upstox_ws_intraday_1m` writes (ins+upd, 15 s sample) | **267 rows/s** (4,009 in 15 s), with the market closed since 15:30 |
| Earlier Part A sample (~19:47 IST) | 256 upserts/s and 912 commits/s, rewriting the same **272 bars** (180 PARTIAL from 09:18 + 2 + 90) |
| Old freeze thread progress | Still running. Last evaluations: MANAPPURAM 16:51:55, ITC 17:53:29, **KOTAKBANK 19:54:50 IST**. It still holds the lock, at roughly 1–2 h per symbol. |
| Containers | `app` Up 24 h (healthy, restarts=0), `nginx` Up 24 h, `postgres` Up 9 days, `redis` Up 9 days |

### Stale `kairos.html` polling
- The nginx log shows the last `/api/kairos/live` responses as **504 at 18:43:12 IST** (13:13:12 UTC). That is followed by two **499s at 19:32:53 IST** (14:02:53 UTC) and nothing since.
- Reading: the browser tab polled `/live`. Each request blocked behind the freeze lock and the write storm, and nginx timed out (504) after about 60 s. The two 499s are the client finally giving up or closing. No new `/live` traffic is arriving.
- The **27 idle-in-transaction connections** are app request threads still parked from those polls. Nginx stopped waiting for them, but the app threads have not finished.
- I cannot close the user's browser tab. The new frontend (section 6) stops this pattern: no overlapping polls, a 15 s timeout, and backoff up to 60 s.

### Old freeze thread may finish on its own (important)
On the current image (`ddf728c0`), `freeze_stage2_session` captures `now` once at start. If the 16-Dec run finishes before a restart, it will persist:
- `frozen=true`;
- **`frozen_at=09:45:02`**;
- **`freeze_on_time=true`**;
- `missed_freeze=false`.

That is a dishonest record of a freeze that took 10+ hours. I cannot prevent this without the (unapproved) restart. The pre-incident state is preserved in the backup (section 2), and the handling of that row is part of approval gate 4.

---

## 2. Backup (read-only) — location and verification

Created by `pg_dump` (custom format, AccessShareLock only) plus filtered `COPY ... TO STDOUT` CSVs inside a read-only transaction. No table was altered.

| Location | Path |
|---|---|
| Server (primary) | `paperclip:/home/ubuntu/kairos_backups/kairos_20261216_incident_20261216_194011_IST/` |
| Server (log extract) | `paperclip:/home/ubuntu/kairos_backups/kairos_20261216_applog_extract/` |
| Local mirror (checksums re-verified with `shasum -a 256 -c`) | `~/kairos_backups/kairos_20261216_incident_20261216_194011_IST/` and `~/kairos_backups/kairos_20261216_applog_extract/` (outside the repo, `chmod 700/400`) |

An earlier first attempt that left an incomplete directory was renamed on the server to `kairos_backups/INCOMPLETE_firstattempt_193945` (my own artifact; not database data).

### Row counts (CSV vs DB vs pg_dump — all MATCH)

| Table | 16-Dec CSV | 16-Dec DB | All dates in DB | `pg_dump` rows |
|---|---|---|---|---|
| `kairos_stage2_sessions` | 1 | 1 | 7 | 7 |
| `kairos_preopen_stocks` | 218 | 218 | 1308 | 1308 |
| `kairos_stage2_events` | 32 | 32 | 109 | 109 |
| `kairos_uploads` | 1 | 1 | 9 | 9 |
| `kairos_trades` | 0 | 0 | 0 | 0 |

`state_at_backup.txt` (14:10:11 UTC = 19:40:11 IST): lock `81452002` held by pid 618191, idle since 04:15:02 UTC; session `2026-12-16 frozen=f`, `updated_at` 03:48:31 UTC.

### SHA-256

```
cdcbae81fe157e3ed6bd611501a172a95a347af71c498b65ac9e50f6b3e69bd6  kairos_preopen_stocks_20261216.csv
d73a599d3ce4337f15e7f802a26e95a14eeedff472559a14d8c850b168454230  kairos_stage2_events_20261216.csv
dddb818a2c2be0141a0c994b0b960236f16ffbf3633ab06aa66c1212ad297b17  kairos_stage2_sessions_20261216.csv
107955a79c60b61b6550d16a6b3ee352d29b371c4efb50a479546277202ec169  kairos_tables_full.pgdump
1b6d14e9b25b94f5b2c6f1d5459b5b8db0a2c15de059d477fc6da2b7439b89d0  kairos_tables_schema.sql
3971ab4132490e32e90531e518a72b4eb1fb62d8317945b97669a976885921e8  kairos_trades_20261216.csv
fa92b0b86ce5cb8085738c0557b42f88bfcdb56b51719f090b8644a1b6e3ff7d  kairos_uploads_20261216.csv
a3e305131ed566186271535494f3b10add3fff93f4bb88bbb8d709382cc8ace0  row_counts.txt
4c2e7f7811e6ccba9f5769328d5c54a66c1f4257eff5937fedd6fdc6069a9646  state_at_backup.txt
1cae8ef63047b6d23f0deb97ab451e113e2b8571ae1cbb54f2d46187a0fe153b  verify.txt
a85a7cf13760c34d48e1eea428ccdaab6ceb625efbeaa836e98f28e22801ba21  trademanthan_kairos_lines_20261215-16_utc.log.gz  (applog_extract)
```

---

## 3. Running image, source SHA and configuration

| Item | Value |
|---|---|
| App image | `sha256:d39d38bbb12d024b5201e3e435fb6db592e4916bcdd8061fb0b41f6b9c38a459`, built 2026-12-15 ~14:30 UTC, no git label |
| App container started | 2026-12-15 14:32:40 UTC (20:02:40 IST), restart count 0 |
| Source SHA | **`ddf728c0`** ("fix(kairos): prevent upload data loss and resolve advisory lock leak"). Seven KAIROS/feed files in the running container are byte-identical (md5) to `ddf728c0` and differ from `ddf728c0~1`: `kairos/{persistence,service,scheduler,engine}.py`, `upstox_market_feed.py`, `open_low_high/candle_builder.py`, `routers/kairos.py`. |
| `twcto_docker` checkout on server | `40deff903b24` at `/home/ubuntu/twcto` |
| Local `trademanthan` | `main` == `origin/main` == `ddf728c0` (changes in this report are uncommitted) |
| `ENVIRONMENT` | `production` |
| `KAIROS_OBSERVATION_ONLY` | not set, so the code default **`True`** (observation) |
| `KAIROS_AUTO_BROKER_ORDERS` | not set, so the code default **`False`** |
| Secrets | Present as env names only (DB, Upstox, Dhan, Telegram, SMTP, OpenAI, etc.); **values not recorded** |

---

## 4. Restart impact and plan (prepared, NOT executed)

### Blast radius of `docker compose restart --no-deps app`
- Only the **`app`** container restarts. `postgres` and `redis` are untouched.
- `nginx` has `depends_on: app: condition: service_healthy, required: true` with no `restart: true`, so `--no-deps` does not restart it. Nginx will return **502** for the ~30–90 s until `app` is healthy again.
- When the app process exits, its DB sessions close. That **releases advisory lock 81452002 automatically** (pid 618191 ends with its client), ends the 27 idle-in-transaction sessions, and stops the in-memory PARTIAL storm. **No `pg_terminate_backend` is needed, and pid 618191 must not be killed by hand.**
- Anything held in app memory is lost: WS candle buffers, the 16-Dec freeze thread's progress, and caches. All persisted KAIROS rows stay intact (backed up above).

### Caution if the restart runs on the current image (`ddf728c0`) before 00:00 IST
On the old code, the first `/live` page view for today's date after 09:45 calls the lazy watchdog, which **late-freezes 16-Dec** (`freeze_trigger=watchdog_live`). That would violate gate 6 ("do not mark 16-Dec as frozen"). The scheduled watchdog only runs 09:00–15:59 IST on weekdays, so it is not a risk at night.

**Recommended sequencing once approved, with two options:**
1. **Preferred — one restart:** approve gate 2 and run the `REBUILD=1` deploy (section 8). It recreates `app` and `nginx` with the fixed code, which never freezes a past or after-close session from a page view and shows 16-Dec as "FREEZE MISSED".
2. **Restart only (old image):** run `docker compose restart --no-deps app` **after 00:00 IST and before 08:45 IST**, or keep every `kairos.html` tab closed until midnight. The old code will still re-create the storm at the next feed restart, so this is a stop-gap, not a fix.

### Restart procedure (for when approved)
```bash
# 1. Pre-checks (read-only)
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose ps'
# confirm IST is outside 08:45–09:50; confirm lock holder + frozen flag (SQL in section 1)

# 2. Restart app only
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && timeout 180 docker compose restart --no-deps app'

# 3. Verify
curl -s https://www.tradewithcto.com/scan/health
#   - advisory lock 81452002: no row in pg_locks
#   - pg_stat_activity: idle-in-transaction count back to ~0
#   - upstox_ws_intraday_1m writes/s and xact_commit/s near zero after close
#   - kairos_stage2_sessions 2026-12-16 still frozen=false (unless gate 4 decides otherwise)
```

**Restart outcome: NOT EXECUTED — awaiting approval.**

---

## 5. Part B — permanent candle-writer fix

### Strict bar lifecycle (`backend/services/open_low_high/candle_builder.py`)
- Each bar is **IN_PROGRESS → CLOSED** or **PARTIAL → CLOSED**, **exactly once**. A PARTIAL bar (from a reconnect mid-minute) now closes at its minute boundary like any other bar. The 09:18 orphans could not happen again.
- `flush_closed()` is idempotent: it emits each closed bar once, and repeat calls emit nothing.
- CLOSED bars are immutable apart from audited corrections:
  - a late tick within 10 s of bar end is applied as a correction (revision +1, one re-emit per actual change);
  - later ticks are counted (`late_ticks_ignored`) and ignored;
  - `correct_closed_bar()` is the explicit audited correction path.
- `mark_partial_on_reconnect()` reconciles in-progress bars on feed restart: PARTIAL only for the current minute, and older bars are closed.
- `snapshot_for()` gives live readers a copy without side effects. **Reads never trigger writes.**
- `stats()` reports closed totals, PARTIAL totals, emits, open PARTIAL count and oldest PARTIAL age.

### Idempotent, batched writer (`backend/services/ws_candle_writer.py`, new)
- A single background `WsCandleWriter` per process. A second start is refused, so there are no duplicate writers.
- `submit()` coalesces by `(instrument, minute)`; the latest version wins.
- Rows whose content fingerprint equals the last written (or already pending) version are **skipped before reaching SQL** (counted as `unchanged_skipped`). Unchanged ticks and live reads therefore cause no DB work.
- Changed rows are flushed in batches through the existing `ON CONFLICT (instrument_key, candle_time) DO UPDATE` upsert, with **one commit per batch**.
- On DB failure: rollback, requeue, and an alert.
- The pending map is bounded (50,000 keys). On overflow the oldest pending row is dropped and counted (`dropped_backpressure`), with a `backlog_overflow` alert. Never silent.
- Open-bar (IN_PROGRESS / PARTIAL) persistence is debounced (`UPSTOX_WS_1M_FLUSH_DEBOUNCE_SEC`, default 2 s), and unchanged content is skipped by the fingerprint.

### Feed path (`backend/services/upstox_market_feed.py`)
- Ingest no longer writes to the DB under `_CACHE_LOCK`. Closed bars go through the writer.
- The KAIROS LTP hook is collected under the lock and invoked **after** it is released.
- A **generation fence**: frames from a superseded WS connection are dropped.
- Slot replenishment uses **incremental resubscribe** (sub/unsub on the live socket) instead of restarting the shared feed.
- On restart, `mark_partial_on_reconnect` plus `flush_closed` reconcile in-progress bars, so no permanent PARTIAL orphans remain.

### Observability and safeguards
- **Metrics:** `feed_metrics()` / `write_path_metrics()` expose upserts/s, commits/s, changed vs unchanged, coalesced, queue depth, PARTIAL count and oldest PARTIAL age, plus last flush and error.
- **Thresholds** (`thresholds_from_settings`, separate for market hours and off-hours): `evaluate_safeguards()` raises and clears alerts for write rate, commit rate, PARTIAL age and queue depth. Off-hours write rate above the threshold is exactly the 16-Dec signature.

---

## 6. Part C — KAIROS correctness fixes (qualification rules unchanged)

**C1–C4 rules, 6 per side, and the 09:45 freeze time are not changed.**

### C4 timing; a late C4 is never eligible (`engine.py`, `persistence.py`, `service.py`)
- New write-once fields on stocks and events: `detected_at`, `c4_candle_close_at`, `detection_lag_ms`, `tradable`.
- `signal_late = lag > C4_DETECTION_GRACE_SEC (120 s)`, and `tradable = not signal_late`.
- `signal_late` is monotonic (`OR`), and `tradable` can only move from true to false. Both survive TERMINAL and FROZEN.
- `open_tracked_trade`: PAPER entry on a late signal is refused ("detected late … not eligible for entry"). ACTUAL logs a warning and tags the notes "[LATE SIGNAL — not tradable]". Auto orders remain off.
- UI: the "LATE · NOT TRADABLE" chip, "Detected at (IST)" with the lag, and the paper button disabled.

### Bounded, recoverable freeze with honest timestamps (`service.py`, `persistence.py`, `config.py`)
- **Per-trade-date lock** key `81452002·10⁸ + yyyymmdd`, so a stuck day can never block the next day. Advisory locks run on dedicated AUTOCOMMIT connections, which avoids idle-in-transaction holders. Ownership is recorded, and a lock whose owner thread is dead is reaped.
- **Final evaluation** runs in a worker with a **20 s budget** and at most 24 symbols, with a cancel event and a persist gate. After the budget, the freeze persists from DB state with `final_eval_partial=true`.
- **`frozen_at` and `freeze_on_time` are computed at persist time** (`max(wall clock, claimed)`); `freeze_started_at` is recorded separately. A 10-hour freeze can no longer be written as "09:45 on time".
- **Session status** `freeze_status` moves through PENDING → IN_PROGRESS → FROZEN or FAILED, with `freeze_failure_reason`. The lock is always released, and on an exception the status is marked FAILED.
- **Watchdog** (`freeze_watchdog_tick`):
  - waits on a live run (< 120 s);
  - **cancels a stuck run** (> 120 s), marks it FAILED and freezes from persisted DB state (`watchdog_fallback`, `final_eval_partial`);
  - if another worker holds the lock past 120 s, it does the same.
- **Page views never freeze a past date or an after-close session** (`_lazy_live_freeze_allowed`). That is a decision for a human (for example, 16-Dec). After 15:30 IST an unfrozen session shows as **"FREEZE MISSED"** (FAILED with reason `MISSED — …`).
- **Per-cycle deadline** of 45 s: symbols are persisted one at a time, each with its own wall-clock `evaluated_at`, and the next cycle continues.

### Exit monitor independent of the freeze (`service.py`, `scheduler.py`)
- New APScheduler job `kairos_exit_monitor`, every 30 s from 09:00 to 15:59 on weekdays, `max_instances=1`, with its own non-blocking lock and a heartbeat (`exit_monitor` in `/live` and `/status`).
- It runs even while a freeze is stuck. The 1-minute cycle runs the exit monitor **before** attempting the freeze.
- The KAIROS tick hook backs off for 30 s when the trade-cache reload fails, instead of hammering the DB on every tick.

### Frontend (`kairos.js`, `kairosFreezeStatus.js`, `kairos.html`, `kairos.css`)
- Banner states: NOT_DUE / PENDING / IN_PROGRESS / FROZEN / FROZEN LATE / FAILED / MISSED. **FROZEN only when the DB session says `frozen === true`.**
- Polling is self-scheduling with **no overlapping requests** and a **15 s timeout**. Backoff goes 5 s → 10 s → 20 s → 40 s → 60 s cap. The page shows "LIVE DATA UNAVAILABLE — last good HH:MM:SS IST".
- Cache-busted: `kairosFreezeStatus.js?v=1`, `kairos.js?v=11`.

### Schema
All schema changes are **additive** (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`) and run on app startup:
- stocks: `detected_at`, `c4_candle_close_at`, `detection_lag_ms`, `tradable`;
- events: `detected_at`, `detection_lag_ms`;
- sessions: `freeze_status`, `freeze_started_at`, `freeze_failure_reason`, `final_eval_partial`.

No existing column, row or constraint is modified.

---

## 7. Part D — tests and before/after write rate

Local venv run with no database (`DATABASE_URL` points at a dead port). Tests that need the staging Postgres are skipped.

| Suite | Result |
|---|---|
| KAIROS + candle builder + order-flow + writer + incident (`test_kairos*.py`, `test_olh_candle_builder.py`, `test_upstox_orderflow_history.py`, `test_ws_candle_writer.py`) | **144 passed, 50 skipped, 0 failed** |
| New tests only (`test_ws_candle_writer.py` 9 + `test_kairos_incident_20261216.py` 23) | **32 passed** |
| Frontend `node --test` (KAIROS freeze status, setup status, ladder report) | **22 passed, 0 failed** |
| Wider OLH / Upstox / market-data / Kavach suites | 78 passed, 4 failed. The **same 4 fail on `HEAD`** (`test_olh_after_close_20261123` ×3 rate-limiter phase tests, `test_kavach_momentum_ignition::test_fii_multiplier_defaults`), so they are unrelated. |
| Lints on changed files | clean |

The 50 skipped tests are the staging-Postgres SQL tests. `pgserver` was not installable locally.

One existing test was adjusted: `test_kairos_remediation.py::test_get_live_payload_watchdog_uses_late_freeze_trigger` moved its clock from 15:32 to 11:00 IST. Its intent (a lazy `/live` recovery during the session uses trigger `watchdog_live` with no REST retro-confirms) is unchanged. 15:32 is now deliberately outside the lazy-freeze window.

### Incident regression tests (`backend/test_kairos_incident_20261216.py`)
- **180-PARTIAL storm**, running the real feed ingest path with a fake writer: 300 instruments, 180 PARTIAL after a simulated 09:18:31 restart, 1,000 frames.
  - Each PARTIAL closes **exactly once**.
  - Writes are bounded by bar changes, not ticks.
  - Live reads emit nothing.
  - No DB or KAIROS hook runs under `_CACHE_LOCK`.
  - Stale-generation frames are dropped, and slot replenishment does not restart the feed.
- **C4 timing:**
  - a late C4 is not tradable and stays so through TERMINAL and FROZEN;
  - an on-time C4 (lag 3,000 ms) is tradable;
  - paper entry on a late signal is refused.
- **Freeze:**
  - bounded final evaluation (0.4 s budget) with honest `frozen_at`;
  - `on_time` is computed at persist: a run claiming 09:45:02 that persists at 17:53:29 is recorded as late;
  - a stuck 16-Dec run does not block the 17-Dec freeze;
  - the lock is released on exception;
  - the watchdog separates live from stuck runs;
  - an abandoned lock is reaped.
- **Exit monitor:** keeps running while the freeze is stuck; the scheduler registers the job.
- **Cycle deadline:** per-symbol persistence and clock.
- **Display status:** FROZEN only from the DB, and a missed session shows FAILED/MISSED. A page view never freezes a past date or an after-close session.
- **Tick hook:** backs off when the trade-cache reload fails.

### Before / after write rate — same scenario (`scripts/kairos_candle_write_storm_sim.py`)
The scenario: 300 instruments, 180 PARTIAL, 200 frames (about 60 s simulated), 60 ticks per frame. The old builder is loaded from `git show HEAD:` and the new one from the working tree.

| Build | Row writes | Commits | Writes/s | Commits/s | CPU |
|---|---|---|---|---|---|
| **Old (`ddf728c0`)** | 1,122,360 | 1,122,360 | **18,706** | **18,706** | 4.14 s |
| **New (working tree)** | 6,299 | 103 | **105** | **1.7** | 0.16 s |

New builder counters: `closed_total=300`, `closed_partial_total=180`, `emits_total=300`, `partial_open=0`. The remaining new-build writes are 2 s-debounced open-bar updates whose prices actually changed, plus 181 unchanged rows skipped. Production on the old build is measured at **267 rows/s and 952 commits/s after market close**. The new build writes nothing after close, because no bars change.

---

## 8. Part E — changed files and REBUILD=1 deploy procedure (documented only)

### Changed files (uncommitted)

| Status | File | +/− |
|---|---|---|
| NEW | `backend/services/ws_candle_writer.py` | 457 lines |
| NEW | `backend/test_ws_candle_writer.py` | 173 lines |
| NEW | `backend/test_kairos_incident_20261216.py` | 663 lines |
| NEW | `frontend/public/kairosFreezeStatus.js` | 107 lines |
| NEW | `frontend/test_kairos_freeze_status.js` | 73 lines |
| NEW | `scripts/kairos_candle_write_storm_sim.py` | 160 lines |
| NEW | `docs/kairos-reports/2026-12-16/KAIROS_RECOVERY_AND_REMEDIATION_FINAL.md` | this report |
| MOD | `backend/services/open_low_high/candle_builder.py` | +347 / −90 |
| MOD | `backend/services/upstox_market_feed.py` | +781 / −443 (part is re-indentation from moving work out of `_CACHE_LOCK`) |
| MOD | `backend/services/kairos/config.py` | +23 / −0 |
| MOD | `backend/services/kairos/persistence.py` | +135 / −10 |
| MOD | `backend/services/kairos/engine.py` | +34 / −3 |
| MOD | `backend/services/kairos/service.py` | +615 / −138 |
| MOD | `backend/services/kairos/scheduler.py` | +41 / −23 |
| MOD | `backend/test_kairos_remediation.py` | +2 / −2 |
| MOD | `frontend/public/kairos.js` | +54 / −35 |
| MOD | `frontend/public/kairos.html` | +2 / −1 |
| MOD | `frontend/public/kairos.css` | +19 / −0 |

**Not part of this change** (pre-existing in the working tree, do not stage blindly):
- `docs/PAPERCLIP_DEPLOY.md` (15-Dec note);
- untracked `backtesting/…`, `bowarrow/`, `.agents/`, `skills-lock.json`, `frontend/public/kairos-reports/`;
- `scripts/kairos_session_monitor*.sh`, `scripts/trigger-twcto-docker-build.sh`, `scripts/wait-twcto-docker-build.sh`.

### Deploy procedure — only after gate 2 approval. **Never `REBUILD=0`.**
`REBUILD=0` pulls GHCR `:latest`, which is pre-KAIROS (`e84caef2`; see `docs/PAPERCLIP_DEPLOY.md`), so it would deploy an app without KAIROS.

```bash
cd /Users/bipulsahay/TradeManthan
# 0. Outside 08:45–09:50 IST (the script also blocks that window). Do not use FORCE_DEPLOY.

# 1. Stage ONLY the files listed above, then commit
git add backend/services/ws_candle_writer.py backend/test_ws_candle_writer.py \
        backend/test_kairos_incident_20261216.py frontend/public/kairosFreezeStatus.js \
        frontend/test_kairos_freeze_status.js scripts/kairos_candle_write_storm_sim.py \
        backend/services/open_low_high/candle_builder.py backend/services/upstox_market_feed.py \
        backend/services/kairos/{config,persistence,engine,service,scheduler}.py \
        backend/test_kairos_remediation.py \
        frontend/public/kairos.js frontend/public/kairos.html frontend/public/kairos.css \
        docs/kairos-reports/2026-12-16/KAIROS_RECOVERY_AND_REMEDIATION_FINAL.md
git diff --cached --stat        # review
git commit -m "fix(kairos): strict candle lifecycle + batched writer; bounded freeze, C4 timing, exit monitor"

# 2. Push
git push origin main

# 3. Deploy with a local build on paperclip-vm
REBUILD=1 ./scripts/trigger-paperclip-deploy.sh
#   The script resolves origin/main to a SHA, runs `git reset --hard origin/main` on twcto_docker,
#   builds app + nginx, then stops and recreates app AND nginx (site down ~1–4 min).
#   Recreating app is the recovery restart: lock 81452002 releases, the storm stops.
#   Additive migrations (section 6) run on app startup.

# 4. Verify
curl -s https://www.tradewithcto.com/scan/health
#   + the SQL checks in section 4 (lock gone, idle-in-tx ~0, write/commit rate ~0 after close,
#     2026-12-16 still frozen=false); new columns exist; kairos.html shows "FREEZE MISSED" for 16-Dec.
#   + feed metrics: partial_open, oldest PARTIAL age, writes/s within thresholds.
```

Rollback: redeploy `ddf728c0` with `TRADEMANTHAN_REF=ddf728c0 REBUILD=1 ./scripts/trigger-paperclip-deploy.sh`. The new columns are additive and the old code ignores them.

---

## 9. Residual risks and open items

1. **SQL against real Postgres has not been run locally.** The 50 staging-PG tests were skipped. The new SQL was reviewed by hand:
   - batched candle upsert with one commit per batch;
   - write-once `COALESCE` columns;
   - monotonic `signal_late`;
   - `mark_stage2_freeze_status` only `WHERE frozen = FALSE`;
   - DDL ordering (tables are created before the `ALTER` loop).

   Run the PG suite against staging before deploy.
2. **The 16-Dec freeze thread may complete on its own** before any restart and write `frozen_at=09:45:02`, `freeze_on_time=true` (old code). If that happens, the row is dishonest. Any correction is a data decision (gate 4); the pre-state is in the backup.
3. A restart on the **old image before midnight IST** plus a `/live` page view will late-freeze 16-Dec (section 4).
4. **Plan test 8** (REST KAIROS lane) was deferred as out of approved scope.
5. **Plan test 14** (`/live` degraded mode on the server) was not implemented. It is mitigated client-side (timeout, no overlap, backoff), and the lazy freeze can no longer run off-session in a request thread. A server-side read-only degraded `/live` remains a follow-up.
6. A slow symbol is still evaluated sequentially inside a cycle. The 45 s deadline stops the loop and the next cycle resumes, but a single REST call that hangs is bounded only by its own client timeout.
7. The upload-replace guard now also checks the per-date freeze lock. An upload attempt during a live freeze is refused, as intended.

---

## 10. GO / NO-GO and approval gates remaining

**KAIROS: NO-GO** for 17-Dec until all four gates below are approved and verified.

| # | Gate | Status |
|---|---|---|
| 1 | **Recovery restart** of `app` (sequencing per section 4, preferably folded into gate 2's deploy; never kill pid 618191) | Awaiting approval |
| 2 | **Commit + push + `REBUILD=1` deploy** of the remediation (section 8; staging-PG SQL tests first) | Awaiting approval |
| 3 | **17-Dec KAIROS activation** (CSV upload / arm). Requires gates 1–2 done and post-deploy verification green. OBSERVATION mode stays on; auto orders stay off. | Awaiting approval |
| 4 | **16-Dec record decision**: keep it unfrozen and displayed as "FREEZE MISSED", or authorise a labelled late freeze. Also how to treat the row if the old thread self-persists a false "on time" freeze. | Awaiting decision |

Restart outcome: **NOT EXECUTED — awaiting approval.**
