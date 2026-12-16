# KAIROS exclusive window + 10+10 — production deployment and rollback plan

| Field | Value |
|---|---|
| Date | 2026-12-16, ~22:50 IST |
| Repo | `/Users/bipulsahay/TradeManthan` |
| Current production commit | `b576f69c` (`fix(kairos): stop candle write storm, bound freeze, reject late C4`) |
| Intended next production commit | exclusive-window + 10+10 working tree, after a later approved commit |
| This document | **Planning only.** Written from local `git status` / `git diff` / file reads. |
| Scope of this writing | Plan file only. **No application-code edits, no `git add`, no commit, no push, no production SSH, no deploy, no CSV upload, no KAIROS arm, no strategy-rule change.** |
| Staging quality gate | PASS (isolated Postgres + isolated uvicorn). Remaining gaps listed in §0.3 |
| Production / live KAIROS | **NO-GO** |

**This plan is not authorization.** Commit, push, deploy, 17-Dec CSV upload, exclusive-window live observation, and KAIROS arm each need a **separate written approval**. Deploying the code does **not** authorize 17-Dec upload or arm.

---

## 0. Two approvals, and what deploy actually changes

### 0.1 Deployment approval vs live KAIROS activation approval

| Decision | What it authorizes | What it does not authorize |
|---|---|---|
| **A. Deployment approval** | Stage the listed files, commit, push `origin main`, `REBUILD=1` deploy of **app + nginx**. Recreate those two containers. Preserve postgres and redis. Keep OBSERVATION on and auto orders off. | CSV upload, WS arm, exclusive-window live firing as a KAIROS session, auto broker orders, strategy-rule changes, production config edits, postgres/redis recreate. |
| **B. Live KAIROS activation approval** | After A has succeeded and post-deploy health is PASS: upload the day's CSV, allow scheduler WS arm, observe 09:10–09:25 / 10+10 / C3–C4 / 09:45 freeze on a live NSE session. Still observation-only unless a later order-path approval exists. | Auto broker orders. Changing C1–C4, ranking, Stage 1 thresholds, freeze time, or official-candle rules. |

Until **B** is granted: do **not** upload, do **not** click Retry WS Arm, do **not** call arm endpoints, do **not** start a live KAIROS book.

**Critical deploy side-effect (A still changes 17-Dec morning even without B):** once this code is running, the production scheduler registers `kairos_exclusive_window_0910` and `kairos_exclusive_resume_0925`. At 09:10 IST on the next weekday the exclusive window **will enter automatically** if the process is up: job guards install, non-critical jobs defer, and the shared WS universe shrinks to KAIROS + Open Low High + `NSE_INDEX`. `begin_exclusive_window()` also calls `arm_kairos_ws_tracked(source="exclusive_window_0910")`. With **no** 17-Dec upload that arm should have **zero selected FUT keys**; KAIROS must stay unarmed. OLH Phase A (09:20–09:24) is deferred until the 09:25 stagger. That is a production behaviour change for other algos.

Therefore:

- Approving **A tonight** means accepting that 17-Dec 09:10–09:25 exclusive-window machinery will run, **without** a KAIROS CSV, unless a later decision delays deploy until after 09:25 IST on 17-Dec.
- Approving **A** still leaves 17-Dec KAIROS **NO-GO** until **B**.
- Do **not** deploy inside 08:45–09:50 IST. Do **not** use `FORCE_DEPLOY` / `OLH_DEPLOY_GUARD_FORCE`.

### 0.2 Evidence already in hand (not a GO)

| Gate | Verdict | Source |
|---|---|---|
| Local exclusive-window implementation | Tests pass; production untouched | `KAIROS_EXCLUSIVE_WINDOW_AND_UNIVERSE_OPTIMISATION.md` |
| Isolated staging Postgres | PASS (215/49 PG historically; later 217 with staging URL) | `KAIROS_EXCLUSIVE_WINDOW_POSTGRES_VERIFICATION.md` |
| Final staging quality gate | PASS | `KAIROS_FINAL_STAGING_QUALITY_GATE.md` |
| Current production | `b576f69c`, 6/side, exclusive window **absent** | Gate 2B + post-Gate-2B stability |
| Qualification rules vs `b576f69c` | `engine.py` and `csv_processor.py` diffs **empty**; `MIN_BID_ASK_QTY=1000`, `MIN_QTY_RATIO=20`, ranking, C1–C4, freeze 09:45 unchanged. Cap 6→10 is the intended change. | working-tree `git diff b576f69c` |

### 0.3 Remaining staging gaps (must stay visible at approval)

These were **not** closed by the isolated quality gate. They do **not** block writing this plan. They **do** block treating staging PASS as live KAIROS GO.

| Gap | What was observed | Implication for 17-Dec |
|---|---|---|
| Feed lag empty | Isolated dashboard `#krExLatency` stayed `—` (no live frames) | First live session must measure feed lag on a real Upstox socket. Staging did not. |
| Scheduler STOPPED | Isolated app does not start the KAIROS scheduler; dashboard correctly showed `STOPPED` | Production must show scheduler **RUNNING** after deploy. Staging did not prove live cron firing of 09:10 / 09:14 / 09:25 / 09:45. |
| C3-drop telemetry | After a staging C3 drop of `BEAR1`, exclusive-bar `c3_c4.dropped_c3` stayed **0** because C3 drops leave the displayed selected list. C4 drop remained visible (`C4−1`). | Do **not** use exclusive-bar `C3−n` as the C3 source of truth. Use Stage 2 tables / `kairos_stage2_events` / selected-row `stage2_state`. |
| No live market session | Clock freeze + isolated uvicorn only. No 09:10–09:25 NSE session, no live feed arm. | Window, 10+10 live selection, subscription ownership, and 09:25 stagger are **unproven in production**. Verification belongs to the **next session**, and only if separately approved. Not tonight. |

Other residual notes: historical 11-Dec replay fixture still skipped; `kairos.js` localhost API base is `http://localhost:8000` (staging only); OLH FUT keys remain in the exclusive universe so live subscribe count can exceed 20 while selected KAIROS FUT keys stay ≤20.

---

## 1. Exact local files and changes to include

Inspected 16-Dec-2026 ~22:49 IST. `HEAD` = `b576f69c0667c8598c964099504a6e66df7f6816`. Index empty (`git diff --cached` empty). Nothing in this planning pass was staged.

Tracked exclusive-window diff vs `HEAD`: **14 modified files, +531 / −50**, of which **`docs/PAPERCLIP_DEPLOY.md` is unrelated and must stay out**. Untracked exclusive-window files are listed below. `git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py` is empty.

### 1.1 Proposed commit set (21 paths)

Stage **only** these paths, with explicit `git add --` (§3). Never `git add -A` / `-u`. Never `./scripts/release-push-and-deploy.sh -m`.

#### Application runtime (must ship together)

| Path | Change |
|---|---|
| `backend/main.py` | After schedulers start: `install_job_guards()`; if process starts inside 09:10–09:25, `begin_exclusive_window()`. |
| `backend/services/kairos/exclusive_window.py` | **New.** 09:10–09:25 exclusive window, exempt vs deferred jobs, resume stagger, snapshot telemetry. |
| `backend/services/kairos/config.py` | `MAX_STAGE2_CANDIDATES_PER_SIDE` 6→**10**; `FREEZE_MAX_SYMBOLS` 24→**32**; window 09:10–09:25; `RESUME_BATCH_GAP_SEC=8`; `RESUME_MAX_CONCURRENT=1`; `KAIROS_WS_KEY_TARGET=20`. Thresholds / freeze time / observation defaults unchanged. |
| `backend/services/kairos/persistence.py` | `CREATE TABLE` default `max_per_side` 6→10 (existing table default is **not** ALTERed). Comments/reason strings top-6→top-10. Python upsert still writes the live constant. |
| `backend/services/kairos/scheduler.py` | Jobs `kairos_exclusive_window_0910` and `kairos_exclusive_resume_0925`. 1m cycle recovers a missed 09:25 via `needs_resume()`. 09:14 arm comment top-10. |
| `backend/services/kairos/service.py` | Select/replenish max 10/side, never pad. WS arm truncates selected FUT keys to 20, then appends active-trade keys. Live payload: `exclusive_window`, `qualified_banner` = `NO QUALIFIED CANDIDATES`. |
| `backend/services/upstox_market_feed.py` | Exclusive WS owner `kairos_exclusive_window`. Non-owner subscribe changes deferred. Dead-feed recovery stays on the exclusive universe. `feed_status.exclusive_ws`. |
| `frontend/public/kairos.html` | `#krExclusiveBar`; badges `0/10`; cache-bust `kairos.css?v=12`, `kairos.js?v=12`. |
| `frontend/public/kairos.js` | Render exclusive bar; empty state `NO QUALIFIED CANDIDATES`. |
| `frontend/public/kairos.css` | Exclusive-bar styles; `.kr-freeze-banner[hidden] { display:none !important; }` (NOT_DUE must not paint FROZEN). Freeze rules unchanged. |

#### Tests and runbook

| Path | Change |
|---|---|
| `backend/test_kairos_exclusive_window.py` | **New.** Window / 10+10 / feed / resume / banner tests. |
| `backend/test_kairos_stage2.py` | Cap-10 / never-pad expectation (8 bullish in fixture stay 8). |
| `backend/test_kairos_upload_remediation.py` | `CSV_A` expects 8+7 / 15 selected, not 6+6 / 12. |
| `frontend/test_kairos_exclusive_dashboard.js` | **New.** Loads real `kairos.js` against exclusive-bar ids. |
| `docs/KAIROS_MORNING_SETUP_RUNBOOK.md` | Cap copy 6→10 / never padded. Strategy-rule sentence unchanged otherwise. |
| `docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py` | Fixture no longer asserts `len(sel)==12`; `CSV_A` under cap 10 is 8+7=15. Staging-only (`127.0.0.1` + db name contains `staging`/`test`). |

#### Reports (this delivery)

| Path | Role |
|---|---|
| `docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_AND_UNIVERSE_OPTIMISATION.md` | Implementation report |
| `docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_POSTGRES_VERIFICATION.md` | Staging PG verification |
| `docs/kairos-reports/KAIROS_FINAL_STAGING_QUALITY_GATE.md` | Final staging quality gate |
| `docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_PRODUCTION_DEPLOYMENT_PLAN.md` | This plan |
| `scripts/kairos_isolated_staging_dashboard.py` | Staging-only loopback uvicorn. Identity-guarded. Must never be pointed at production. |

Working-tree md5s at plan time (recompute immediately before staging; any drift is a STOP):

```
8f511df78b584c013b764cd99a50bdaa  backend/main.py
85e7ac1e36f308d4bfeefb51eb9d0231  backend/services/kairos/exclusive_window.py
156cc8a4663e0d359aeb6a96fb8eba2f  backend/services/kairos/config.py
3894127f746812b10e24909aa2ba7193  backend/services/kairos/persistence.py
e2d9f1697032f0c61220759cbd6ab370  backend/services/kairos/scheduler.py
37d4be2cc05f052979a1ee7467fa01d2  backend/services/kairos/service.py
3a0636ec03341bedcbf54402457be596  backend/services/upstox_market_feed.py
b4ce45272a1a5be6e8145bfc045b1035  frontend/public/kairos.js
2b386bca7ac7ac3c8f5d07c1fafbb83d  frontend/public/kairos.html
e3878f00809ddfd8eafb8df41990a78c  frontend/public/kairos.css
b647e0a24eab70876caa54f65da08dca  frontend/public/kairosFreezeStatus.js   # unchanged vs Gate 2B
```

### 1.2 Explicitly exclude (leave unstaged)

Do **not** add these, even if they appear in `git status`:

- `docs/PAPERCLIP_DEPLOY.md` (unrelated dirty file; present before exclusive-window work)
- `backtesting/` (camarilla cache, dashboards, universe files)
- `bowarrow/`
- `.agents/`
- `skills-lock.json`
- `frontend/public/kairos-reports/`
- `docs/kairos-reports/2026-12-16/` session artefacts (`.state/`, checkpoints, raw logs, incident forensics) **except** the Gate 2A fixture listed in §1.1
- `docs/kairos-reports/2026-12-15_evening_baseline.md`
- `docs/kairos-reports/CI_DEPLOY_PATH_FINDINGS_2026-12-15.md`
- `docs/kairos-reports/KAIROS_POST_GATE2B_STABILITY_REPORT.md` (production read-only evidence; not required to ship the exclusive-window code)
- `docs/kairos-reports/PROPOSED_kairos_html_reports_link.patch`
- `scripts/kairos_session_monitor.sh`, `scripts/kairos_session_monitor_remote.sh`
- `scripts/trigger-twcto-docker-build.sh`, `scripts/wait-twcto-docker-build.sh` (uncommitted CI-path restore; **do not** use `REBUILD=0`)
- Any `.env`, key, CSV, or parquet

`docs/kairos-reports/2026-12-16/raw/gate2a/` currently shows as untracked **directory** in `git status` because the parent reports folder is untracked; the **only** path under that tree that belongs in this commit is `test_gate2a_pg_remediation.py`. Adding the directory wholesale would pull storm-sim / migration / SQL artefacts. Add the **file path**, never the directory.

### 1.3 Production DB note (no ALTER in this deploy)

`CREATE TABLE IF NOT EXISTS … max_per_side INTEGER NOT NULL DEFAULT 10` does **not** change an existing production table default (still 6). No production `ALTER` is part of this plan. New session rows get `max_per_side` from Python `upsert_stage2_session(..., max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE)` which will be **10** after deploy. Existing 16-Dec row stays `max_per_side=6`. Do not rewrite 16-Dec.

---

## 2. Git diff and unexpected-file inspection procedure

Run locally. Do not SSH. Do not stage during inspection.

```bash
cd /Users/bipulsahay/TradeManthan

# Identity
git rev-parse HEAD                         # must be b576f69c0667c8598c964099504a6e66df7f6816
git fetch origin
git rev-parse origin/main                  # must equal HEAD before this deploy's commit
git status
git diff --cached --name-only              # must be empty before staging
git diff --stat
git diff --name-status

# Qualification / strategy freeze vs production
git diff b576f69c -- backend/services/kairos/engine.py backend/services/kairos/csv_processor.py
# expected: empty
git diff -- backend/services/kairos/config.py
# expected: cap 10, freeze still (9, 45), MIN_* unchanged, observation helpers unchanged

# Unexpected files: anything modified/untracked that is not in the §1.1 list
git status --porcelain
```

STOP if any of the following is true:

1. `HEAD` or `origin/main` is not `b576f69c` before the approved commit.
2. Index is not empty before staging.
3. `engine.py` or `csv_processor.py` has any diff vs `b576f69c`.
4. `MIN_BID_ASK_QTY` / `MIN_QTY_RATIO` / ranking / C1–C4 / `STAGE2_FREEZE_HHMM` / official-candle rules changed.
5. `docs/PAPERCLIP_DEPLOY.md`, `backtesting/`, `bowarrow/`, `.agents/`, monitor scripts, CI helper scripts, or `kairos-reports` HTML appear in a proposed add list.
6. Working-tree md5s of the §1.1 runtime files differ from the frozen pre-commit record (unless a later approved edit landed and hashes were re-recorded).
7. Unrelated dirty files were restored/reverted as part of this deploy. Leave them dirty and unstaged.

Review each included diff hunk for: exclusive window, 10+10, dashboard telemetry, tests. Reject drive-by edits.

Suggested proposed commit message (use only after approval):

```text
feat(kairos): exclusive 09:10–09:25 window and 10+10 Stage 2 cap
```

---

## 3. Commit prep and exact staged-file verification

Only after **deployment approval A**. Still no push until staged list matches.

```bash
cd /Users/bipulsahay/TradeManthan

# Preconditions
git diff --cached --quiet && echo "index empty"
git rev-parse HEAD   # b576f69c…

# Stage reviewed files ONLY. Explicit paths. Never: git add -A | git add -u | git add . |
# never: ./scripts/release-push-and-deploy.sh -m "..."
git add -- \
  backend/main.py \
  backend/services/kairos/config.py \
  backend/services/kairos/exclusive_window.py \
  backend/services/kairos/persistence.py \
  backend/services/kairos/scheduler.py \
  backend/services/kairos/service.py \
  backend/services/upstox_market_feed.py \
  backend/test_kairos_exclusive_window.py \
  backend/test_kairos_stage2.py \
  backend/test_kairos_upload_remediation.py \
  frontend/public/kairos.css \
  frontend/public/kairos.html \
  frontend/public/kairos.js \
  frontend/test_kairos_exclusive_dashboard.js \
  docs/KAIROS_MORNING_SETUP_RUNBOOK.md \
  docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py \
  docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_AND_UNIVERSE_OPTIMISATION.md \
  docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_POSTGRES_VERIFICATION.md \
  docs/kairos-reports/KAIROS_FINAL_STAGING_QUALITY_GATE.md \
  docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_PRODUCTION_DEPLOYMENT_PLAN.md \
  scripts/kairos_isolated_staging_dashboard.py

# Verify the index: exactly 21 paths
git diff --cached --name-only | wc -l          # must print 21
git diff --cached --name-only
git diff --cached --stat

# STOP if any excluded path is staged
git diff --cached --name-only | grep -E \
  '^(backtesting/|bowarrow/|\.agents/|skills-lock\.json|docs/PAPERCLIP_DEPLOY\.md|frontend/public/kairos-reports/|scripts/(kairos_session_monitor|trigger-twcto|wait-twcto)|docs/kairos-reports/2026-12-16/(\.state|checkpoints|raw/(c0|c1|incident|scan)))' \
  && echo "STOP: excluded file staged" || echo "index clean"

# Diff vs the allow-list file (write the 21 paths to /tmp at execution time; do not commit that /tmp file)
git diff --cached --name-only | sort > /tmp/kairos_ew_staged.txt
# compare to the §1.1 list; any extra or missing path = unstage and STOP
```

Then, and only then:

```bash
git commit -m "$(cat <<'EOF'
feat(kairos): exclusive 09:10–09:25 window and 10+10 Stage 2 cap

EOF
)"
git status                                 # excluded files still unstaged
git rev-parse HEAD                         # record NEW_SHA
```

If a hook rejects the commit: fix and create a **new** commit. Do not amend unless the user rule’s amend conditions are all true. Do not `--no-verify`.

`release-push-and-deploy.sh -m` is forbidden because it runs `git add -u` (would stage `docs/PAPERCLIP_DEPLOY.md` and any other tracked dirt) and then follows the broken `REBUILD=0` CI path.

---

## 4. Push and `REBUILD=1` deploy (never `REBUILD=0`)

Only after a successful approved commit. Recreate **app + nginx**. Preserve **postgres** and **redis**.

Why `REBUILD=1` only: GHCR `:latest` remains the 1-Sep pre-KAIROS image (`e84caef2`). `REBUILD=0` would replace the locally built `b576f69c` app with an image that has no KAIROS. `release-push-and-deploy.sh` still calls missing CI helpers and defaults to `REBUILD=0`. Details: `docs/kairos-reports/CI_DEPLOY_PATH_FINDINGS_2026-12-15.md`.

The scripted deploy:

- Blocks 08:45–09:50 IST (override flags forbidden for this change).
- Resolves `origin/main` to a commit SHA and builds app + nginx **on paperclip**.
- `docker compose stop app nginx`, removes `twcto-app*` / `twcto-nginx*` containers, `docker compose up -d --remove-orphans app nginx`.
- Does **not** recreate postgres or redis.
- Frontend must ship in nginx; restarting app alone would leave stale `kairos.js?v=11` / 6-side UI.

```bash
cd /Users/bipulsahay/TradeManthan

git push origin main
git rev-parse HEAD origin/main             # must be equal; record NEW_SHA

# Confirm still outside 08:45–09:50 IST
TZ=Asia/Kolkata date

# Fallback local build on paperclip. NEVER omit REBUILD=1. NEVER REBUILD=0.
REBUILD=1 ./scripts/trigger-paperclip-deploy.sh \
  2>&1 | tee ~/kairos_backups/kairos_ew_deploy_$(date +%Y%m%d_%H%M%S).log
```

Do **not**:

- `REBUILD=0 ./scripts/trigger-paperclip-deploy.sh`
- `./scripts/release-push-and-deploy.sh`
- `POST /scan/deploy-backend` (retired EC2 systemd path)
- Recreate postgres/redis, `docker compose down`, or volume deletes
- `FORCE_DEPLOY=1` / `OLH_DEPLOY_GUARD_FORCE=1`
- Upload CSV, arm WS, or change `KAIROS_*` env

Record from the deploy log: IST start/end, `TRADEMANTHAN_REF` (= `NEW_SHA`), `app-src-rev` / image rebuild lines, health wait success.

---

## 5. Pre-deploy baselines

Collect **after approval A** and **immediately before** recreate. Commands are listed here. **This planning pass did not execute SSH.** Use `timeout` on every SSH / tail / remote grep. Read-only: `SELECT` inside `BEGIN TRANSACTION READ ONLY`; no `pg_terminate_backend`; do not call authenticated `/api/kairos/live` (it can persist selection).

Record postgres/redis `StartedAt` **before** deploy; they must be unchanged after.

```bash
# Clock / identity (local)
TZ=Asia/Kolkata date
git rev-parse HEAD origin/main

# Public health (no SSH)
timeout 20 curl -sS https://www.tradewithcto.com/scan/health

# Containers, images, StartedAt, restart counts
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose ps && docker inspect --format "{{.Name}} {{.Image}} {{.State.StartedAt}} {{.State.Health.Status}} restarts={{.RestartCount}}" $(docker compose ps -q app nginx postgres redis)'

# Deployed source still b576f69c (exclusive_window.py must be ABSENT)
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T app sh -c "test ! -f backend/services/kairos/exclusive_window.py && echo exclusive_window_ABSENT; md5sum backend/main.py backend/services/kairos/config.py backend/services/kairos/scheduler.py backend/services/kairos/service.py backend/services/kairos/persistence.py backend/services/upstox_market_feed.py backend/services/ws_candle_writer.py"'
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T nginx md5sum /usr/share/nginx/html/kairos.js /usr/share/nginx/html/kairos.html /usr/share/nginx/html/kairos.css /usr/share/nginx/html/kairosFreezeStatus.js'

# OBSERVATION / auto orders (expect both unset → observation on, auto off)
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T app env | grep -E "^KAIROS_(OBSERVATION_ONLY|AUTO_BROKER_ORDERS)=" || echo "KAIROS flags unset (observation on, auto orders off)"'

# Redis
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T redis redis-cli PING'

# Postgres: connections, advisory locks, idle-in-tx, KAIROS counts, 16-Dec intact, 17-Dec absent
timeout 30 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T postgres psql -U trademanthan -d trademanthan -X -v ON_ERROR_STOP=1 -c "
BEGIN TRANSACTION READ ONLY;
SET LOCAL statement_timeout = 20000;
SELECT now();
SELECT state, count(*) FROM pg_stat_activity WHERE datname = current_database() GROUP BY 1 ORDER BY 1;
SELECT locktype, classid, objid, pid, granted FROM pg_locks WHERE locktype = '\''advisory'\'';
SELECT count(*) AS idle_in_tx FROM pg_stat_activity WHERE state LIKE '\''idle in transaction%'\'';
SELECT trade_date, selected_bullish_count, selected_bearish_count, max_per_side, frozen, frozen_at, missed_freeze, updated_at
  FROM kairos_stage2_sessions ORDER BY trade_date;
SELECT (SELECT count(*) FROM kairos_stage2_sessions) AS sessions,
       (SELECT count(*) FROM kairos_preopen_stocks) AS stocks,
       (SELECT count(*) FROM kairos_stage2_events) AS events,
       (SELECT count(*) FROM kairos_uploads) AS uploads,
       (SELECT count(*) FROM kairos_trades) AS trades;
SELECT count(*) AS uploads_17 FROM kairos_uploads WHERE trade_date = DATE '\''2026-12-17'\'';
SELECT count(*) AS sessions_17 FROM kairos_stage2_sessions WHERE trade_date = DATE '\''2026-12-17'\'';
SELECT xact_commit, (SELECT n_tup_ins + n_tup_upd FROM pg_stat_user_tables WHERE relname = '\''upstox_ws_intraday_1m'\'') AS candle_writes
  FROM pg_stat_database WHERE datname = current_database();
COMMIT;"'

# 15 s commit / candle-write sample (market closed → candle writes ~0; commits ~1/s post Gate 2B)
# Repeat the xact_commit / candle_writes SELECT after sleep 15; compute rates.

# Scheduler + writer + feed from app logs (bounded)
timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose logs --since 20m app 2>&1 | grep -E "Kairos|exclusive|ws_candle_writer|upstox_market_feed|scheduler|Traceback|ALERT" | tail -60'

# Optional unauthenticated probes (expect 200 HTML/JS, 401 API)
timeout 20 curl -sS -o /dev/null -w "%{http_code}\n" https://www.tradewithcto.com/kairos.html
timeout 20 curl -sS -o /dev/null -w "%{http_code}\n" https://www.tradewithcto.com/api/kairos/live
```

Expected pre-deploy (from Gate 2B / post-Gate-2B, 16-Dec evening; **re-measure**, do not copy blindly):

| Item | Last recorded |
|---|---|
| Production commit / exclusive window | `b576f69c`; `exclusive_window.py` absent; cap 6/side |
| Public health | `"status":"healthy"` |
| postgres / redis StartedAt | `2026-12-07T05:59:27Z`, restarts=0 |
| Advisory locks / idle-in-tx | 0 / 0 after Gate 2B |
| Cycle lock `81452001` / legacy freeze `81452002` | 0 |
| 16-Dec session | `frozen=f`, `max_per_side=6`, `updated_at 2026-12-16 03:48:31.760444+00` |
| All-date counts | 7 / 1308 / 109 / 9 / 0 (sessions / stocks / events / uploads / trades) |
| 17-Dec upload / session | 0 / 0 |
| After-close commits | ~1/s (storm was ~1,003/s) |
| After-close candle writes | ~0 rows/s |
| Writer | alive, one thread; `writer_starts=1` |
| Feed threads | 1 |
| OBSERVATION / auto orders | env unset |

NO-GO to start deploy if: health not healthy; postgres/redis unhealthy; 17-Dec already uploaded/armed; exclusive-window file already in the running app without this plan’s commit; storm-level commit or candle-write rates have returned; advisory lock leak; deploy clock inside 08:45–09:50 IST.

---

## 6. Safe deploy sequence

Execute only after **A**. One operator. No parallel deploy. No KAIROS UI upload.

1. Written **deployment approval A** recorded. **Activation approval B** still absent. 17-Dec remains NO-GO for upload/arm.
2. `TZ=Asia/Kolkata date` outside 08:45–09:50. Prefer tonight after close and well before 08:45 on 17-Dec, **or** after 09:50 on 17-Dec if the approver refuses 17-Dec exclusive-window side-effects without B.
3. Local inspection (§2). Working tree runtime md5s frozen.
4. Pre-deploy baselines (§5). Save outputs next to the deploy log.
5. Stage explicit paths (§3). Verify 21 files. Commit. Confirm excluded files remain unstaged.
6. `git push origin main`. Confirm `HEAD` = `origin/main` = `NEW_SHA`.
7. `REBUILD=1 ./scripts/trigger-paperclip-deploy.sh` with log tee. No `REBUILD=0`. No force flags.
8. Wait for script health (`http://127.0.0.1:8080/scan/health` on the VM, then public `/scan/health`).
9. Confirm postgres/redis `StartedAt` **unchanged**. Confirm app+nginx images/containers **new**, healthy, restarts=0.
10. Confirm running files match `NEW_SHA` md5s, including **presence** of `backend/services/kairos/exclusive_window.py`, `MAX_STAGE2_CANDIDATES_PER_SIDE = 10`, HTML `kairos.js?v=12`.
11. Confirm OBSERVATION defaults, **no** 17-Dec upload, **no** WS arm, exclusive bar OFF (outside 09:10–09:25), scheduler RUNNING on the **production** process (staging gap: isolated app showed STOPPED).
12. Do **not** upload. Do **not** arm. Do **not** change env. Leave 16-Dec row untouched.
13. Post-deploy health (§7). If any rollback trigger fires, execute §7.3 outside 08:45–09:50.
14. Stop. Live window / 10+10 / ownership / stagger checks wait for the **next session** and approval **B** (§9). Not tonight unless B is explicitly granted.

Tonight (16-Dec after close) a successful A-only deploy can prove: new code is running, health, locks, writer, OBSERVATION, 10/side **UI labels**, exclusive bar **OFF**. It cannot prove live feed lag, 09:10 deferral, 10+10 selection, subscription ownership, or 09:25 stagger.

---

## 7. Post-deploy health and rollback criteria

### 7.1 Immediate post-deploy checks (A only; still no upload)

```bash
timeout 20 curl -sS https://www.tradewithcto.com/scan/health

timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose ps && docker inspect --format "{{.Name}} {{.Image}} {{.State.StartedAt}} restarts={{.RestartCount}}" $(docker compose ps -q app nginx postgres redis)'

timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T app md5sum backend/main.py backend/services/kairos/exclusive_window.py backend/services/kairos/config.py backend/services/kairos/persistence.py backend/services/kairos/scheduler.py backend/services/kairos/service.py backend/services/upstox_market_feed.py && docker compose exec -T nginx md5sum /usr/share/nginx/html/kairos.js /usr/share/nginx/html/kairos.html /usr/share/nginx/html/kairos.css'

timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T app grep -n "MAX_STAGE2_CANDIDATES_PER_SIDE\|EXCLUSIVE_WINDOW_START_HHMM\|KAIROS_WS_KEY_TARGET\|FREEZE_MAX_SYMBOLS" backend/services/kairos/config.py'

timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose exec -T app env | grep -E "^KAIROS_(OBSERVATION_ONLY|AUTO_BROKER_ORDERS)=" || echo "KAIROS flags unset (observation on, auto orders off)"'

timeout 25 ./scripts/paperclip-ssh.sh \
  'cd /home/ubuntu/twcto && docker compose logs --since 15m app 2>&1 | grep -E "exclusive-window|ws_candle_writer|Traceback|ALERT|Kairos" | tail -50'

timeout 20 curl -sS -o /dev/null -w "%{http_code}\n" https://www.tradewithcto.com/kairos.html
timeout 20 curl -sS https://www.tradewithcto.com/kairos.html | grep -E "kairos.js\?v=12|0/10|krExclusiveBar"
timeout 20 curl -sS -o /dev/null -w "%{http_code}\n" https://www.tradewithcto.com/api/kairos/live
# expect /api/kairos/live = 401 unauthenticated; HTML/JS/CSS = 200
```

Repeat the §5 Postgres lock / idle-in-tx / count / 16-Dec / 17-Dec queries and a 15 s + 60 s commit/candle sample.

| # | Check | Pass |
|---|---|---|
| 1 | Public `/scan/health` | healthy; database ok |
| 2 | app + nginx | new containers, healthy, restarts=0 |
| 3 | postgres + redis | same StartedAt as pre-deploy; healthy; redis `PONG` |
| 4 | Running md5s | match frozen working-tree hashes; `exclusive_window.py` present |
| 5 | Cap / window constants | 10 / 09:10 / 20 / freeze symbols 32 |
| 6 | nginx HTML | `kairos.js?v=12`, badges `0/10`, `#krExclusiveBar` present |
| 7 | `/api/kairos/live` | not 502/504; 401 without auth is OK |
| 8 | Writer | one start after recreate; no duplicate-writer alert |
| 9 | Locks | advisory 0 outside a live cycle; idle-in-tx ~0 |
| 10 | Commit / candle rates after close | far below storm (~1,003 commits/s, ~280 candle rows/s); Gate 2B after close ~1 commit/s and ~0 candle rows/s |
| 11 | 16-Dec row | unchanged (`frozen=f`, same `updated_at`) |
| 12 | 17-Dec | still no upload / no session |
| 13 | OBSERVATION | flags unset or observation true; auto orders false |
| 14 | Logs | no new KAIROS Traceback; exclusive-window guards wrapped; known non-blocking `No module named 'strategy'` may remain |
| 15 | Exclusive window | OFF outside 09:10–09:25 |

Authenticated `/live` or `/status` after close is optional and **not** required for A. If used: exclusive `active=false`; `MAX` displayed 10; scheduler running on production.

### 7.2 Rollback criteria (any one → rollback)

- Public health not healthy after the script’s wait, or nginx 502/503/504 on `/kairos.html` / `/scan/health`.
- app or nginx crash loop / not healthy.
- postgres or redis recreated, restarted, or unhealthy (this deploy must not touch them; if they moved, stop and investigate before any further recreate).
- Running code is not `NEW_SHA` (stale `b576f69c` or accidental `REBUILD=0` pre-KAIROS image).
- `exclusive_window.py` missing after a claimed exclusive-window deploy.
- Cap still 6 in running `config.py`, or HTML still `kairos.js?v=11` / `0/6`.
- Candle write storm returns (hundreds of commits/s or repeated PARTIAL upserts after close).
- Advisory lock leak (`81452001` / `81452002` / per-date freeze key held with no live owner) or idle-in-tx climbing toward the 16-Dec incident (20+).
- Process fails to start schedulers; exclusive-window guard install exception leaves jobs unwrapped **and** health failing.
- 16-Dec session mutated, 17-Dec uploaded/armed without approval B, or OBSERVATION/auto-order flags changed.
- Tracebacks in exclusive-window begin/resume or feed owner path that prevent health.

### 7.3 Rollback procedure (outside 08:45–09:50 IST)

Pin previous production source. Do not `REBUILD=0`. Do not recreate postgres/redis. Do not kill DB backends by hand. Recreating app releases in-process locks.

```bash
# Preferred: rebuild previous known-good commit on paperclip
TRADEMANTHAN_REF=b576f69c0667c8598c964099504a6e66df7f6816 \
  REBUILD=1 ./scripts/trigger-paperclip-deploy.sh \
  2>&1 | tee ~/kairos_backups/kairos_ew_rollback_$(date +%Y%m%d_%H%M%S).log

# After rollback health: exclusive_window.py ABSENT; cap 6; kairos.js?v=11; OBSERVATION defaults;
# 16-Dec unchanged; postgres/redis StartedAt still the pre-deploy values.
```

If `origin/main` already contains `NEW_SHA`, a later `git revert` of that commit is a **separate** approved git action so `main` matches the rolled-back runtime. Pinning `TRADEMANTHAN_REF=b576f69c` restores production without waiting for revert, but the next `REBUILD=1` from `main` would redeploy `NEW_SHA` unless revert landed first.

Old code restores 6/side and removes the exclusive window. Candle-storm fix from `b576f69c` remains. 16-Dec late-freeze display behaviour of `b576f69c` remains. No DB downgrade: `max_per_side` default 10 in `CREATE TABLE` never applied to the existing table; session rows written as 10 while new code ran would be left as stored values.

---

## 8. OBSERVATION on, auto orders off

Defaults in `backend/services/kairos/config.py` (unchanged by this work):

- `kairos_observation_only()` → `KAIROS_OBSERVATION_ONLY` default **True**
- `kairos_auto_broker_orders_enabled()` → **False** whenever observation is on; `KAIROS_AUTO_BROKER_ORDERS` default **False**

Pre- and post-deploy: both env vars unset on the app container (Gate 2B / post-Gate-2B). This deploy must **not** set them.

After A: dashboard MODE chip must remain **OBSERVATION**. No broker auto-order path. Manual chart orders are out of scope and must not be used as a substitute activation.

If either flag is set to disable observation or enable auto orders: **NO-GO**, rollback candidate, do not upload.

---

## 9. Next-session verification (not tonight unless B is approved)

17-Dec-2026 is a Thursday. These checks need a live NSE session, production scheduler, and live feed. Staging did not run them (§0.3). **Do not perform upload/arm tonight.** If A is deployed tonight without B, 09:10 exclusive machinery may still run with an empty KAIROS book; observe that read-only, without uploading.

Do **not** deploy or restart inside 08:45–09:50.

### 9.1 If B is **not** approved (A-only)

Read-only at 09:10–09:25 on 17-Dec:

- Exclusive window ON; deferred job list non-empty after competing crons; health / feed supervision / `kairos_exit_monitor` still firing.
- KAIROS WS keys **0** (no upload). Must not arm a leftover book.
- Shared universe smaller than the normal ~full F&O set; OLH + `NSE_INDEX` still present.
- 09:25: window OFF; deferred jobs resume serially; `backlog_storm` false.
- No CSV upload. No Retry WS Arm click.

Any KAIROS arm with keys, or any upload, without B is a rollback/incident, not a successful observation.

### 9.2 If B **is** approved (observation session)

| Time IST | Check |
|---|---|
| Before 09:10 | Upload window per runbook. Cap display 10/side. Ranking unchanged. Never pad. Zero qualify → `NO QUALIFIED CANDIDATES`. |
| 09:10 | `kairos_exclusive_window_0910` fires. Window ON. Owner `kairos_exclusive_window`. Scheduler **RUNNING** (production; staging showed STOPPED). |
| 09:10–09:14 | Selected FUT keys ≤20. Unselected Stage 1 names not subscribed. Essential OLH + index kept. Non-owner subscribe deferred (`deferred_changes`). No unnecessary full feed restart. |
| 09:14 | `kairos_ws_arm_0914` arms selected FUTs only. |
| 09:15–09:18 | C1–C4 on official candles. C3 replenishment never beyond 10/side. Exclusive-bar C3 count **not** trusted (§0.3); use DB events / row states. |
| 09:10–09:25 | Health, pool watchdog, feed supervision, KAIROS 1m cycle, exit monitor 30 s continue. Competing scanners/OLH Phase A deferred. Feed lag **numeric**, not `—`. |
| 09:25 | Restore full shared universe (incremental if socket live). Staggered serial resume, `RESUME_MAX_CONCURRENT=1`, 8 s batch gap, OLH catch-up first. No backlog storm. |
| 09:45 | Freeze unchanged. Independent exit monitoring continues. |

Record: selected bull/bear counts and symbols, KAIROS key count, universe key count, feed threads, full_restarts delta, deferred ids, resume `max_concurrent`, C3/C4 from DB.

---

## 10. Monitoring thresholds

Use after A (tonight, closed market) and, if B is later approved, through the first live session. Staging could not supply live lag/write numbers.

| Signal | Closed-market after A (tonight) | Live 09:10–09:25 (next session, if observed) | Act |
|---|---|---|---|
| Feed lag | `—` or idle is acceptable after close | Must become numeric once frames arrive. Investigate if last ingest / p50 **> 2 s** sustained; **> 5 s** growing = incident. 16-Dec storm drove lag to tens of seconds. | Live lag empty **during** 09:15–09:25 with an armed socket = NO-GO for continuing the session. |
| Candle writes | ~0 rows/s after close (Gate 2B) | Writer upserts should track **changed** bars, not a PARTIAL storm. Local 20-instrument sim was 20 rows / 1 commit; production will be higher but must stay batched. | Hundreds of candle row updates/s or identical PARTIAL rewrites = storm regression → rollback if still in A window; halt session if live. |
| DB commits | ~1/s after close (post Gate 2B). Storm was ~1,003/s | Opening traffic is higher than overnight; still must not return to ~10³ commits/s | 15 s sample **> 50 commits/s** after close, or live rate climbing without bound → incident |
| Writer | `writer_alive`, one thread, `duplicate_writer_start_blocked=0`, pending bounded | same | Second writer or pending unbounded → incident |
| Feed threads | 1 | 1 (dead-feed recovery allowed; must stay on exclusive universe in-window) | `concurrent_feed_threads > 1` sustained → incident |
| Full restarts | 0 extra after deploy settle | In-window identical universe = no-op; avoid restart storms | Repeated full restarts 09:10–09:25 → incident |
| Scheduler latency | Production scheduler RUNNING; jobs registered including 09:10/09:25 | 1m cycle at :03 from 09:16; freeze 09:45 | Cycle skip / misfire / exclusive resume missed past 09:26 without `needs_resume` recovery → incident. Isolated STOPPED is **not** acceptable on production. |
| Locks | advisory 0; idle-in-tx ~0 | Cycle lock held only for the cycle; freeze lock only around 09:45 | Leak like 16-Dec `81452002` held for hours → incident / rollback |
| C3 / C4 | n/a tonight | C3 at 09:15 colour; C4 on 09:16/09:17 close; late C4 rejected (`C4_DETECTION_GRACE_SEC=120`). Replenish ≤10/side. | Missed official-candle eval, retrospective signals, or >10 active/side → session NO-GO. Ignore exclusive-bar `C3−0` if DB shows C3 drops. |
| Exit monitoring | job registered, 30 s | Heartbeat advances during 09:15–15:30 even if freeze is busy | Exit monitor silent > 90 s in session → incident |
| Idle-in-tx | ~0 | ~0 | Climb toward 20+ as on 16-Dec → incident |
| `/live` latency | 401 unauth OK | authenticated `/live` must not 504 | 504/500 storm → incident |

Logs: `kairos exclusive window STARTED/ENDED`, `exclusive window deferred subscribe`, `ws_candle_writer started`, `kairos 09:25 exclusive window resume`. `RESUME_MAX_CONCURRENT` must stay 1.

---

## 11. First-live-session observation checklist

Only after **B**. Observation mode. Auto orders off. One operator on `kairos.html` plus read-only DB/log probes.

**Before 09:00**

- [ ] A completed; production on exclusive-window SHA; post-deploy §7 PASS
- [ ] B written; still no auto orders
- [ ] OBSERVATION chip; WS not armed until upload path says so
- [ ] Health, redis PONG, postgres locks 0, writer one thread
- [ ] 16-Dec row still the historical unfrozen record; do not rewrite it

**09:00–09:10**

- [ ] CSV upload once; 409 means keep existing day
- [ ] Selected counts = `min(qualified, 10)` per side; never padded
- [ ] If both sides empty: **NO QUALIFIED CANDIDATES**
- [ ] Ranking matches Stage 1 (`qty_ratio_infinite`, then `qty_ratio`)

**09:10**

- [ ] Exclusive bar ON `09:10–09:25`; countdown running
- [ ] Scheduler RUNNING (not STOPPED)
- [ ] Deferred jobs appear as competing crons fire
- [ ] Health / OLH feed supervision / exit monitor still scheduled

**09:14–09:18**

- [ ] WS keys = selected FUT (+ active-trade keys if any) ≤20 selected
- [ ] OLH / index still subscribed
- [ ] Feed lag numeric
- [ ] Writes/commits on exclusive bar numeric
- [ ] C3/C4 from tables/events, not exclusive-bar C3 alone
- [ ] No feed restart storm; feed threads = 1

**09:25**

- [ ] Window OFF; deferred `none` after resume
- [ ] Universe restored; OLH catch-up ran
- [ ] Resume serial; `backlog_storm` false

**09:45–15:30**

- [ ] Freeze persists on time; independent exit monitor continues
- [ ] No auto broker orders
- [ ] Locks released after freeze

**After close**

- [ ] Write a session report. Exclusive-window live GO/NO-GO is that report’s job. This plan does not grant it.

---

## 12. NO-GO conditions and rollback triggers

### 12.1 NO-GO (do not start A, or do not start B)

**Do not deploy (A) if:**

- This plan is the only artefact; **A has not been explicitly approved**.
- `origin/main` is not `b576f69c` before the exclusive-window commit.
- Staged set ≠ the 21 paths; any excluded file is staged; `git add -A`/`-u` or `release-push-and-deploy.sh -m` was used.
- Strategy files `engine.py` / `csv_processor.py` differ from `b576f69c`, or thresholds/C1–C4/freeze time changed.
- Clock is inside 08:45–09:50 IST.
- Intent is `REBUILD=0` or the CI helper path.
- Production health, postgres, or redis is already failed.
- 17-Dec CSV is already uploaded or WS already armed.
- Operator cannot keep OBSERVATION on / auto orders off.

**Do not activate live KAIROS (B) if:**

- A has not succeeded, or §7 post-deploy checks failed.
- Staging gaps in §0.3 are being treated as closed without a live session.
- Feed lag still empty **and** the plan is to arm into 09:15 anyway.
- Production scheduler not RUNNING after deploy.
- Any intent to enable auto orders.
- Intent to upload/arm **tonight** (16-Dec after close) or inside 08:45–09:50 without a written exception.
- Exclusive-bar C3 telemetry is the only C3 monitor.
- 16-Dec record rewrite is bundled into activation.

**A without B:** 17-Dec upload/arm remain NO-GO even if the exclusive window fires on an empty book.

### 12.2 Rollback triggers (after A started)

Same as §7.2. Also:

- Accidental `REBUILD=0` / pre-KAIROS image.
- postgres/redis recreate.
- Storm-level commits or candle writes.
- Lock leak / idle-in-tx incident pattern.
- App cannot serve `/scan/health` or `/kairos.html`.
- Running tree missing exclusive-window files after a claimed successful deploy.
- Observation disabled or auto orders enabled by the deploy.
- 17-Dec upload or arm without B.

Rollback command: §7.3, outside 08:45–09:50, `REBUILD=1`, pin `b576f69c`.

### 12.3 What this planning pass did not do

- Did not modify application code.
- Did not `git add`, commit, or push.
- Did not SSH to production, restart, or deploy.
- Did not upload CSV or arm KAIROS.
- Did not change strategy rules, OBSERVATION, or production config.
- Did not treat staging PASS as production GO.

---

**PLAN READY — NOT AUTHORIZED FOR EXECUTION. KAIROS REMAINS NO-GO.**
