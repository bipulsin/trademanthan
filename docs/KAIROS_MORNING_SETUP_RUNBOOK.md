# KAIROS Morning Setup — Upload Safety Runbook

Remediation for the 15-Dec-2026 Morning Setup incident (CSV/Stage 1/persist/WS arm
succeeded server-side; the browser saw response-delivery failures; a re-upload then
deleted Stage 2 data). Strategy rules (C1–C4, ranking, 09:45 freeze, official
candles, observation mode) are unchanged. Stage 2 cap is 10/side (never padded).

## No production deploys 09:00–09:50 IST on trading days

- `scripts/trigger-paperclip-deploy.sh` blocks **08:45–09:50 IST** (OLH 08:45–09:35 +
  KAIROS to 09:50). It applies every day (it does not consult the holiday calendar).
- Override only if intentional: `OLH_DEPLOY_GUARD_FORCE=1` (or `FORCE_DEPLOY=1`).
- A restart in this window loses the in-memory WS arm state and can drop C3/C4
  evaluations (09:15–09:18) or the 09:45 freeze.
- Before the fix, the guard compared `0915`-style times numerically; Bash treats
  leading-zero values as octal, so every 08:xx/09:xx check errored and the guard
  **never blocked**. It now parses with `10#`.

## Upload lifecycle

`POST /api/kairos/upload` (sync handler → threadpool; never blocks the event loop):

1. Read CSV (max 10 MB) → `413 CSV_TOO_LARGE`.
2. Parse Stage 1 (rules unchanged) → `400 CSV_INVALID`.
3. SHA-256 of the raw CSV bytes. Fast read-only pre-check:
   - same hash already active for the trade date → `200 IDEMPOTENT_EXISTING`
     (nothing written, no enrichment work);
   - otherwise refuse early if replacement would be unsafe → `409`.
4. Enrich (equity keys, sector badges, FUT contracts for the top 10/side), rank, select.
5. One DB transaction under a per-trade-date advisory lock (15 s lock timeout):
   re-check, then insert upload + Stage 1 rows + upsert the day's Stage 2 session.
6. Respond. WS arming is queued **after** the response (`status.ws = PENDING`).
   Stage 2 cycles are owned by the scheduler (the upload no longer runs `run_1m_cycle`
   or builds the live payload).

Response `status` block: `csv` / `stage1` / `session` / `ws` / `mode`.

| HTTP | `code` | Meaning |
|---|---|---|
| 200 | `CREATED` / `REPLACED` / `IDEMPOTENT_EXISTING` | Stage 1 + session persisted |
| 400 | `CSV_INVALID` | Nothing saved |
| 409 | `STAGE2_STARTED` | Day protected (events / trades / frozen / evaluated rows exist) |
| 409 | `DIFFERENT_CSV_EXISTS` | Different CSV after the pre-market replace window |
| 409 | `STAGE2_CYCLE_RUNNING` | A Stage 2 cycle/freeze holds its lock |
| 409 | `UPLOAD_IN_PROGRESS` | Another upload for the date holds the lock |
| 413 | `CSV_TOO_LARGE` | Nothing saved |
| 500 | `UPLOAD_FAILED` | Not saved; safe to upload the same CSV again |

If an unexpected error happens after the commit, the handler checks whether this exact
CSV is persisted and returns 200 with a `warning` instead of a generic failure.

## Idempotency / Stage 2 protection

- `kairos_uploads.csv_sha256`, `request_id`, `superseded` (additive columns).
- Partial unique index `ux_kairos_uploads_active_hashed`: at most one active hashed
  upload per trade date.
- A **different** CSV may replace the day only when **all** hold: before 09:15 IST on
  the trade date (or a future date), no Stage 2 evidence, no cycle/freeze lock held.
  Replacement supersedes old upload rows, deletes Stage 1 rows and the non-frozen
  session; it never deletes `kairos_stage2_events` or `kairos_trades`.
- Legacy (pre-fix, unhashed) uploads with Stage 2 evidence are protected the same way.
- There is no force/replace option on the normal upload. Recovering a wrong CSV after
  Stage 2 has started requires a separate, explicitly approved admin procedure.

## Legacy (pre-hash) same-day records — admin recovery

Only possible on the deploy day: rows uploaded by the old code have `csv_sha256 IS NULL`,
so a same-day upload can never match them by hash. Outcomes (nothing is written on 409):

| Legacy day state | Same or different CSV | Result |
|---|---|---|
| Stage 2 evidence (events / trades / frozen / evaluated rows) | either | `409 STAGE2_STARTED` |
| No evidence, at/after 09:15 IST | either | `409 DIFFERENT_CSV_EXISTS` |
| No evidence, before 09:15 IST | either | `200 REPLACED` (old upload rows kept, `superseded = TRUE`) |

Nothing auto-migrates, backfills `csv_sha256`, or deletes legacy rows.

1. **Default: no action.** A 409 means the stored day is intact and the scheduler keeps
   evaluating it. Confirm on the dashboard (`/live`: candidates, C3/C4, session, frozen).
2. Inspect read-only if needed:
   ```sql
   SELECT id, uploaded_at, filename, total_rows, csv_sha256, superseded
     FROM kairos_uploads WHERE trade_date = :td ORDER BY id;
   SELECT (SELECT COUNT(*) FROM kairos_stage2_events WHERE trade_date = :td) AS events,
          (SELECT COUNT(*) FROM kairos_trades        WHERE trade_date = :td) AS trades,
          (SELECT frozen FROM kairos_stage2_sessions WHERE trade_date = :td) AS frozen;
   ```
3. Wrong legacy CSV **before 09:15 with no Stage 2 evidence**: upload the correct CSV
   normally (step 3 of the table).
4. Wrong legacy CSV **after Stage 2 started**: keep the day as recorded (observation
   mode; C3 depends on the 09:15 candle and late confirmations are never retrospective,
   so a replacement cannot rebuild the day). Note it in the trade log; the next day
   uploads are hashed. Never delete events / trades / sessions to force an upload. Any
   exception needs written approval and a prior `COPY ... TO` backup of all five KAIROS
   tables for that `trade_date`.

## Stage 2 advisory locks

`try_advisory_lock` holds each session lock (`PG_LOCK_KAIROS_1M_CYCLE`,
`PG_LOCK_KAIROS_FREEZE`) on a dedicated AUTOCOMMIT NullPool connection until
`advisory_unlock`, outside the app pool. Before 15-Dec evening the lock connection was
committed back into the app pool: `advisory_unlock` then ran on another backend (silent
no-op), the lock leaked, and later 1m cycles were skipped (`cycle lock held by another
worker`) unless they happened to draw the leaked connection. Callers: scheduler 1m tick
and `POST /refresh` (cycle), 09:45 job / watchdog / `GET /live` after 09:45 / cycle
cutoff (freeze). The upload replace path probes both locks with `pg_try_advisory_xact_lock`.

## WS arm retry

- `POST /api/kairos/arm-ws` — idempotent re-arm using persisted FUT keys (de-duplicated
  set; the feed thread is not restarted when keys are unchanged). Never overlaps
  another arm: `409 WS_ARM_IN_PROGRESS`; failure → `503 WS_ARM_FAILED` with the reason.
- `GET /api/kairos/ws-state` and `/live → ws.state`: status (`NOT_ARMED`, `PENDING`,
  `IN_PROGRESS`, `OK`, `FAILED`), connection, Kairos key count, total subscribed,
  last arm time/source/duration, attempts, last error (redacted).
- The 09:14 scheduler arm still runs (now through the same tracked/non-overlapping path,
  `source=scheduler_0914`). Promotion and post-freeze re-arms are unchanged. After 09:14
  a failed arm needs the Retry button.

## Frontend (kairos.html Morning Setup)

- 60 s client timeout. Timeout / network / 5xx = outcome unknown → poll `/live`
  (never re-sends the upload). The browser hashes the file and compares it with
  `/live → setup.csv_sha256` to say whether *this* file was processed.
- Independent chips: CSV / STAGE 1 / SESSION / WS / MODE, plus a headline such as
  `STAGE 1 COMPLETE — WS DISCONNECTED. RETRY WS ARMING.`
- `Retry WS Arm` appears in the modal and the ops bar when WS is failed/disconnected/not armed.
- Loading always clears; double submit blocked; 409 shown as "NOT APPLIED — EXISTING DATA KEPT".

## Logs

- Structured lines: `kairos_ops event=<upload_start|upload_idempotent|upload_persisted|
  upload_http|ws_arm|ws_arm_skipped> rid=… td=… sha=<16 hex> …` (tokens redacted).
- Written to the root app log **and** a rotating `logs/kairos_ops.log` (10 MB × 14).
- In twcto_docker, `/app/logs` is the named volume `twcto_logs`, so these files survive
  image rebuilds and container recreation. Container stdout (uvicorn access logs,
  `docker compose logs`) is lost when the deploy script runs `docker rm -f`; that is
  why upload HTTP status is also logged to the file. Optional twcto_docker follow-up
  (not done here): ship stdout to a persistent driver or bind-mount, if access logs
  are needed after recreation.

```bash
./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose exec -T app tail -n 200 /app/logs/kairos_ops.log'
```

## Local / staging verification

```bash
# isolated Postgres only (never production)
export KAIROS_STAGING_DATABASE_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local
python3 -m pytest backend/test_kairos*.py -q   # 147 passed, 1 skipped (15-Dec audit)
node --test frontend/test_kairos_setup_status.js   # 11/11
```
