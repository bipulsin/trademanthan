-- Gate 2B post-deploy verification (READ ONLY). Run via:
--   ./scripts/paperclip-ssh.sh 'cd /home/ubuntu/twcto && docker compose exec -T postgres \
--       psql -U trademanthan -d trademanthan -X -v ON_ERROR_STOP=1 -f -' \
--     < docs/kairos-reports/2026-12-16/raw/gate2a/gate2b_verify_ro.sql
-- Pre-deploy baseline (20:52 IST 16-Dec): lock 81452002 held by pid 618191; 25 idle-in-tx;
-- ~994 commits/s; upstox_ws_intraday_1m ~280 rows/s (market closed).
\pset footer off
BEGIN TRANSACTION READ ONLY;
SET LOCAL statement_timeout = 20000;
SELECT now() AS db_now;

-- 1) Legacy freeze lock 81452002 must be gone (expect 0 rows).
SELECT 'legacy_81452002' AS lock, pid, granted FROM pg_locks
 WHERE locktype = 'advisory' AND classid = 0 AND objid = 81452002;

-- 2) Per-date freeze locks (key 81452002*10^8 + yyyymmdd); expect 0 rows outside a live freeze.
--    16-Dec: classid 1896452 objid 901827424   17-Dec: classid 1896452 objid 901827425
SELECT 'per_date_freeze' AS lock, classid, objid, pid, granted FROM pg_locks
 WHERE locktype = 'advisory' AND classid = 1896452 AND objid IN (901827424, 901827425);

-- 3) Connection states (expect idle in transaction ~0).
SELECT state, count(*) FROM pg_stat_activity WHERE datname = 'trademanthan' GROUP BY 1 ORDER BY 1;

-- 4) 16-Dec session untouched (expect frozen=f, frozen_at NULL, freeze_trigger NULL).
SELECT trade_date, frozen, frozen_at, freeze_trigger, freeze_on_time, missed_freeze,
       freeze_status, freeze_started_at, freeze_failure_reason, final_eval_partial, updated_at
  FROM kairos_stage2_sessions WHERE trade_date = '2026-12-16';

-- 5) Additive columns present (expect 10 rows).
SELECT table_name, column_name FROM information_schema.columns
 WHERE table_name IN ('kairos_preopen_stocks', 'kairos_stage2_events', 'kairos_stage2_sessions')
   AND column_name IN ('detected_at', 'c4_candle_close_at', 'detection_lag_ms', 'tradable', 'freeze_status',
                       'freeze_started_at', 'freeze_failure_reason', 'final_eval_partial')
 ORDER BY 1, 2;

-- 6) Row counts unchanged vs backup (7 / 1308 / 109 / 9 / 0 all dates).
SELECT (SELECT count(*) FROM kairos_stage2_sessions) AS sessions, (SELECT count(*) FROM kairos_preopen_stocks) AS stocks,
       (SELECT count(*) FROM kairos_stage2_events) AS events, (SELECT count(*) FROM kairos_uploads) AS uploads,
       (SELECT count(*) FROM kairos_trades) AS trades;

-- 7) Write-rate sample start.
SELECT xact_commit AS c0, (SELECT n_tup_ins + n_tup_upd FROM pg_stat_user_tables WHERE relname = 'upstox_ws_intraday_1m') AS w0
  FROM pg_stat_database WHERE datname = current_database();
COMMIT;
SELECT pg_sleep(15);
BEGIN TRANSACTION READ ONLY;
-- 7) Write-rate sample end: (c1-c0)/15 commits/s, (w1-w0)/15 candle rows/s. After close expect w ~0.
SELECT xact_commit AS c1, (SELECT n_tup_ins + n_tup_upd FROM pg_stat_user_tables WHERE relname = 'upstox_ws_intraday_1m') AS w1
  FROM pg_stat_database WHERE datname = current_database();
COMMIT;
