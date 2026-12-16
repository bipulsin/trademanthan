# KAIROS exclusive window and universe optimisation

| Field | Value |
|---|---|
| Date | 2026-12-16 (local implementation) |
| Repo | `/Users/bipulsahay/TradeManthan` |
| Base commit | `b576f69c` — candle write-storm / freeze / late-C4 remediations |
| Scope | Local code + tests + this report. **No commit, push, deploy, production SSH, CSV upload, KAIROS arm, auto orders, OBSERVATION change, or production DB.** |
| Prior production Gate 1 cap | 6/side |
| Requested cap | **10/side** (ranking and Stage 1 thresholds unchanged) |
| Verdict | **NO-GO** for production / live KAIROS |

A previous agent attempt left **no** exclusive-window files. Working tree at start had only an unrelated `docs/PAPERCLIP_DEPLOY.md` edit plus existing untracked artefacts. This work does not duplicate a half-written implementation.

---

## 1. Architecture

```
09:10 IST  kairos_exclusive_window_0910
              ├─ wrap APScheduler jobs (scheduler stays running)
              ├─ begin exclusive WS universe (one owner)
              └─ arm selected FUT keys if Stage 2 already selected

09:10–09:25  exclusive window
              ├─ EXEMPT jobs keep firing (health, feed supervision, KAIROS, exit)
              ├─ DEFER jobs coalesce (one catch-up later)
              ├─ WS: selected KAIROS FUT (≤20) + NSE_INDEX + OLH provider keys
              └─ non-owner subscribe changes recorded, not applied

09:14        KAIROS priority WS arm (selected FUT only)
09:15–09:18  C1–C4 on official candles (unchanged)
09:25        kairos_exclusive_resume_0925
              ├─ restore full shared universe (incremental sub/unsub if live)
              └─ resume deferred jobs serially in staggered batches

09:45        Stage 2 freeze (unchanged)
all session  independent exit monitor every 30s (unchanged)
```

The entire scheduler is **not** paused. Jobs are wrapped after all schedulers start (`install_job_guards` in `backend/main.py`). If the process starts inside 09:10–09:25, the window is entered immediately. If the 09:25 job is missed, the 1m cycle calls `needs_resume()` and recovers.

OBSERVATION remains the default. Auto broker orders stay gated off.

---

## 2. Deferred vs exempt jobs

Inspection covered APScheduler modules started from `backend/main.py`: KAIROS, Smart Future Algo, Open Low High, Arbitrage Daily Setup, MomentX, Camarilla Edge, Stock Options, Commodities Div, Tarang, plus feed sidecars.

### Exempt (must keep running 09:10–09:25)

| Class | Job ids / prefixes |
|---|---|
| KAIROS strategy | `kairos_*` including `kairos_1m_cycle`, `kairos_ws_arm_0914`, freeze, watchdog, exclusive start/resume |
| Independent exit | `kairos_exit_monitor` (30s) |
| Health | `smart_future_health_check_*` |
| Lock / pool / safety | `smart_future_pool_watchdog`, `smart_future_entry_slip_monitor` |
| Feed supervision | `open_low_high_eq_silent_stall`, `open_low_high_zero_tick_minute`, `open_low_high_ws_check_0915`, `open_low_high_ws_keepalive`, `open_low_high_ws_zero_force_rest_0916` |
| Scheduler / feed health | `tarang_heartbeat`, `tarang_watchdog`, `tarang_feed_health`, `momentx_status_tick` |

Feed-supervision jobs may run, but they **cannot** restart the shared socket during the window. Subscription changes go through the exclusive-window owner.

### Deferred (non-critical / competing)

| Class | Job ids |
|---|---|
| 09:10 competitors | `arbitrage_dailySetup_910`, `arbitrage_dailySetup_920`, `smart_future_premarket_watchlist`, `smart_future_fin_sentiment_9_17` |
| DB / REST heavy | `centralized_market_data_10m`, `smart_future_vwap_update_every5`, `smart_future_index_price_check`, `smart_future_index_price_9_15`, `smart_future_oi_heatmap_live`, `stock_next_ws_ltp_30m` |
| Scanners | `relative_strength_scanner_10m`, `kavach_universe_vwap_scan_5m`, `garuda_screener_10m`, `kavach_expansion_watch_shadow`, `daily_checklist_refresh_5m`, `volume_mismatch_monitor_5m` |
| Other algos | `camarilla_edge_5m_tick`, `momentx_15m_close`, `momentx_5m_close`, `momentx_ws_sync`, `stock_option_ws_ltp_1m`, `stock_option_contract_rollover_0912` |
| OLH Phase A / REST canaries (09:16–09:24) | `open_low_high_first_bar_0916`, `open_low_high_phase_a_092010` … `0923`, `open_low_high_phase_a_refill_0924`, `open_low_high_coverage_alert_0921`, REST canaries `092005` / `092030` / `092100` |

Unknown job ids that fire in-window are treated as non-critical and deferred (safe default). OLH Phase B starts at 09:25:15, after the window.

Repeat fires of the same deferred id coalesce to **one** catch-up.

---

## 3. WebSocket ownership

| Rule | Implementation |
|---|---|
| One owner | `kairos_exclusive_window` (`OWNER` in `exclusive_window.py`) |
| Shared feed | Single `upstox-market-feed-v3` thread. No extra uncontrolled WS connections. |
| KAIROS keys | Selected Stage 2 FUT keys only, truncated to `KAIROS_WS_KEY_TARGET=20`. Unselected Stage 1 names are not subscribed. |
| Essential consumers kept | `kairos` + `open_low_high` provider keys + any `NSE_INDEX` keys already in the universe. OLH EQ/INDEX are not silently dropped. |
| Non-essential keys | Base F&O universe and sidecars (`momentx`, stock-option, commodities, multi-leg, …) are omitted from the live subscribe set during the window. Their provider maps are kept and restored at 09:25. |
| Restart policy | `_start_feed_thread` still prefers incremental sub/unsub on a live socket. Identical universe is a no-op. Non-owner changes during the window increment `deferred_changes` and do not restart. |
| Dead feed | A dead feed thread may be recovered (feed supervision) onto the **exclusive** universe, not the full ~449-key set. |

KAIROS arm still uses `set_priority_feed_provider_keys("kairos", selected_fut_keys)`. FUT matching is unchanged.

---

## 4. Gate 1 — 10+10

After CSV:

1. Stage 1 qualification (`MIN_BID_ASK_QTY=1000`, `MIN_QTY_RATIO=20`, bias rules) is **unchanged**.
2. Ranking (`qty_ratio_infinite`, then `qty_ratio`) is **unchanged**.
3. Select `min(qualified, 10)` bullish and `min(qualified, 10)` bearish. **Never pad to 10.**
4. Only selected rows enter Stage 2.
5. C3 replenishment still fills empty slots from the Stage 1 reserve, **never beyond 10/side**.
6. If nothing qualifies: live payload sets `qualified_banner = "NO QUALIFIED CANDIDATES"`.

`MAX_STAGE2_CANDIDATES_PER_SIDE` is the only cap change (6 → 10). `FREEZE_MAX_SYMBOLS` is 32 so a 20-name book plus active-trade keys still fits the bounded freeze.

C1–C4, official candles, no retrospective signals, 09:45 freeze, and independent exit monitoring are unchanged.

---

## 5. Candle-write optimisation (kept / extended)

Already shipped in `b576f69c` and retained:

- One process-wide `WsCandleWriter`
- Idempotent fingerprint skip (unchanged PARTIAL/CLOSED rows are not rewritten)
- PARTIAL → CLOSED exactly once
- Bounded pending map, batch commits, metrics, safeguard alerts
- Duplicate writer start blocked and counted

This change **extends observability** onto the KAIROS dashboard: upserts/s, commits/s, writer alive, pending writes, feed latency, feed thread count, full restarts.

Exclusive-window WS shrink reduces the number of live 1m bars the writer must persist during 09:10–09:25.

---

## 6. 09:25 resume (no backlog storm)

`resume_deferred_jobs`:

1. Restore the pre-window universe (incremental if the socket is live).
2. Run coalesced jobs **one at a time** (`RESUME_MAX_CONCURRENT=1`).
3. Batches, with `RESUME_BATCH_GAP_SEC=8`:
   - OLH catch-up
   - market data
   - setup + scanners
   - any leftover ids
4. `backlog_storm` is true only if concurrent catch-up exceeds 1.

---

## 7. Dashboard fields

Live payload `exclusive_window` and the KAIROS ops strip now expose:

- exclusive window ON/OFF
- selected bullish/bearish counts
- selected symbol list
- KAIROS WS key count
- deferred job list
- feed latency
- write/commit rates
- scheduler health
- C3/C4 counts
- seconds to 09:25
- contention (feed threads, writer, restarts)

UI empty state uses **NO QUALIFIED CANDIDATES** when a CSV is stored and both sides are empty. Stage 2 copy is **Max 10**.

Browser verification against a running local app was **not** done: this change is local-only and production was not restarted. Frontend JS unit tests for freeze/setup still pass (16/16).

---

## 8. Tests

Command (system Python 3.13):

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
  -q
```

| Suite | Result |
|---|---|
| Combined Python | **166 passed, 50 skipped, 0 failed** (216 collected) |
| New exclusive-window file | **20 passed** |
| Frontend freeze + setup JS | **16 passed** |

The 50 skips are the existing staging-Postgres cases (`KAIROS_STAGING_DATABASE_URL` unset). They were skipped, not failed.

| # | Requirement | Test | Result |
|---|---|---|---|
| 1 | CSV >10/side → cap 10, ranking preserved | `test_01_…` | PASS |
| 2 | CSV <10/side → never pad | `test_02_…` | PASS |
| 3 | Zero qualify | `test_03_…` | PASS |
| 4 | Subscription limited to selected (+ essential) | `test_04_…` | PASS |
| 5 | No competing non-critical jobs 09:10–09:25 | `test_05_…` | PASS |
| 6 | Health + exit monitoring continue | `test_06_…` | PASS |
| 7 | No unnecessary WS restart | `test_07_…` | PASS |
| 8 | No duplicate candle writers | `test_08_…` | PASS |
| 9 | No repeated PARTIAL writes | `test_09_…` | PASS |
| 10 | Controlled resume after 09:25 | `test_10_…` | PASS |
| 11 | No backlog storm | `test_11_…` | PASS |
| 12 | C3/C4 unchanged | `test_12_…` + existing Stage 2 suite | PASS |
| 13 | Freeze + independent exit unchanged; OBSERVATION | `test_13_…` | PASS |
| 14 | Restart / reconnect recovery | `test_14_…` | PASS |
| 15 | Realistic load, 20 selected instruments | `test_15_…` | PASS |

Upload remediation fixtures that previously expected 6+6 now expect 8+7 for `CSV_A` (8 bull / 7 bear, under the new cap of 10). That is the “never pad” rule, not a ranking change.

---

## 9. Measurements (local, in-process)

20-instrument opening-minute simulation (30 ticks each, reconnect PARTIAL, close once, 25 identical writer resubmits per bar):

| Metric | Value |
|---|---|
| Instruments | 20 |
| Bars emitted | 20 |
| Writer rows flushed | 20 |
| Commits | **1** |
| Unchanged submits skipped | 500 |
| Elapsed | **4.71 ms** |

This is well inside the 45 s 1m-cycle budget. It is **not** a production feed-latency measurement.

---

## 10. Risks

| Risk | Mitigation / residual |
|---|---|
| OLH Phase A (09:20–09:24) is deferred | Catch-up is first in the 09:25 resume batch. OLH morning cards will be late vs the historical 09:20 print. Acceptable only because KAIROS exclusive window was explicitly requested. |
| OLH FUT keys stay subscribed (essential provider) | Exclusive universe is larger than 20 when OLH has registered FUT keys. KAIROS selected FUT count remains ≤20. |
| Non-essential algos lose WS ticks until 09:25 | Provider maps retained; restore is incremental. Not a silent disconnect of essential consumers. |
| Unknown jobs deferred by default | Safer for KAIROS; a newly added critical job must be listed exempt. |
| `CREATE TABLE` default `max_per_side` 10 | Existing rows keep stored values. Python upsert always writes the live constant. No production DB ALTER was run. |
| Process restart 09:10–09:25 | Startup re-enters the window. In-memory deferred queue is lost; jobs fire again on their next cron. |
| First live session 16-Dec incident | Write-storm fix is in `b576f69c` but this exclusive-window work is **undeployed**. |
| Observation / GO | KAIROS remains observation-only and **NO-GO** until a separate production decision. |

---

## 11. Files

**New**

- `backend/services/kairos/exclusive_window.py`
- `backend/test_kairos_exclusive_window.py`
- `docs/kairos-reports/KAIROS_EXCLUSIVE_WINDOW_AND_UNIVERSE_OPTIMISATION.md`

**Modified**

- `backend/services/kairos/config.py`
- `backend/services/kairos/scheduler.py`
- `backend/services/kairos/service.py`
- `backend/services/kairos/persistence.py`
- `backend/services/upstox_market_feed.py`
- `backend/main.py`
- `backend/test_kairos_stage2.py`
- `backend/test_kairos_upload_remediation.py`
- `frontend/public/kairos.html`
- `frontend/public/kairos.js`
- `frontend/public/kairos.css`
- `docs/KAIROS_MORNING_SETUP_RUNBOOK.md`

---

## 12. GO / NO-GO

**NO-GO.**

Local implementation and regression tests are in place. Production was not touched. KAIROS is not armed, auto orders stay off, OBSERVATION is unchanged, and this work was not committed or deployed.

Do not treat passing local tests as a production GO. A later deploy, if approved, still needs the existing paperclip path and a live-session observation — none of that was done here.
