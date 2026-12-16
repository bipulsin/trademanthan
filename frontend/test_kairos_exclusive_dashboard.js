/**
 * Isolated KAIROS dashboard renderer tests (no production, no jsdom).
 * Loads kairos.html ids + real kairos.js and asserts empty-state / exclusive-window UI.
 */
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const PUBLIC = path.join(__dirname, "public");

function makeClassList(el) {
  const set = new Set();
  return {
    add(...xs) {
      xs.forEach((x) => set.add(x));
      el.className = [...set].join(" ");
    },
    remove(...xs) {
      xs.forEach((x) => set.delete(x));
      el.className = [...set].join(" ");
    },
    toggle(name, force) {
      const on = force === undefined ? !set.has(name) : !!force;
      if (on) set.add(name);
      else set.delete(name);
      el.className = [...set].join(" ");
      return on;
    },
    contains(name) {
      return set.has(name);
    },
  };
}

function makeEl(id, extras) {
  const el = {
    id: id || "",
    hidden: false,
    disabled: false,
    textContent: "",
    innerHTML: "",
    className: "",
    title: "",
    value: "",
    parentNode: null,
    children: [],
    attrs: {},
    listeners: {},
    style: {},
    setAttribute(k, v) {
      this.attrs[k] = String(v);
    },
    getAttribute(k) {
      return this.attrs[k] == null ? null : this.attrs[k];
    },
    addEventListener(type, fn) {
      (this.listeners[type] || (this.listeners[type] = [])).push(fn);
    },
    querySelector() {
      return null;
    },
  };
  el.classList = makeClassList(el);
  return Object.assign(el, extras || {});
}

function buildDom() {
  const html = fs.readFileSync(path.join(PUBLIC, "kairos.html"), "utf8");
  const ids = [...html.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]);
  const byId = {};
  ids.forEach((id) => {
    byId[id] = makeEl(id);
  });

  const chips = {};
  for (const key of ["csv", "stage1", "session", "ws", "mode"]) {
    const wrap = makeEl("chip-" + key);
    const val = makeEl("chip-val-" + key);
    val.parentNode = wrap;
    chips[key] = { wrap, val };
  }

  const listeners = {};
  const document = {
    visibilityState: "visible",
    getElementById(id) {
      return byId[id] || null;
    },
    querySelector(sel) {
      const m = String(sel).match(/^\[data-kr-chip="([^"]+)"\] \.kr-setup-chip-val$/);
      if (m && chips[m[1]]) return chips[m[1]].val;
      return null;
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, fn) {
      (listeners[type] || (listeners[type] = [])).push(fn);
    },
    createElement(tag) {
      return makeEl(tag);
    },
  };

  return { document, byId, listeners, chips };
}

function loadDashboard(payload) {
  const { document, byId, listeners } = buildDom();
  const store = { trademanthan_token: "aaa.bbb.ccc", trademanthan_user: '{"email":"a@b.c","name":"stg"}' };
  const timers = [];
  const sandbox = {
    console,
    setTimeout(fn, ms) {
      const id = setTimeout(fn, ms);
      timers.push(id);
      return id;
    },
    clearTimeout,
    Promise,
    Date,
    JSON,
    Math,
    Number,
    String,
    Array,
    Object,
    Error,
    AbortController,
    URL,
    document,
    localStorage: {
      getItem(k) {
        return store[k] || null;
      },
      setItem(k, v) {
        store[k] = String(v);
      },
      removeItem(k) {
        delete store[k];
      },
    },
    location: { hostname: "127.0.0.1", origin: "http://127.0.0.1:8000" },
    fetch: async (url) => {
      const u = String(url);
      if (u.indexOf("/api/kairos/live") !== -1) {
        return {
          ok: true,
          status: 200,
          json: async () => payload,
        };
      }
      return { ok: false, status: 404, json: async () => ({ detail: "not found" }), statusText: "not found" };
    },
  };
  sandbox.window = sandbox;
  sandbox.globalThis = sandbox;
  sandbox.self = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(fs.readFileSync(path.join(PUBLIC, "kairosSetupStatus.js"), "utf8"), sandbox);
  vm.runInContext(fs.readFileSync(path.join(PUBLIC, "kairosFreezeStatus.js"), "utf8"), sandbox);
  vm.runInContext(fs.readFileSync(path.join(PUBLIC, "kairos.js"), "utf8"), sandbox);
  const ready = (listeners.DOMContentLoaded || []).map((fn) => fn());
  return Promise.all(ready).then(async () => {
    // loadLive is async; wait until the bull table leaves the placeholder dash.
    for (let i = 0; i < 40; i++) {
      if ((byId.krBullBody.innerHTML || "").indexOf("NO QUALIFIED") !== -1) break;
      if ((byId.krExWindow.textContent || "—") !== "—") break;
      await new Promise((r) => setTimeout(r, 25));
    }
    timers.forEach((id) => clearTimeout(id));
    return byId;
  });
}

function zeroPayload() {
  return {
    ok: true,
    trade_date: "2026-12-16",
    upload: { id: 1, total_rows: 3, csv_sha256: "z" },
    setup: { csv_uploaded: true, csv_sha256: "z", stage1_complete: true, session_persisted: true, mode: "OBSERVATION" },
    bullish: [],
    bearish: [],
    no_qualified_candidates: true,
    qualified_banner: "NO QUALIFIED CANDIDATES",
    stage2_session: { max_per_side: 10, frozen: false, freeze_status: "NOT_DUE" },
    ops: { execution_mode: "OBSERVATION", scanner: "STOPPED", market_data_feed: "DISCONNECTED" },
    ws: { state: { status: "NOT_ARMED", kairos_keys: 0 } },
    exclusive_window: {
      active: false,
      seconds_to_0925: null,
      selected_bullish: 0,
      selected_bearish: 0,
      selected: [],
      ws_kairos_keys: 0,
      deferred_jobs: [],
      feed_latency: {},
      write_commit_rates: {},
      scheduler_health: { scheduler_running: false, scanner: "STOPPED" },
      c3_c4: { dropped_c3: 0, dropped_c4: 0, confirmed_buy: 0, confirmed_sell: 0 },
      contention: { feed_threads_alive: 0, writer_alive: false, full_restarts: 0 },
    },
    active_trades: [],
  };
}

function windowOnPayload() {
  return {
    ok: true,
    trade_date: "2026-12-16",
    upload: { id: 2, total_rows: 16, csv_sha256: "a" },
    setup: { csv_uploaded: true, csv_sha256: "a", stage1_complete: true, session_persisted: true, mode: "OBSERVATION" },
    bullish: [
      { symbol: "BULL1", bias: "BULLISH", stage2_state: "PREOPEN_QUALIFIED", pct_change: 1.5, qty_ratio: 59 },
    ],
    bearish: [
      { symbol: "BEAR1", bias: "BEARISH", stage2_state: "DROPPED_CONFIRMATION_3", pct_change: -1.2, qty_ratio: 69 },
    ],
    no_qualified_candidates: false,
    qualified_banner: null,
    stage2_session: { max_per_side: 10, frozen: false, freeze_status: "NOT_DUE", stage1_total_bullish: 8, stage1_total_bearish: 7 },
    ops: { execution_mode: "OBSERVATION", scanner: "RUNNING", market_data_feed: "HEALTHY" },
    ws: { state: { status: "OK", kairos_keys: 15 } },
    exclusive_window: {
      active: true,
      seconds_to_0925: 480,
      selected_bullish: 8,
      selected_bearish: 7,
      selected: [
        { symbol: "BULL1" },
        { symbol: "BULL2" },
        { symbol: "BEAR1" },
      ],
      ws_kairos_keys: 15,
      deferred_jobs: [{ job_id: "relative_strength_scanner_10m", count: 2 }],
      feed_latency: { last_frame_ingest_ms: 12 },
      write_commit_rates: { upserts_per_sec_60s: 1.5, commits_per_sec_60s: 0.2 },
      scheduler_health: { scheduler_running: true, scanner: "RUNNING" },
      c3_c4: { dropped_c3: 1, dropped_c4: 0, confirmed_buy: 0, confirmed_sell: 0 },
      contention: { feed_threads_alive: 1, writer_alive: true, full_restarts: 0 },
    },
    active_trades: [],
  };
}

test("uploaded zero-qualify dashboard empty state is exactly NO QUALIFIED CANDIDATES", async () => {
  const els = await loadDashboard(zeroPayload());
  assert.match(els.krBullBody.innerHTML, /NO QUALIFIED CANDIDATES/);
  assert.match(els.krBearBody.innerHTML, /NO QUALIFIED CANDIDATES/);
  assert.equal(els.krOpsWarn.hidden, false);
  assert.equal(els.krOpsWarn.textContent, "NO QUALIFIED CANDIDATES");
  assert.equal(els.krBullBadgeCount.textContent, "0/10");
  assert.equal(els.krBearBadgeCount.textContent, "0/10");
});

test("exclusive-window dashboard renders ON telemetry fields", async () => {
  const els = await loadDashboard(windowOnPayload());
  assert.equal(els.krExWindow.textContent, "ON 09:10–09:25");
  assert.equal(els.krExTo0925.textContent, "480s");
  assert.equal(els.krExCounts.textContent, "8+7");
  assert.match(els.krExList.textContent, /BULL1/);
  assert.match(els.krExList.textContent, /BEAR1/);
  assert.equal(els.krExWsKeys.textContent, "15");
  assert.match(els.krExDeferred.textContent, /relative_strength_scanner_10m/);
  assert.equal(els.krExLatency.textContent, "12 ms");
  assert.equal(els.krExWrites.textContent, "1.5 / 0.2 c/s");
  assert.equal(els.krExSched.textContent, "RUNNING");
  assert.equal(els.krExC3C4.textContent, "C3−1 C4−0 BUY 0 SELL 0");
  assert.match(els.krExContention.textContent, /feed=1/);
  assert.match(els.krExContention.textContent, /writer=1/);
  assert.equal(els.krExclusiveBar.classList.contains("is-active"), true);
});

test("exclusive-window dashboard renders OFF after restoration", async () => {
  const payload = windowOnPayload();
  payload.exclusive_window.active = false;
  payload.exclusive_window.seconds_to_0925 = 0;
  payload.exclusive_window.deferred_jobs = [];
  const els = await loadDashboard(payload);
  assert.equal(els.krExWindow.textContent, "OFF");
  assert.equal(els.krExTo0925.textContent, "0s");
  assert.equal(els.krExDeferred.textContent, "none");
  assert.equal(els.krExclusiveBar.classList.contains("is-active"), false);
});
