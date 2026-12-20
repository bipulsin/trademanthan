/**
 * Smoke tests for Active Futures client helpers (sort / glow / RVOL display).
 * Loads activeFutures.js in a minimal browser-like sandbox.
 */
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

function loadAf() {
  const src = fs.readFileSync(
    path.join(__dirname, "public", "activeFutures.js"),
    "utf8"
  );
  const sandbox = {
    window: {},
    document: {
      addEventListener: function () {},
    },
    localStorage: { getItem: function () { return ""; } },
    console,
  };
  sandbox.window = sandbox;
  vm.runInNewContext(src, sandbox, { filename: "activeFutures.js" });
  return sandbox;
}

test("AF_CONFIG exposes RVOL and SORT thresholds", () => {
  const g = loadAf();
  assert.equal(g.AF_CONFIG.RVOL.glow, 120);
  assert.equal(g.AF_CONFIG.RVOL.hot, 200);
  assert.equal(g.AF_CONFIG.SORT.pctPts, 30);
  assert.equal(g.AF_CONFIG.SORT.streakPts, 10);
});

test("weighted sort prefers full-factor rows; missing values score 0", () => {
  const t = loadAf().__afTest;
  const full = {
    symbol: "B",
    pct_change: 5,
    sector_star: "green",
    trend: "up",
    rvol: 300,
    candle_run_count: 6,
    candle_run_color: "green",
  };
  const thin = {
    symbol: "A",
    pct_change: 4,
    sector_star: null,
    trend: "flat",
    rvol: null,
    candle_run_count: 0,
  };
  assert.ok(t.weightedSortScore(full, "gain").score > t.weightedSortScore(thin, "gain").score);
  assert.ok(Math.abs(t.weightedSortScore(full, "gain").score - 100) < 1e-6);
  assert.ok(Math.abs(t.weightedSortScore(thin, "gain").score - 24) < 1e-6);
});

test("glow fails when any of the three conditions is missing", () => {
  const t = loadAf().__afTest;
  const base = { trend: "up", sector_star: "green", rvol: 150 };
  assert.equal(t.qualifiesGlow(base, "gain"), true);
  assert.equal(t.qualifiesGlow({ ...base, trend: "flat" }, "gain"), false);
  assert.equal(t.qualifiesGlow({ ...base, sector_star: null }, "gain"), false);
  assert.equal(t.qualifiesGlow({ ...base, rvol: 120 }, "gain"), false);
});

test("rvolHtml handles missing volume without throwing", () => {
  const t = loadAf().__afTest;
  assert.doesNotThrow(() => t.rvolHtml({}));
  assert.doesNotThrow(() => t.rvolHtml({ rvol: null, day_volume: null }));
  assert.match(t.rvolHtml({}), /—|-/);
  assert.match(t.rvolHtml({ rvol: 250, day_volume: 1e6 }), /🔥/);
  assert.match(
    t.rvolHtml({
      rvol: 55,
      day_volume: 4.55e6,
      rvol_slot_volume: 222250,
      rvol_avg_volume: 401320,
      rvol_tod: "14:45",
      rvol_days: 10,
    }),
    /vol .* \/ avg /
  );
  assert.equal(t.rvolIcon(250), "🔥");
  assert.equal(t.rvolIcon(175), "⬆");
  assert.equal(t.rvolIcon(120), "⚠️");
  assert.equal(t.rvolIcon(50), "❌");
});

test("topN is 10 on desktop and 3 at mobile breakpoint", () => {
  const g = loadAf();
  assert.equal(g.AF_CONFIG.TOP_N_DESKTOP, 10);
  assert.equal(g.AF_CONFIG.TOP_N_MOBILE, 3);
  g.innerWidth = 1280;
  assert.equal(g.__afTest.topN(), 10);
  g.innerWidth = 390;
  assert.equal(g.__afTest.topN(), 3);
  g.innerWidth = 768;
  assert.equal(g.__afTest.topN(), 3);
  g.innerWidth = 769;
  assert.equal(g.__afTest.topN(), 10);
});
