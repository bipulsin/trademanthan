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

test("sector heatmap sorts highest % first, missing values last", () => {
  const t = loadAf().__afTest;
  const sorted = t.sortSectorItems([
    { name: "Metal", pct_change: -2.1 },
    { name: "IT", pct_change: 1.4 },
    { name: "Auto", pct_change: null },
    { name: "Bank", pct_change: 0.2 },
    { name: "FMCG" },
    { name: "Realty", pct_change: -0.3 },
  ]);
  assert.deepEqual(
    sorted.map((s) => s.name),
    ["IT", "Bank", "Realty", "Metal", "Auto", "FMCG"]
  );
});

test("sector colour: mixed day scales blue to max gain and red to max loss", () => {
  const g = loadAf();
  const t = g.__afTest;
  const cfg = g.AF_CONFIG.HEATMAP;
  const items = [
    { pct_change: 2 },
    { pct_change: 0.5 },
    { pct_change: -0.4 },
    { pct_change: -4 },
  ];
  const scale = t.sectorScale(items);
  assert.equal(scale.maxGain, 2);
  assert.equal(scale.maxLoss, 4);
  const top = t.sectorColor(2, scale);
  const bottom = t.sectorColor(-4, scale);
  assert.equal(top.bg, "rgb(" + cfg.POS_DEEP.join(", ") + ")");
  assert.equal(bottom.bg, "rgb(" + cfg.NEG_DEEP.join(", ") + ")");
  assert.equal(top.tone, "up");
  assert.equal(bottom.tone, "down");
  // Deep cells switch to light text; near-zero cells keep dark text
  assert.equal(top.text, cfg.TEXT_LIGHT);
  assert.equal(bottom.text, cfg.TEXT_LIGHT);
  const faint = t.sectorColor(0.05, scale);
  assert.equal(faint.text, cfg.TEXT_DARK);
  assert.ok(t.sectorIntensity(0.5, scale) < t.sectorIntensity(2, scale));
  assert.ok(t.sectorIntensity(-0.4, scale) < t.sectorIntensity(-4, scale));
  assert.equal(t.sectorIntensity(2, scale), 1);
  assert.equal(t.sectorIntensity(0, scale), 0);
});

test("sector colour: all-positive and all-negative days use one ramp each", () => {
  const t = loadAf().__afTest;
  const up = t.sectorScale([{ pct_change: 0.3 }, { pct_change: 1.2 }]);
  assert.equal(up.maxLoss, 0);
  assert.equal(t.sectorColor(1.2, up).tone, "up");
  assert.equal(t.sectorIntensity(1.2, up), 1);
  assert.ok(t.sectorIntensity(0.3, up) > 0 && t.sectorIntensity(0.3, up) < 1);

  const down = t.sectorScale([{ pct_change: -0.2 }, { pct_change: -3 }]);
  assert.equal(down.maxGain, 0);
  assert.equal(t.sectorColor(-3, down).tone, "down");
  assert.equal(t.sectorIntensity(-3, down), 1);
  assert.ok(t.sectorIntensity(-0.2, down) < 0.2);
});

test("sector cell with missing data renders a dash without throwing", () => {
  const t = loadAf().__afTest;
  const scale = t.sectorScale([{ pct_change: null }, {}]);
  assert.equal(scale.maxGain, 0);
  assert.equal(scale.maxLoss, 0);
  const c = t.sectorColor(null, scale);
  assert.equal(c.bg, null);
  const html = t.sectorCellHtml({ name: "PSU Bank", pct_change: null }, scale);
  assert.match(html, /af-hm-missing/);
  assert.match(html, /PSU Bank/);
  assert.match(html, />—</);
  const ok = t.sectorCellHtml({ name: "IT", pct_change: 1.234 }, t.sectorScale([{ pct_change: 1.234 }]));
  assert.match(ok, /\+1\.23%/);
  assert.match(ok, /background:rgb\(/);
});

test("row html carries mobile two-line cell classes and streak badge", () => {
  const t = loadAf().__afTest;
  const html = t.rowHtml(
    {
      symbol: "SBIN",
      sector: "PSU Bank",
      ltp: 812.4,
      pct_change: 2.1,
      trend: "up",
      candle_run_color: "green",
      candle_run_count: 4,
      candle_run_label: "🔥4",
      rvol: 150,
    },
    "gain"
  );
  for (const cls of ["af-c-sym", "af-c-sector", "af-c-ltp", "af-c-pct", "af-c-trend", "af-c-streak", "af-c-rvol"]) {
    assert.ok(html.includes(cls), cls);
  }
  assert.match(html, /data-label="Streak"/);
  assert.match(html, /af-streak-badge af-streak-up"[^>]*>4</);
  const red = t.candleRunHtml({ candle_run_color: "red", candle_run_count: 3, candle_run_label: "🔴3" });
  assert.match(red, /af-streak-badge af-streak-down"[^>]*>3</);
  assert.match(t.candleRunHtml({}), /af-run-empty/);
});

test("mobile shows top 3 rows, desktop top 10, expanded shows all", () => {
  const g = loadAf();
  const list = Array.from({ length: 12 }, (_, i) => ({ symbol: "S" + i }));
  g.innerWidth = 390;
  assert.equal(g.__afTest.visibleSlice(list, false).length, 3);
  assert.equal(g.__afTest.visibleSlice(list, true).length, 12);
  g.innerWidth = 1400;
  assert.equal(g.__afTest.visibleSlice(list, false).length, 10);
});
