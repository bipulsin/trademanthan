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

// ---- Sector filter --------------------------------------------------------

const PSU = "NSE_INDEX|Nifty PSU Bank";
const IT = "NSE_INDEX|Nifty IT";
const METAL = "NSE_INDEX|Nifty Metal";

function fakeEl() {
  const classes = new Set();
  const attrs = {};
  return {
    textContent: "",
    innerHTML: "",
    hidden: false,
    title: "",
    style: { setProperty() {} },
    classList: {
      toggle(c, on) {
        if (on) classes.add(c);
        else classes.delete(c);
      },
      contains: (c) => classes.has(c),
    },
    setAttribute(k, v) {
      attrs[k] = String(v);
    },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    addEventListener() {},
    contains: () => false,
  };
}

/** activeFutures.js with a fake DOM + history so render() / filter state can run. */
function loadAfDom(hash = "") {
  const els = {};
  const src = fs.readFileSync(path.join(__dirname, "public", "activeFutures.js"), "utf8");
  const sandbox = {
    document: {
      addEventListener() {},
      getElementById: (id) => (els[id] = els[id] || fakeEl()),
      activeElement: null,
    },
    localStorage: { getItem: () => "" },
    location: { hash, pathname: "/activeFutures.html", search: "" },
    history: {
      state: null,
      replaceState(_s, _t, url) {
        sandbox.location.hash = url.includes("#") ? url.slice(url.indexOf("#")) : "";
      },
    },
    innerWidth: 1400,
    console,
  };
  sandbox.window = sandbox;
  vm.runInNewContext(src, sandbox, { filename: "activeFutures.js" });
  return { g: sandbox, t: sandbox.__afTest, els };
}

function row(symbol, sector_key, pct_change) {
  return { symbol, sector_key, pct_change, sector: "x", trend: "flat", rvol: 100 };
}

function snapshot(extraRows = [], hmKeys = [PSU, IT, METAL]) {
  return {
    rows: [
      row("SBIN", PSU, 2.5),
      row("PNB", PSU, 1.8),
      row("BANKBARODA", PSU, -1.6),
      row("INFY", IT, 3.1),
      row("TCS", IT, 1.2),
      row("WIPRO", IT, -2.2),
      row("HINDALCO", METAL, -3.0),
      row("NOKEY", null, 4.0),
      row("FLAT", PSU, 0.4),
      ...extraRows,
    ],
    sector_heatmap: {
      items: hmKeys.map((key, i) => ({ key, name: key.split("Nifty ")[1], pct_change: 1 - i })),
    },
  };
}

test("filterBySector keeps only rows whose sector_key matches the card key", () => {
  const { t } = loadAfDom();
  const list = [row("A", PSU, 2), row("B", IT, 2), row("C", undefined, 2), row("D", PSU, 3)];
  assert.deepEqual(t.filterBySector(list, PSU).map((r) => r.symbol), ["A", "D"]);
  assert.equal(t.filterBySector(list, null).length, 4);
  assert.equal(t.filterBySector(list, "NSE_INDEX|Nifty Realty").length, 0);
});

test("sector filter narrows both gainers and losers; filtered counts show N of total", () => {
  const { t, els } = loadAfDom();
  t.render(snapshot());
  assert.equal(els.afGainCount.textContent, "5");
  assert.equal(els.afLoseCount.textContent, "3");
  t.setSectorFilter(PSU);
  const s = t.state();
  assert.equal(s.sectorFilter, PSU);
  assert.deepEqual(s.gain, ["SBIN", "PNB"]); // weighted sort kept, FLAT (+0.4%) excluded
  assert.deepEqual(s.lose, ["BANKBARODA"]);
  assert.equal(els.afGainCount.textContent, "2 of 5");
  assert.equal(els.afLoseCount.textContent, "1 of 3");
  assert.equal(els.afFilterBar.hidden, false);
  assert.equal(els.afFilterName.textContent, "PSU Bank");
  assert.equal(els.afSectorAll.getAttribute("aria-pressed"), "false");
  assert.match(els.afHeatmapGrid.innerHTML, /is-selected" data-sector-key="NSE_INDEX\|Nifty PSU Bank" aria-pressed="true"/);
  assert.equal((els.afHeatmapGrid.innerHTML.match(/aria-pressed="true"/g) || []).length, 1);
  assert.equal(els.afGainBody.innerHTML.includes("INFY"), false);
});

test("clear filter restores all sectors; clicking the active card again also clears", () => {
  const { g, t, els } = loadAfDom();
  t.render(snapshot());
  t.setSectorFilter(IT);
  assert.equal(g.location.hash, "#sector=Nifty%20IT");
  t.setSectorFilter(null);
  assert.equal(t.state().sectorFilter, null);
  assert.equal(t.state().gain.length, 5);
  assert.equal(els.afGainCount.textContent, "5");
  assert.equal(els.afFilterBar.hidden, true);
  assert.equal(els.afSectorAll.getAttribute("aria-pressed"), "true");
  assert.equal(g.location.hash, "");

  t.setSectorFilter(IT, { toggle: true });
  assert.equal(t.state().sectorFilter, IT);
  t.setSectorFilter(IT, { toggle: true });
  assert.equal(t.state().sectorFilter, null);
  assert.equal(t.state().lose.length, 3);
});

test("empty state names the sector when it has no gainers or no losers", () => {
  const { t, els } = loadAfDom();
  t.render(snapshot());
  t.setSectorFilter(METAL);
  assert.deepEqual(t.state().gain, []);
  assert.equal(els.afGainEmpty.hidden, false);
  assert.equal(els.afGainEmpty.textContent, "No Metal futures above +1%.");
  assert.equal(els.afLoseEmpty.hidden, true);
  assert.equal(els.afGainCount.textContent, "0 of 5");
  assert.equal(t.emptyText("lose", "PSU Bank"), "No PSU Bank futures below −1%.");
  t.setSectorFilter(null);
  assert.equal(els.afGainEmpty.textContent, "No stock futures with % change above +1%.");
});

test("filter persists across a data refresh and collapse resets only on filter change", () => {
  const { t, els } = loadAfDom();
  t.render(snapshot());
  t.setSectorFilter(PSU);
  t.setExpanded("gain", true);
  t.render(snapshot([row("CANBK", PSU, 2.9), row("HCLTECH", IT, 2.0)]));
  const s = t.state();
  assert.equal(s.sectorFilter, PSU);
  assert.deepEqual(s.gain.slice().sort(), ["CANBK", "PNB", "SBIN"]);
  assert.equal(els.afGainCount.textContent, "3 of 7");
  t.setSectorFilter(IT);
  assert.equal(JSON.stringify(t.state().expanded), JSON.stringify({ gain: false, lose: false }));
});

test("selected sector missing from refreshed heatmap falls back to All", () => {
  const { g, t, els } = loadAfDom();
  t.render(snapshot());
  t.setSectorFilter(METAL);
  t.render(snapshot([], [PSU, IT]));
  assert.equal(t.state().sectorFilter, null);
  assert.equal(t.state().gain.length, 5);
  assert.equal(els.afFilterBar.hidden, true);
  assert.equal(g.location.hash, "");
  // Unknown keys never become a filter
  t.setSectorFilter("NSE_INDEX|Nifty Realty");
  assert.equal(t.state().sectorFilter, null);
});

test("URL hash round-trips the sector key and seeds the filter on reload", () => {
  const { t } = loadAfDom();
  assert.equal(t.sectorHash(PSU), "#sector=Nifty%20PSU%20Bank");
  assert.equal(t.parseSectorHash("#sector=Nifty%20PSU%20Bank"), PSU);
  assert.equal(t.parseSectorHash(t.sectorHash(PSU)), PSU);
  assert.equal(t.parseSectorHash(""), null);
  assert.equal(t.parseSectorHash("#other=1"), null);
  assert.equal(t.countLabel(3, 38, true), "3 of 38");
  assert.equal(t.countLabel(38, 38, false), "38");
});

test("top-N applies to the filtered list", () => {
  const { g, t, els } = loadAfDom();
  const many = Array.from({ length: 6 }, (_, i) => row("PSU" + i, PSU, 1.5 + i / 10));
  g.innerWidth = 390;
  t.render(snapshot(many));
  t.setSectorFilter(PSU);
  assert.equal(t.state().gain.length, 8);
  assert.equal((els.afGainBody.innerHTML.match(/<tr/g) || []).length, 3);
  assert.equal(els.afGainControls.hidden, false);
});

test("trend aligned filter keeps sideways and matching trends, and drops the opposite trend", () => {
  const { t } = loadAfDom();
  assert.equal(t.alignedTrend({ trend: "up", ltp: 90, ema20: 95, ema50: 100 }), "up");
  assert.equal(t.alignedTrend({ trend: "flat", ltp: 110, ema20: 105, ema50: 100 }), "up");
  assert.equal(t.alignedTrend({ trend: "flat", ltp: 90, ema20: 95, ema50: 100 }), "down");
  assert.equal(t.alignedTrend({ trend: "flat", ltp: 102, ema20: 105, ema50: 100 }), "flat");
  assert.equal(t.alignedTrend({ trend: "flat" }), "flat");

  const data = snapshot([
    { symbol: "UPG", sector_key: IT, pct_change: 2.2, sector: "x", trend: "up", rvol: 100 },
    { symbol: "DNG", sector_key: IT, pct_change: 2.4, sector: "x", trend: "down", rvol: 100 },
    {
      symbol: "EMAUP",
      sector_key: IT,
      pct_change: 2.1,
      ltp: 110,
      sector: "x",
      trend: "flat",
      ema20: 105,
      ema50: 100,
      rvol: 100,
    },
    {
      symbol: "EMADN",
      sector_key: IT,
      pct_change: 2.3,
      ltp: 90,
      sector: "x",
      trend: "flat",
      ema20: 95,
      ema50: 100,
      rvol: 100,
    },
    { symbol: "UPL", sector_key: IT, pct_change: -2.4, sector: "x", trend: "up", rvol: 100 },
    { symbol: "DNL", sector_key: IT, pct_change: -2.2, sector: "x", trend: "down", rvol: 100 },
  ]);
  t.render(data);
  const allGain = t.state().gain.slice().sort();
  assert.ok(allGain.includes("DNG"));
  assert.ok(allGain.includes("EMADN"));
  t.setTrendAligned(true);
  const gain = t.state().gain;
  const lose = t.state().lose;
  assert.equal(t.state().trendAligned, true);
  assert.ok(gain.includes("UPG"));
  assert.ok(gain.includes("EMAUP"));
  assert.ok(gain.includes("INFY")); // sideways, EMA unavailable stays visible
  assert.equal(gain.includes("DNG"), false);
  assert.equal(gain.includes("EMADN"), false);
  assert.ok(lose.includes("DNL"));
  assert.ok(lose.includes("WIPRO"));
  assert.equal(lose.includes("UPL"), false);
  t.setTrendAligned(false);
  assert.ok(t.state().gain.includes("DNG"));
  assert.ok(t.state().lose.includes("UPL"));
});

test("heatmap cards are buttons carrying the sector key", () => {
  const t = loadAf().__afTest;
  const html = t.sectorCellHtml({ key: PSU, name: "PSU Bank", pct_change: 1 }, t.sectorScale([{ pct_change: 1 }]), null);
  assert.match(html, /^<button type="button" class="af-hm-cell/);
  assert.match(html, /data-sector-key="NSE_INDEX\|Nifty PSU Bank"/);
  assert.match(html, /aria-pressed="false"/);
  const sel = t.sectorCellHtml({ key: PSU, name: "PSU Bank", pct_change: 1 }, t.sectorScale([]), PSU);
  assert.match(sel, /is-selected/);
  assert.match(sel, /aria-pressed="true"/);
});
