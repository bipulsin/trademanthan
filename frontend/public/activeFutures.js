(function () {
  "use strict";

  /**
   * Tunable Dynamis display / ranking thresholds.
   * Backend RVOL math uses the same glow floor conceptually (120%).
   */
  var AF_CONFIG = {
    POLL_MS: 30000,
    TOP_N_DESKTOP: 10,
    TOP_N_MOBILE: 3,
    /** Same mobile breakpoint as settings.css / site mobile title bar */
    MOBILE_MAX_WIDTH: 768,
    GAINER_MIN: 1,
    LOSER_MAX: -1,
    RVOL: {
      /** Display icons */
      hot: 200,
      elevated: 150,
      warn: 100,
      /** Yellow row glow requires RVOL strictly above this */
      glow: 120,
    },
    SORT: {
      pctCap: 5,
      pctPts: 30,
      starPts: 20,
      trendPts: 20,
      rvolCap: 300,
      rvolPts: 20,
      streakCap: 6,
      streakPts: 10,
    },
    /** Sector heatmap: % vs each sector index's day open (backend 15m buckets). */
    HEATMAP: {
      COLS_DESKTOP: 6,
      COLS_MOBILE: 3,
      /** RGB at ~0% (fade toward white) and at the day's top gainer / top loser */
      POS_LIGHT: [238, 244, 255],
      POS_DEEP: [10, 50, 150],
      NEG_LIGHT: [255, 238, 238],
      NEG_DEEP: [214, 0, 24],
      ZERO: [242, 244, 243],
      /** Smallest non-zero move still gets this share of the colour ramp */
      MIN_INTENSITY: 0.06,
      /** WCAG crossover: luminance above this → dark text, else light text */
      TEXT_LUMA_SWITCH: 0.179,
      TEXT_DARK: "#101820",
      TEXT_LIGHT: "#ffffff",
    },
  };

  var POLL_MS = AF_CONFIG.POLL_MS;
  var mobileMql = window.matchMedia
    ? window.matchMedia("(max-width: " + AF_CONFIG.MOBILE_MAX_WIDTH + "px)")
    : null;
  var OPENALGO_MODAL_SRC = "./openalgo-chart/openalgo-chart-modal.js?v=5";
  var lastGood = null;
  var pollTimer = null;
  var expanded = { gain: false, lose: false };
  /** Weighted-sorted movers for all sectors; cachedLists = the sector-filtered view. */
  var allLists = { gain: [], lose: [] };
  var cachedLists = { gain: [], lose: [] };
  /** Selected heatmap card key (row.sector_key), null = All sectors. Mirrored to #sector=… */
  var sectorFilter = null;
  var trendAligned = false;
  var sectorNames = {};
  var lastRendered = null;
  var _openAlgoModalPromise = null;

  function apiBase() {
    if (typeof trademanthanApiBase === "function") return trademanthanApiBase();
    var h = window.location.hostname;
    if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
    return window.location.origin;
  }

  function token() {
    return localStorage.getItem("trademanthan_token") || "";
  }

  function $(id) {
    return document.getElementById(id);
  }

  function loadOpenAlgoChartModal() {
    if (_openAlgoModalPromise) return _openAlgoModalPromise;
    _openAlgoModalPromise = import(OPENALGO_MODAL_SRC).catch(function (err) {
      _openAlgoModalPromise = null;
      throw err;
    });
    return _openAlgoModalPromise;
  }

  function pctClass(pct) {
    return pct > 0 ? "af-pct-up" : pct < 0 ? "af-pct-down" : "";
  }

  function formatPct(pct) {
    var n = Number(pct);
    if (!isFinite(n)) return "—";
    var sign = n > 0 ? "+" : "";
    return sign + n.toFixed(2) + "%";
  }

  function formatLtp(v) {
    var n = Number(v);
    if (!isFinite(n)) return "—";
    return n.toFixed(2);
  }

  function formatVolume(v) {
    var n = Number(v);
    if (!isFinite(n) || n < 0) return "—";
    if (n >= 1e7) return (n / 1e7).toFixed(2) + " Cr";
    if (n >= 1e5) return (n / 1e5).toFixed(2) + " L";
    if (n >= 1e3) return (n / 1e3).toFixed(1) + " K";
    return String(Math.round(n));
  }

  function trendHtml(trend) {
    if (trend === "up") {
      return '<span class="af-trend af-trend-up" title="Daily uptrend">▲</span>';
    }
    if (trend === "down") {
      return '<span class="af-trend af-trend-down" title="Daily downtrend">▼</span>';
    }
    return '<span class="af-trend af-trend-flat" title="Neutral / insufficient">→</span>';
  }

  function starHtml(star) {
    if (star === "green") return '<span class="af-star af-star-green" title="Top gainer sector">★</span>';
    if (star === "red") return '<span class="af-star af-star-red" title="Top loser sector">★</span>';
    return "";
  }

  /**
   * Desktop keeps the backend 🔥n / 🔴n label; mobile shows an emoji-free
   * CSS badge (blue = green-candle streak, red = red-candle streak).
   */
  function candleRunHtml(r) {
    var label = (r && r.candle_run_label) || "";
    if (!label) {
      return '<span class="af-run af-run-empty" title="No clear 15m run">—</span>';
    }
    var color = r.candle_run_color;
    var title =
      color === "green"
        ? "Streak: continuous green 15m candles"
        : color === "red"
          ? "Streak: continuous red 15m candles"
          : "Streak: continuous 15m candles";
    var count = Number(r.candle_run_count);
    if (!isFinite(count) || count < 0) count = 0;
    var badgeCls =
      color === "green" ? "af-streak-up" : color === "red" ? "af-streak-down" : "af-streak-flat";
    return (
      '<span class="af-run af-run-label" title="' +
      escapeHtml(title) +
      '">' +
      escapeHtml(label) +
      "</span>" +
      '<span class="af-streak-badge ' +
      badgeCls +
      '" title="' +
      escapeHtml(title) +
      '">' +
      String(Math.round(count)) +
      "</span>"
    );
  }

  function finitePct(v) {
    if (v == null || v === "") return null;
    var n = Number(v);
    return isFinite(n) ? n : null;
  }

  /** Highest % first; missing values last; ties by name. */
  function sortSectorItems(items) {
    return (items || []).slice().sort(function (a, b) {
      var pa = finitePct(a && a.pct_change);
      var pb = finitePct(b && b.pct_change);
      if (pa == null && pb != null) return 1;
      if (pb == null && pa != null) return -1;
      if (pa != null && pb != null && pb !== pa) return pb - pa;
      return String((a && a.name) || "").localeCompare(String((b && b.name) || ""));
    });
  }

  /** Day's max gain / max loss magnitudes (0 when that side is absent). */
  function sectorScale(items) {
    var maxGain = 0;
    var maxLoss = 0;
    (items || []).forEach(function (it) {
      var p = finitePct(it && it.pct_change);
      if (p == null) return;
      if (p > maxGain) maxGain = p;
      if (p < 0 && -p > maxLoss) maxLoss = -p;
    });
    return { maxGain: maxGain, maxLoss: maxLoss };
  }

  /** 0..1 position on the gain or loss ramp, relative to the day's extreme. */
  function sectorIntensity(pct, scale) {
    var p = finitePct(pct);
    if (p == null || p === 0) return 0;
    var extreme = p > 0 ? scale.maxGain : scale.maxLoss;
    if (!(extreme > 0)) return 0;
    var ratio = Math.min(1, Math.abs(p) / extreme);
    var floor = AF_CONFIG.HEATMAP.MIN_INTENSITY;
    return floor + (1 - floor) * ratio;
  }

  function mixRgb(a, b, t) {
    return [0, 1, 2].map(function (i) {
      return Math.round(a[i] + (b[i] - a[i]) * t);
    });
  }

  function relLuminance(rgb) {
    var c = rgb.map(function (v) {
      var s = v / 255;
      return s <= 0.03928 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
    });
    return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
  }

  /** {bg, text, intensity, tone} for a sector %; null tone when data is missing. */
  function sectorColor(pct, scale) {
    var cfg = AF_CONFIG.HEATMAP;
    var p = finitePct(pct);
    if (p == null) return { bg: null, text: null, intensity: 0, tone: null };
    var t = sectorIntensity(p, scale);
    var rgb;
    var tone;
    if (p > 0) {
      rgb = mixRgb(cfg.POS_LIGHT, cfg.POS_DEEP, t);
      tone = "up";
    } else if (p < 0) {
      rgb = mixRgb(cfg.NEG_LIGHT, cfg.NEG_DEEP, t);
      tone = "down";
    } else {
      rgb = cfg.ZERO.slice();
      tone = "flat";
    }
    return {
      bg: "rgb(" + rgb.join(", ") + ")",
      text: relLuminance(rgb) > cfg.TEXT_LUMA_SWITCH ? cfg.TEXT_DARK : cfg.TEXT_LIGHT,
      intensity: t,
      tone: tone,
    };
  }

  function sectorCellHtml(it, scale, selectedKey) {
    var name = (it && it.name) || "—";
    var key = (it && it.key) || "";
    var selected = !!key && key === selectedKey;
    var pct = finitePct(it && it.pct_change);
    var c = sectorColor(pct, scale);
    var tip = (it && it.index_name) || name;
    if (pct != null) {
      tip +=
        " · " +
        formatPct(pct) +
        " vs open" +
        (it.open != null ? " " + formatLtp(it.open) : "") +
        (it.ltp != null ? " · LTP " + formatLtp(it.ltp) : "");
    } else {
      tip += " · data unavailable";
    }
    tip += selected ? " · click to show all sectors" : " · click to filter Gainers / Losers";
    var style = c.bg ? ' style="background:' + c.bg + ";color:" + c.text + '"' : "";
    return (
      '<button type="button" class="af-hm-cell' +
      (c.tone ? " af-hm-" + c.tone : " af-hm-missing") +
      (selected ? " is-selected" : "") +
      '" data-sector-key="' +
      escapeAttr(key) +
      '" aria-pressed="' +
      (selected ? "true" : "false") +
      '"' +
      (key ? "" : " disabled") +
      ' title="' +
      escapeAttr(tip) +
      '"' +
      style +
      ">" +
      '<span class="af-hm-name">' +
      escapeHtml(name) +
      "</span>" +
      '<span class="af-hm-pct">' +
      (pct == null ? "—" : formatPct(pct)) +
      "</span></button>"
    );
  }

  /* ---- Sector filter: heatmap card key === row.sector_key (canonical NSE_INDEX|… key) ---- */

  var SECTOR_HASH_PREFIX = "sector=";
  var SECTOR_KEY_PREFIX = "NSE_INDEX|";

  function rowSectorKey(row) {
    return (row && row.sector_key) || "";
  }

  function filterBySector(list, key) {
    if (!key) return (list || []).slice();
    return (list || []).filter(function (r) {
      return rowSectorKey(r) === key;
    });
  }

  function finiteOrNull(v) {
    if (v == null || v === "") return null;
    var n = Number(v);
    return isFinite(n) ? n : null;
  }

  /**
   * Pivot trend stays up/down. Sideways names only: EMA20 above EMA50 and
   * price above EMA20 count as up; the reverse counts as down.
   */
  function alignedTrend(row) {
    var trend = (row && row.trend) || "flat";
    if (trend === "up" || trend === "down") return trend;
    var ema20 = finiteOrNull(row && row.ema20);
    var ema50 = finiteOrNull(row && row.ema50);
    var price = finiteOrNull(row && row.ltp);
    if (price == null) price = finiteOrNull(row && row.ema_close);
    if (ema20 == null || ema50 == null || price == null) return "flat";
    if (ema20 > ema50 && price > ema20) return "up";
    if (ema20 < ema50 && price < ema20) return "down";
    return "flat";
  }

  function filterTrendAligned(list, panel, on) {
    if (!on) return (list || []).slice();
    return (list || []).filter(function (r) {
      var bias = alignedTrend(r);
      return panel === "gain" ? bias !== "down" : bias !== "up";
    });
  }

  function readTrendAligned() {
    try {
      return localStorage.getItem("af_trend_aligned") === "1";
    } catch (e) {
      return false;
    }
  }

  function writeTrendAligned(on) {
    try {
      localStorage.setItem("af_trend_aligned", on ? "1" : "0");
    } catch (e) {
      /* private mode */
    }
  }

  /** Keep *key* only while a heatmap card still carries it; otherwise fall back to All (null). */
  function resolveSectorFilter(key, items) {
    if (!key) return null;
    for (var i = 0; i < (items || []).length; i++) {
      if (items[i] && items[i].key === key) return key;
    }
    return null;
  }

  /** "#sector=Nifty%20PSU%20Bank" ↔ "NSE_INDEX|Nifty PSU Bank" */
  function sectorHash(key) {
    if (!key) return "";
    var short = key.indexOf(SECTOR_KEY_PREFIX) === 0 ? key.slice(SECTOR_KEY_PREFIX.length) : key;
    return "#" + SECTOR_HASH_PREFIX + encodeURIComponent(short);
  }

  function parseSectorHash(hash) {
    var h = String(hash || "").replace(/^#/, "");
    var parts = h.split("&");
    for (var i = 0; i < parts.length; i++) {
      if (parts[i].indexOf(SECTOR_HASH_PREFIX) !== 0) continue;
      var raw;
      try {
        raw = decodeURIComponent(parts[i].slice(SECTOR_HASH_PREFIX.length)).trim();
      } catch (e) {
        return null;
      }
      if (!raw) return null;
      return raw.indexOf("|") >= 0 ? raw : SECTOR_KEY_PREFIX + raw;
    }
    return null;
  }

  function countLabel(shown, total, filtered) {
    return filtered ? shown + " of " + total : String(total);
  }

  function emptyText(panel, sectorName, aligned) {
    var gain = panel === "gain";
    var bound = gain
      ? "above +" + AF_CONFIG.GAINER_MIN + "%"
      : "below −" + Math.abs(AF_CONFIG.LOSER_MAX) + "%";
    var trendBit = aligned
      ? gain
        ? " with an upward or sideways daily trend"
        : " with a downward or sideways daily trend"
      : "";
    if (sectorName) return "No " + sectorName + " futures " + bound + trendBit + ".";
    return "No stock futures with % change " + bound + trendBit + ".";
  }

  function sectorNameFor(key) {
    if (!key) return "";
    return sectorNames[key] || key.replace(SECTOR_KEY_PREFIX, "");
  }

  function heatmapMetaText(hm, data) {
    if (!hm) return "% vs day open";
    var bits = ["% vs day open"];
    if (hm.prior_session) {
      var lbl = (data && data.display_session_label) || hm.session_date || "";
      bits.push(lbl ? lbl + " close" : "prior session");
    } else if (hm.bucket === "pre-open") {
      bits.push("from 09:15 IST");
    } else if (hm.bucket) {
      bits.push("15m · " + hm.bucket + " IST");
    }
    return bits.join(" · ");
  }

  function heatmapItems(data) {
    var hm = data && data.sector_heatmap;
    return sortSectorItems((hm && hm.items) || []);
  }

  /** Grid is rebuilt on every poll — keep keyboard focus on the same card. */
  function focusedSectorKey(grid) {
    var el = document.activeElement;
    if (!el || !grid.contains || !grid.contains(el) || !el.getAttribute) return null;
    return el.getAttribute("data-sector-key");
  }

  function renderHeatmap(data) {
    var grid = $("afHeatmapGrid");
    if (!grid) return;
    var hm = data && data.sector_heatmap;
    var items = heatmapItems(data);
    var scale = sectorScale(items);
    var refocus = focusedSectorKey(grid);
    grid.innerHTML = items
      .map(function (it) {
        return sectorCellHtml(it, scale, sectorFilter);
      })
      .join("");
    if (refocus && grid.querySelectorAll) {
      var cells = grid.querySelectorAll(".af-hm-cell");
      for (var i = 0; i < cells.length; i++) {
        if (cells[i].getAttribute("data-sector-key") === refocus) {
          cells[i].focus();
          break;
        }
      }
    }
    $("afHeatmapEmpty").hidden = items.length > 0;
    $("afHeatmapMeta").textContent = heatmapMetaText(hm, data);
  }

  function renderFilterState() {
    var name = sectorNameFor(sectorFilter);
    var allBtn = $("afSectorAll");
    if (allBtn) {
      allBtn.setAttribute("aria-pressed", sectorFilter ? "false" : "true");
      allBtn.classList.toggle("is-active", !sectorFilter);
    }
    var section = $("afHeatmap");
    if (section) section.classList.toggle("is-filtered", !!sectorFilter);
    var trendBtn = $("afTrendAligned");
    if (trendBtn) {
      trendBtn.setAttribute("aria-pressed", trendAligned ? "true" : "false");
      trendBtn.classList.toggle("is-active", !!trendAligned);
    }
    var bar = $("afFilterBar");
    if (bar) bar.hidden = !sectorFilter;
    var nameEl = $("afFilterName");
    if (nameEl) nameEl.textContent = name;
  }

  function rvolIcon(pct) {
    var cfg = AF_CONFIG.RVOL;
    if (pct > cfg.hot) return "🔥";
    if (pct >= cfg.elevated) return "⬆";
    if (pct >= cfg.warn) return "⚠️";
    return "❌";
  }

  function rvolHtml(r) {
    var raw = r && r.rvol;
    var n = raw == null || raw === "" ? NaN : Number(raw);
    if (!isFinite(n)) {
      return '<span class="af-rvol af-rvol-empty" title="RVOL unavailable">—</span>';
    }
    var tip =
      "RVOL " +
      n.toFixed(0) +
      "% · day cum volume " +
      formatVolume(r.day_volume) +
      (r.rvol_slot_volume != null
        ? " · vol " + formatVolume(r.rvol_slot_volume)
        : "") +
      (r.rvol_avg_volume != null
        ? " / avg " + formatVolume(r.rvol_avg_volume)
        : "") +
      (r.rvol_tod ? " · slot " + r.rvol_tod : "") +
      (r.rvol_days ? " · " + r.rvol_days + "d avg" : "");
    return (
      '<span class="af-rvol" title="' +
      escapeAttr(tip) +
      '">' +
      rvolIcon(n) +
      " " +
      Math.round(n) +
      "%</span>"
    );
  }

  function weightedSortScore(row, panel) {
    var cfg = AF_CONFIG.SORT;
    var pct = Number(row && row.pct_change);
    if (!isFinite(pct)) pct = 0;
    var mag = Math.abs(pct);
    var fPct = cfg.pctCap ? (Math.min(mag, cfg.pctCap) / cfg.pctCap) * cfg.pctPts : 0;

    var star = row && row.sector_star;
    var wantStar = panel === "gain" ? "green" : "red";
    var fStar = star === wantStar ? cfg.starPts : 0;

    var trend = (row && row.trend) || "";
    var wantTrend = panel === "gain" ? "up" : "down";
    var fTrend = trend === wantTrend ? cfg.trendPts : 0;

    var rvol = row && row.rvol != null && row.rvol !== "" ? Number(row.rvol) : 0;
    if (!isFinite(rvol) || rvol < 0) rvol = 0;
    var fRvol = cfg.rvolCap ? (Math.min(rvol, cfg.rvolCap) / cfg.rvolCap) * cfg.rvolPts : 0;

    var streak = Number(row && row.candle_run_count);
    if (!isFinite(streak) || streak < 0) streak = 0;
    var wantColor = panel === "gain" ? "green" : "red";
    if ((row && row.candle_run_color) !== wantColor) streak = 0;
    var fStreak = cfg.streakCap
      ? (Math.min(streak, cfg.streakCap) / cfg.streakCap) * cfg.streakPts
      : 0;

    var total = fPct + fStar + fTrend + fRvol + fStreak;
    return {
      score: total,
      pct: fPct,
      star: fStar,
      trend: fTrend,
      rvol: fRvol,
      streak: fStreak,
      pct_change: pct,
    };
  }

  function scoreTooltip(row, panel) {
    var sc = weightedSortScore(row, panel);
    return (
      "Score " +
      sc.score.toFixed(1) +
      " · %chg " +
      sc.pct.toFixed(1) +
      " · star " +
      sc.star.toFixed(0) +
      " · trend " +
      sc.trend.toFixed(0) +
      " · RVOL " +
      sc.rvol.toFixed(1) +
      " · streak " +
      sc.streak.toFixed(1)
    );
  }

  function compareWeighted(a, b, panel) {
    var sa = weightedSortScore(a, panel).score;
    var sb = weightedSortScore(b, panel).score;
    if (sb !== sa) return sb - sa;
    var pa = Math.abs(Number(a.pct_change) || 0);
    var pb = Math.abs(Number(b.pct_change) || 0);
    if (pb !== pa) return pb - pa;
    return String(a.symbol || "").localeCompare(String(b.symbol || ""));
  }

  function qualifiesGlow(row, panel) {
    var rvol = row && row.rvol != null && row.rvol !== "" ? Number(row.rvol) : NaN;
    if (!isFinite(rvol) || !(rvol > AF_CONFIG.RVOL.glow)) return false;
    if (panel === "gain") {
      return row.trend === "up" && row.sector_star === "green";
    }
    if (panel === "lose") {
      return row.trend === "down" && row.sector_star === "red";
    }
    return false;
  }

  function rowHtml(r, panel) {
    var pct = Number(r.pct_change);
    var sym = escapeHtml(r.symbol || "");
    var futSym = escapeAttr(r.future_symbol || "");
    var ik = escapeAttr(r.instrument_key || "");
    var glow = qualifiesGlow(r, panel);
    var tip = escapeAttr(scoreTooltip(r, panel));
    return (
      '<tr class="' +
      (glow ? "af-row-glow" : "") +
      '">' +
      "<td class=\"af-c-sym\"><button type=\"button\" class=\"af-sym\" title=\"" +
      tip +
      "\" data-symbol=\"" +
      sym +
      "\" data-future-symbol=\"" +
      futSym +
      "\" data-instrument-key=\"" +
      ik +
      "\">" +
      sym +
      "</button></td>" +
      '<td class="af-c-sector"><span class="af-sector-name">' +
      escapeHtml(r.sector || "—") +
      "</span>" +
      starHtml(r.sector_star) +
      "</td>" +
      '<td class="num af-c-ltp">' +
      formatLtp(r.ltp) +
      "</td>" +
      '<td class="num af-c-pct ' +
      pctClass(pct) +
      '">' +
      formatPct(pct) +
      "</td>" +
      '<td class="ctr af-c-trend" data-label="Trend">' +
      trendHtml(r.trend) +
      "</td>" +
      '<td class="ctr af-c-streak" data-label="Streak">' +
      candleRunHtml(r) +
      "</td>" +
      '<td class="ctr af-c-rvol" data-label="RVOL">' +
      rvolHtml(r) +
      "</td>" +
      "</tr>"
    );
  }

  function escapeHtml(s) {
    return String(s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function escapeAttr(s) {
    return escapeHtml(s);
  }

  function isMobileView() {
    if (mobileMql) return mobileMql.matches;
    return window.innerWidth <= AF_CONFIG.MOBILE_MAX_WIDTH;
  }

  function topN() {
    return isMobileView() ? AF_CONFIG.TOP_N_MOBILE : AF_CONFIG.TOP_N_DESKTOP;
  }

  function visibleSlice(list, isExpanded) {
    var n = topN();
    if (isExpanded || list.length <= n) return list;
    return list.slice(0, n);
  }

  function syncPanelControls(panel, total) {
    var isGain = panel === "gain";
    var controls = $(isGain ? "afGainControls" : "afLoseControls");
    var expandBtn = $(isGain ? "afGainExpand" : "afLoseExpand");
    var collapseBtn = $(isGain ? "afGainCollapse" : "afLoseCollapse");
    var isExp = !!expanded[panel];
    var n = topN();
    var needsToggle = total > n;
    collapseBtn.title = "Show top " + n;
    controls.hidden = !needsToggle;
    if (!needsToggle) {
      expandBtn.hidden = true;
      collapseBtn.hidden = true;
      return;
    }
    expandBtn.hidden = isExp;
    collapseBtn.hidden = !isExp;
  }

  function renderPanel(panel) {
    var list = cachedLists[panel] || [];
    var isGain = panel === "gain";
    var body = $(isGain ? "afGainBody" : "afLoseBody");
    var empty = $(isGain ? "afGainEmpty" : "afLoseEmpty");
    var countEl = $(isGain ? "afGainCount" : "afLoseCount");
    var total = (allLists[panel] || []).length;
    var narrowed = !!sectorFilter || trendAligned;
    countEl.textContent = countLabel(list.length, total, narrowed);
    countEl.title = narrowed
      ? list.length +
        " of " +
        total +
        " " +
        (isGain ? "gainers" : "losers") +
        (sectorFilter ? " in " + sectorNameFor(sectorFilter) : "") +
        (trendAligned ? " · trend aligned" : "")
      : "";
    var slice = visibleSlice(list, expanded[panel]);
    body.innerHTML = slice
      .map(function (r) {
        return rowHtml(r, panel);
      })
      .join("");
    empty.textContent = emptyText(panel, sectorFilter ? sectorNameFor(sectorFilter) : "", trendAligned);
    empty.hidden = list.length > 0;
    syncPanelControls(panel, list.length);
  }

  function renderBothPanels() {
    var n = topN();
    if (cachedLists.gain.length <= n) expanded.gain = false;
    if (cachedLists.lose.length <= n) expanded.lose = false;
    renderPanel("gain");
    renderPanel("lose");
  }

  function applySectorFilter() {
    cachedLists.gain = filterTrendAligned(filterBySector(allLists.gain, sectorFilter), "gain", trendAligned);
    cachedLists.lose = filterTrendAligned(filterBySector(allLists.lose, sectorFilter), "lose", trendAligned);
  }

  function setTrendAligned(on) {
    var next = !!on;
    if (next === trendAligned) {
      renderFilterState();
      return;
    }
    trendAligned = next;
    writeTrendAligned(trendAligned);
    expanded.gain = false;
    expanded.lose = false;
    applySectorFilter();
    renderFilterState();
    renderBothPanels();
  }

  function writeSectorHash() {
    var loc = window.location;
    var hist = window.history;
    if (!loc || !hist || typeof hist.replaceState !== "function") return;
    if (parseSectorHash(loc.hash) === sectorFilter) return;
    try {
      hist.replaceState(hist.state, "", loc.pathname + loc.search + sectorHash(sectorFilter));
    } catch (e) {
      /* file:// or sandboxed frames */
    }
  }

  /** Select a sector (same key again → All). Collapse state resets on every change. */
  function setSectorFilter(key, opts) {
    var next = key || null;
    if (next && opts && opts.toggle && next === sectorFilter) next = null;
    if (lastRendered) next = resolveSectorFilter(next, heatmapItems(lastRendered));
    if (next === sectorFilter) return;
    sectorFilter = next;
    expanded.gain = false;
    expanded.lose = false;
    writeSectorHash();
    applySectorFilter();
    if (lastRendered) renderHeatmap(lastRendered);
    renderFilterState();
    renderBothPanels();
  }

  function onHeatmapClick(ev) {
    var t = ev.target;
    if (!t || !t.closest) return;
    var cell = t.closest(".af-hm-cell");
    if (!cell || cell.disabled) return;
    var key = cell.getAttribute("data-sector-key");
    if (!key) return;
    setSectorFilter(key, { toggle: true });
  }

  function render(data) {
    var rows = (data && data.rows) || [];
    var gainers;
    var losers;
    var gMin = AF_CONFIG.GAINER_MIN;
    var lMax = AF_CONFIG.LOSER_MAX;
    if (rows.length) {
      gainers = rows
        .filter(function (r) {
          return Number(r.pct_change) > gMin;
        })
        .sort(function (a, b) {
          return compareWeighted(a, b, "gain");
        });
      losers = rows
        .filter(function (r) {
          return Number(r.pct_change) < lMax;
        })
        .sort(function (a, b) {
          return compareWeighted(a, b, "lose");
        });
    } else {
      gainers = ((data && data.gainers) || []).slice().sort(function (a, b) {
        return compareWeighted(a, b, "gain");
      });
      losers = ((data && data.losers) || []).slice().sort(function (a, b) {
        return compareWeighted(a, b, "lose");
      });
    }
    allLists.gain = gainers;
    allLists.lose = losers;
    lastRendered = data;
    var items = heatmapItems(data);
    sectorNames = {};
    items.forEach(function (it) {
      if (it && it.key) sectorNames[it.key] = it.name || it.key;
    });
    var kept = resolveSectorFilter(sectorFilter, items);
    if (kept !== sectorFilter) {
      sectorFilter = kept;
      expanded.gain = false;
      expanded.lose = false;
      writeSectorHash();
    }
    applySectorFilter();
    renderHeatmap(data);
    renderFilterState();
    renderBothPanels();
    $("afUpdated").textContent = (data && data.last_updated_label) || "Last updated —";
    var staleEl = $("afStale");
    if (data && data.stale) {
      staleEl.hidden = false;
    } else {
      staleEl.hidden = true;
    }
  }

  function showError(msg) {
    var el = $("afError");
    if (!msg) {
      el.hidden = true;
      el.textContent = "";
      return;
    }
    el.hidden = false;
    el.textContent = msg;
  }

  async function load() {
    try {
      var res = await fetch(apiBase() + "/api/active-futures/snapshot", {
        headers: {
          Authorization: "Bearer " + token(),
          Accept: "application/json",
        },
        cache: "no-store",
      });
      if (res.status === 401) {
        window.location.href = "login.html";
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      var data = await res.json();
      lastGood = data;
      render(data);
      showError("");
    } catch (err) {
      if (lastGood) {
        var stale = Object.assign({}, lastGood, { stale: true });
        render(stale);
        showError("");
      } else {
        showError("Could not load Dynamis. " + (err && err.message ? err.message : ""));
      }
    }
  }

  function startPoll() {
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(load, POLL_MS);
  }

  function openChartFromButton(btn) {
    if (!btn) return;
    var symbol = (btn.getAttribute("data-symbol") || "").trim().toUpperCase();
    if (!symbol) return;
    var instrumentKey = (btn.getAttribute("data-instrument-key") || "").trim();
    var futureSymbol = (btn.getAttribute("data-future-symbol") || "").trim();
    loadOpenAlgoChartModal()
      .then(function (mod) {
        if (!mod || typeof mod.openOpenAlgoChart !== "function") {
          throw new Error("OpenAlgo Chart module unavailable");
        }
        return mod.openOpenAlgoChart({
          symbol: symbol,
          exchange: "NSE",
          instrumentType: "FUT",
          instrumentKey: instrumentKey,
          displaySymbol: futureSymbol || symbol + " FUT",
          timeframe: "15m",
          persistKey: false,
        });
      })
      .catch(function (err) {
        if (window.console && window.console.warn) {
          window.console.warn("Dynamis OpenAlgo chart:", err);
        }
      });
  }

  function onTableClick(ev) {
    var t = ev.target;
    if (!t || !t.closest) return;
    var btn = t.closest(".af-sym");
    if (!btn) return;
    ev.preventDefault();
    openChartFromButton(btn);
  }

  // Expose for unit tests / console debugging
  window.AF_CONFIG = AF_CONFIG;
  window.__afTest = {
    weightedSortScore: weightedSortScore,
    compareWeighted: compareWeighted,
    qualifiesGlow: qualifiesGlow,
    rvolIcon: rvolIcon,
    rvolHtml: rvolHtml,
    formatVolume: formatVolume,
    topN: topN,
    visibleSlice: visibleSlice,
    rowHtml: rowHtml,
    candleRunHtml: candleRunHtml,
    sortSectorItems: sortSectorItems,
    sectorScale: sectorScale,
    sectorIntensity: sectorIntensity,
    sectorColor: sectorColor,
    sectorCellHtml: sectorCellHtml,
    relLuminance: relLuminance,
    filterBySector: filterBySector,
    alignedTrend: alignedTrend,
    filterTrendAligned: filterTrendAligned,
    setTrendAligned: setTrendAligned,
    resolveSectorFilter: resolveSectorFilter,
    sectorHash: sectorHash,
    parseSectorHash: parseSectorHash,
    countLabel: countLabel,
    emptyText: emptyText,
    render: render,
    setSectorFilter: setSectorFilter,
    state: function () {
      return {
        sectorFilter: sectorFilter,
        trendAligned: trendAligned,
        expanded: { gain: expanded.gain, lose: expanded.lose },
        gain: cachedLists.gain.map(function (r) {
          return r.symbol;
        }),
        lose: cachedLists.lose.map(function (r) {
          return r.symbol;
        }),
      };
    },
    setExpanded: function (panel, v) {
      expanded[panel] = !!v;
    },
  };

  var lastTopN = null;
  function onViewportChange() {
    var n = topN();
    if (n === lastTopN) return;
    lastTopN = n;
    expanded.gain = false;
    expanded.lose = false;
    renderBothPanels();
  }

  document.addEventListener("DOMContentLoaded", function () {
    var hmGrid = $("afHeatmapGrid");
    if (hmGrid) {
      hmGrid.style.setProperty("--af-hm-cols", String(AF_CONFIG.HEATMAP.COLS_DESKTOP));
      hmGrid.style.setProperty("--af-hm-cols-mobile", String(AF_CONFIG.HEATMAP.COLS_MOBILE));
    }
    $("afRefresh").addEventListener("click", function () {
      load();
    });
    $("afGainExpand").addEventListener("click", function () {
      expanded.gain = true;
      renderPanel("gain");
    });
    $("afGainCollapse").addEventListener("click", function () {
      expanded.gain = false;
      renderPanel("gain");
    });
    $("afLoseExpand").addEventListener("click", function () {
      expanded.lose = true;
      renderPanel("lose");
    });
    $("afLoseCollapse").addEventListener("click", function () {
      expanded.lose = false;
      renderPanel("lose");
    });
    $("afGainBody").addEventListener("click", onTableClick);
    $("afLoseBody").addEventListener("click", onTableClick);
    if (hmGrid) hmGrid.addEventListener("click", onHeatmapClick);
    var clearFilter = function () {
      setSectorFilter(null);
    };
    $("afSectorAll").addEventListener("click", clearFilter);
    $("afFilterClear").addEventListener("click", clearFilter);
    var trendBtn = $("afTrendAligned");
    if (trendBtn) {
      trendBtn.addEventListener("click", function () {
        setTrendAligned(!trendAligned);
      });
    }
    trendAligned = readTrendAligned();
    sectorFilter = parseSectorHash(window.location.hash);
    renderFilterState();
    window.addEventListener("hashchange", function () {
      setSectorFilter(parseSectorHash(window.location.hash));
    });
    lastTopN = topN();
    if (mobileMql) {
      if (mobileMql.addEventListener) mobileMql.addEventListener("change", onViewportChange);
      else if (mobileMql.addListener) mobileMql.addListener(onViewportChange);
    }
    window.addEventListener("resize", onViewportChange);
    window.addEventListener("orientationchange", onViewportChange);
    load();
    startPoll();
  });
})();
