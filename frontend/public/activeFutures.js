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
  };

  var POLL_MS = AF_CONFIG.POLL_MS;
  var mobileMql = window.matchMedia
    ? window.matchMedia("(max-width: " + AF_CONFIG.MOBILE_MAX_WIDTH + "px)")
    : null;
  var OPENALGO_MODAL_SRC = "./openalgo-chart/openalgo-chart-modal.js?v=5";
  var lastGood = null;
  var pollTimer = null;
  var expanded = { gain: false, lose: false };
  var cachedLists = { gain: [], lose: [] };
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

  function candleRunHtml(r) {
    var label = (r && r.candle_run_label) || "";
    if (!label) {
      return '<span class="af-run af-run-empty" title="No clear 15m run">—</span>';
    }
    var title =
      r.candle_run_color === "green"
        ? "Continuous green 15m candles"
        : r.candle_run_color === "red"
          ? "Continuous red 15m candles"
          : "Continuous 15m candles";
    return '<span class="af-run" title="' + escapeHtml(title) + '">' + escapeHtml(label) + "</span>";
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
      "<td><button type=\"button\" class=\"af-sym\" title=\"" +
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
      "<td>" +
      escapeHtml(r.sector || "—") +
      starHtml(r.sector_star) +
      "</td>" +
      '<td class="num">' +
      formatLtp(r.ltp) +
      "</td>" +
      '<td class="num ' +
      pctClass(pct) +
      '">' +
      formatPct(pct) +
      "</td>" +
      '<td class="ctr">' +
      trendHtml(r.trend) +
      "</td>" +
      '<td class="ctr">' +
      candleRunHtml(r) +
      "</td>" +
      '<td class="ctr">' +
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
    countEl.textContent = String(list.length);
    var slice = visibleSlice(list, expanded[panel]);
    body.innerHTML = slice
      .map(function (r) {
        return rowHtml(r, panel);
      })
      .join("");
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
    cachedLists.gain = gainers;
    cachedLists.lose = losers;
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
