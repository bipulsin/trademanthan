(function () {
  "use strict";

  var POLL_MS = 30000;
  var TOP_N = 10;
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
    if (star === "green") return '<span class="af-star af-star-green" title="Top sector">★</span>';
    if (star === "red") return '<span class="af-star af-star-red" title="Weak sector">★</span>';
    return "";
  }

  function candleRunHtml(r) {
    var label = (r && r.candle_run_label) || "";
    if (!label) {
      return '<span class="af-run af-run-empty" title="No clear 5m run">—</span>';
    }
    var title =
      r.candle_run_color === "green"
        ? "Continuous green 5m candles"
        : r.candle_run_color === "red"
          ? "Continuous red 5m candles"
          : "Continuous 5m candles";
    return '<span class="af-run" title="' + escapeHtml(title) + '">' + escapeHtml(label) + "</span>";
  }

  function rowHtml(r) {
    var pct = Number(r.pct_change);
    var sym = escapeHtml(r.symbol || "");
    var futSym = escapeAttr(r.future_symbol || "");
    var ik = escapeAttr(r.instrument_key || "");
    return (
      "<tr>" +
      "<td><button type=\"button\" class=\"af-sym\" data-symbol=\"" +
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

  function visibleSlice(list, isExpanded) {
    if (isExpanded || list.length <= TOP_N) return list;
    return list.slice(0, TOP_N);
  }

  function syncPanelControls(panel, total) {
    var isGain = panel === "gain";
    var controls = $(isGain ? "afGainControls" : "afLoseControls");
    var expandBtn = $(isGain ? "afGainExpand" : "afLoseExpand");
    var collapseBtn = $(isGain ? "afGainCollapse" : "afLoseCollapse");
    var isExp = !!expanded[panel];
    var needsToggle = total > TOP_N;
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
    body.innerHTML = slice.map(rowHtml).join("");
    empty.hidden = list.length > 0;
    syncPanelControls(panel, list.length);
  }

  function render(data) {
    var rows = (data && data.rows) || [];
    var gainers;
    var losers;
    if (rows.length) {
      gainers = rows
        .filter(function (r) {
          return Number(r.pct_change) > 1;
        })
        .sort(function (a, b) {
          return Number(b.pct_change) - Number(a.pct_change);
        });
      losers = rows
        .filter(function (r) {
          return Number(r.pct_change) < -1;
        })
        .sort(function (a, b) {
          return Number(a.pct_change) - Number(b.pct_change);
        });
    } else {
      gainers = (data && data.gainers) || [];
      losers = (data && data.losers) || [];
    }
    cachedLists.gain = gainers;
    cachedLists.lose = losers;
    if (gainers.length <= TOP_N) expanded.gain = false;
    if (losers.length <= TOP_N) expanded.lose = false;
    renderPanel("gain");
    renderPanel("lose");
    $("afUpdated").textContent = (data && data.last_updated_label) || "Last updated —";
    var sessionEl = $("afSessionLabel");
    if (sessionEl) {
      var sess =
        (data && (data.display_session_label || data.display_session || data.as_of_date || data.session_date)) ||
        "";
      if (sess) {
        sessionEl.textContent = data.showing_prior_session ? "showing " + sess : "session " + sess;
      } else {
        sessionEl.textContent = "session —";
      }
    }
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
        showError("Could not load Active Futures. " + (err && err.message ? err.message : ""));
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
          timeframe: "5m",
          persistKey: false,
        });
      })
      .catch(function (err) {
        if (window.console && window.console.warn) {
          window.console.warn("Active Futures OpenAlgo chart:", err);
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
    load();
    startPoll();
  });
})();
