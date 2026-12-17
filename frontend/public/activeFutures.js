(function () {
  "use strict";

  var POLL_MS = 30000;
  var lastGood = null;
  var pollTimer = null;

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

  function rowHtml(r) {
    var pct = Number(r.pct_change);
    return (
      "<tr>" +
      "<td>" + escapeHtml(r.symbol || "") + "</td>" +
      "<td>" + escapeHtml(r.sector || "—") + starHtml(r.sector_star) + "</td>" +
      '<td class="num">' + formatLtp(r.ltp) + "</td>" +
      '<td class="num ' + pctClass(pct) + '">' + formatPct(pct) + "</td>" +
      '<td class="ctr">' + trendHtml(r.trend) + "</td>" +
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

  function render(data) {
    var rows = (data && data.rows) || [];
    var gainers;
    var losers;
    if (rows.length) {
      gainers = rows.filter(function (r) { return Number(r.pct_change) > 1; })
        .sort(function (a, b) { return Number(b.pct_change) - Number(a.pct_change); });
      losers = rows.filter(function (r) { return Number(r.pct_change) < -1; })
        .sort(function (a, b) { return Number(a.pct_change) - Number(b.pct_change); });
    } else {
      gainers = (data && data.gainers) || [];
      losers = (data && data.losers) || [];
    }
    $("afGainCount").textContent = String(gainers.length);
    $("afLoseCount").textContent = String(losers.length);
    $("afGainBody").innerHTML = gainers.map(rowHtml).join("");
    $("afLoseBody").innerHTML = losers.map(rowHtml).join("");
    $("afGainEmpty").hidden = gainers.length > 0;
    $("afLoseEmpty").hidden = losers.length > 0;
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
        showError("Could not load Active Futures. " + (err && err.message ? err.message : ""));
      }
    }
  }

  function startPoll() {
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(load, POLL_MS);
  }

  document.addEventListener("DOMContentLoaded", function () {
    $("afRefresh").addEventListener("click", function () {
      load();
    });
    load();
    startPoll();
  });
})();
