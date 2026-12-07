/* TWCTO Camarilla Edge dashboard */
(function () {
  "use strict";

  var state = {
    summary: null,
    master: null,
    filter: "all",
    chart: null,
    chartApi: null,
    isAdmin: false,
  };

  function apiBase() {
    if (typeof trademanthanApiBase === "function") return trademanthanApiBase();
    return "";
  }

  function token() {
    return localStorage.getItem("trademanthan_token") || "";
  }

  function headers() {
    return {
      Authorization: "Bearer " + token(),
      "Content-Type": "application/json",
    };
  }

  function money(n) {
    if (n === null || n === undefined || n === "") return "—";
    var v = Number(n);
    if (!isFinite(v)) return "—";
    var sign = v < 0 ? "-" : "";
    return sign + "₹" + Math.abs(v).toLocaleString("en-IN", { maximumFractionDigits: 2 });
  }

  function num(n, d) {
    if (n === null || n === undefined || n === "") return "—";
    var v = Number(n);
    if (!isFinite(v)) return "—";
    return v.toLocaleString("en-IN", { maximumFractionDigits: d == null ? 2 : d });
  }

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function detectAdmin() {
    try {
      var u = JSON.parse(localStorage.getItem("trademanthan_user") || "{}");
      state.isAdmin = String(u.is_admin || "").trim() === "Yes";
    } catch (e) {
      state.isAdmin = false;
    }
    var wrap = document.getElementById("ceEnableWrap");
    if (wrap) wrap.hidden = !state.isAdmin;
  }

  async function api(path, opts) {
    var res = await fetch(apiBase() + path, Object.assign({ headers: headers() }, opts || {}));
    var data = null;
    try {
      data = await res.json();
    } catch (e) {
      data = null;
    }
    if (!res.ok) {
      var detail = (data && (data.detail || data.error)) || res.statusText || "request failed";
      throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    }
    return data;
  }

  function setText(id, text, cls) {
    var el = document.getElementById(id);
    if (!el) return;
    el.textContent = text;
    if (cls !== undefined) el.className = "ce-metric-val " + (cls || "");
  }

  function renderSummary(s) {
    state.summary = s;
    setText("ceEnabled", s.enabled ? "YES" : "NO", s.enabled ? "pos" : "");
    setText("ceMonitored", String(s.monitored != null ? s.monitored : "—"));
    setText("ceActive", String(s.active != null ? s.active : "—"));
    setText("cePending", String(s.pending != null ? s.pending : "—"));
    setText("ceBuySell", (s.buy || 0) + " / " + (s.sell || 0));
    setText("ceClosed", String(s.closed_today != null ? s.closed_today : "—"));
    setText("ceRealised", money(s.realised_pnl), Number(s.realised_pnl) >= 0 ? "pos" : "neg");
    setText("ceUnrealised", money(s.unrealised_pnl), Number(s.unrealised_pnl) >= 0 ? "pos" : "neg");
    var scan = s.last_scan || {};
    setText("ceLastScan", scan.last_scan_at || scan.at || "—");
    setText("ceDataHealth", scan.last_scan_ok === false ? "ERROR" : scan.last_scan_ok ? "OK" : "—");
    var m = s.master || {};
    var pill = document.getElementById("ceMasterVer");
    if (pill) {
      pill.textContent = m.version != null ? "Master v" + m.version + " · " + (m.symbol_count || 0) + " active" : "Master: not set";
    }
    var tog = document.getElementById("ceEnableToggle");
    if (tog) tog.checked = !!s.enabled;
    var status = document.getElementById("ceStatus");
    var neverScanned = !(scan.last_scan_at || scan.at);
    if (!s.enabled && status) {
      status.hidden = false;
      status.textContent =
        "Strategy is disabled — cards stay on NO_SETUP until an admin enables it (Enable strategy).";
    } else if (s.enabled && neverScanned && status) {
      status.hidden = false;
      status.textContent = "Strategy enabled — waiting for first 5m scan…";
    } else if (status && status.textContent && status.textContent.indexOf("Strategy") === 0) {
      status.hidden = true;
    }
    renderCards(s.cards || []);
  }

  function passFilter(card) {
    var f = state.filter;
    if (f === "all" || card.empty) return true;
    if (f === "BUY") {
      var d = (card.direction || "").toUpperCase();
      return d === "LONG" || d === "BUY";
    }
    if (f === "SELL") {
      var d2 = (card.direction || "").toUpperCase();
      return d2 === "SHORT" || d2 === "SELL";
    }
    return card.status === f;
  }

  function renderCards(cards) {
    var grid = document.getElementById("ceGrid");
    var status = document.getElementById("ceStatus");
    if (!grid) return;
    grid.innerHTML = "";
    var shown = 0;
    cards.forEach(function (card, idx) {
      if (card.empty) {
        var empty = document.createElement("div");
        empty.className = "ce-card empty";
        empty.innerHTML = "<div class='ce-sym'>—</div><div class='ce-fut'>empty slot</div>";
        grid.appendChild(empty);
        return;
      }
      if (!passFilter(card)) return;
      shown += 1;
      var el = document.createElement("article");
      var cls = ["ce-card"];
      if (card.status === "ACTIVE") cls.push("active");
      if (card.status === "PENDING_TRIGGER") cls.push("pending");
      if (!card.available) cls.push("unavailable");
      el.className = cls.join(" ");
      el.dataset.symbol = card.symbol || "";
      var chg = card.change_pct;
      var chgCls = Number(chg) > 0 ? "pos" : Number(chg) < 0 ? "neg" : "";
      var levels = card.levels || {};
      var trade = card.trade || {};
      var pending = card.pending || {};
      var tradeHtml = "";
      if (card.status === "ACTIVE" && trade.entry_price != null) {
        tradeHtml =
          "<div class='ce-trade-line'>" +
          esc(trade.direction || "") +
          " " +
          esc(trade.setup || "") +
          " · entry " +
          num(trade.entry_price) +
          " · SL " +
          num(trade.stop) +
          " · TP " +
          num(trade.target) +
          "</div>";
      } else if (card.status === "PENDING_TRIGGER" && pending.setup) {
        tradeHtml =
          "<div class='ce-trade-line'>PENDING " +
          esc(pending.direction || "") +
          " " +
          esc(pending.setup || "") +
          " · trigger " +
          num(pending.trigger) +
          "</div>";
      }
      el.innerHTML =
        "<div class='ce-card-top'>" +
        "<div><div class='ce-sym'>" +
        esc(card.symbol) +
        "</div><span class='ce-fut'>" +
        esc(card.future_symbol || "") +
        " · lot " +
        esc(card.lot_size || "—") +
        "</span></div>" +
        "<span class='ce-badge " +
        esc(card.status || "") +
        "'>" +
        esc(card.status || "—") +
        "</span></div>" +
        "<div class='ce-ltp'>" +
        num(card.ltp) +
        " <span class='ce-chg " +
        chgCls +
        "'>" +
        (chg == null ? "" : (Number(chg) > 0 ? "+" : "") + num(chg, 2) + "%") +
        "</span></div>" +
        "<div class='ce-fut'>5m " +
        esc((card.last_bar_time || "").slice(11, 16) || "—") +
        " · VWAP " +
        num(card.vwap) +
        " · EMA21 " +
        num(card.ema21) +
        "</div>" +
        "<div class='ce-levels'>" +
        "<span>H3 " +
        num(levels.h3) +
        "</span><span>H4 " +
        num(levels.h4) +
        "</span><span>H5 " +
        num(levels.h5) +
        "</span>" +
        "<span>L3 " +
        num(levels.l3) +
        "</span><span>L4 " +
        num(levels.l4) +
        "</span><span>L5 " +
        num(levels.l5) +
        "</span></div>" +
        tradeHtml;
      el.addEventListener("click", function () {
        openChart(card.symbol);
      });
      grid.appendChild(el);
    });
    if (status) {
      status.hidden = shown > 0 || (cards || []).some(function (c) { return !c.empty; });
      if (!status.hidden) status.textContent = "No symbols match the filter (or Master Setup is empty).";
    }
  }

  async function refresh() {
    var err = document.getElementById("ceError");
    var status = document.getElementById("ceStatus");
    if (err) err.hidden = true;
    try {
      var data = await api("/api/camarilla-edge/summary");
      if (status) status.hidden = true;
      renderSummary(data);
    } catch (e) {
      if (status) status.hidden = true;
      if (err) {
        err.hidden = false;
        err.textContent = e.message || String(e);
      }
    }
  }

  async function loadMaster() {
    var data = await api("/api/camarilla-edge/master");
    state.master = data;
    var cur = data.current || null;
    var input = document.getElementById("ceMasterInput");
    if (input) input.value = cur ? cur.symbols_csv || "" : "";
    var tbody = document.querySelector("#ceMasterTable tbody");
    if (tbody) {
      tbody.innerHTML = "";
      (cur && cur.symbols ? cur.symbols : []).forEach(function (s) {
        var tr = document.createElement("tr");
        tr.innerHTML =
          "<td>" +
          esc(s.symbol) +
          "</td><td>" +
          esc(s.future_symbol || "—") +
          "</td><td>" +
          esc(s.lot_size || "—") +
          "</td><td>" +
          esc((s.active_from || "").slice(0, 16) || "—") +
          "</td><td><input type='checkbox' data-sym='" +
          esc(s.symbol) +
          "' " +
          (s.is_active ? "checked" : "") +
          " /></td>";
        tbody.appendChild(tr);
      });
    }
    var audit = document.getElementById("ceMasterAudit");
    if (audit) {
      audit.innerHTML = "";
      (data.history || []).forEach(function (h) {
        var li = document.createElement("li");
        li.textContent =
          "v" +
          h.version +
          (h.is_current ? " (current)" : "") +
          " · " +
          (h.created_at || "") +
          " · " +
          (h.symbols_csv || "");
        audit.appendChild(li);
      });
    }
  }

  function openMaster() {
    var modal = document.getElementById("ceMasterModal");
    var err = document.getElementById("ceMasterError");
    if (err) err.hidden = true;
    if (modal) modal.hidden = false;
    loadMaster().catch(function (e) {
      if (err) {
        err.hidden = false;
        err.textContent = e.message || String(e);
      }
    });
  }

  function closeMaster() {
    var modal = document.getElementById("ceMasterModal");
    if (modal) modal.hidden = true;
  }

  async function saveSetup() {
    var err = document.getElementById("ceMasterError");
    if (err) err.hidden = true;
    try {
      var symbols = document.getElementById("ceMasterInput").value || "";
      await api("/api/camarilla-edge/master/setup", {
        method: "POST",
        body: JSON.stringify({ symbols: symbols }),
      });
      await loadMaster();
      await refresh();
    } catch (e) {
      if (err) {
        err.hidden = false;
        err.textContent = e.message || String(e);
      }
    }
  }

  async function saveChanges() {
    var err = document.getElementById("ceMasterError");
    if (err) err.hidden = true;
    try {
      var boxes = document.querySelectorAll("#ceMasterTable input[type=checkbox][data-sym]");
      var changes = [];
      boxes.forEach(function (b) {
        changes.push({ symbol: b.getAttribute("data-sym"), is_active: !!b.checked });
      });
      await api("/api/camarilla-edge/master/changes", {
        method: "POST",
        body: JSON.stringify({ changes: changes }),
      });
      await loadMaster();
      await refresh();
    } catch (e) {
      if (err) {
        err.hidden = false;
        err.textContent = e.message || String(e);
      }
    }
  }

  function closeChart() {
    var modal = document.getElementById("ceChartModal");
    if (modal) modal.hidden = true;
    if (state.chartApi) {
      try {
        state.chartApi.remove();
      } catch (e) {}
      state.chartApi = null;
    }
  }

  async function openChart(symbol) {
    if (!symbol) return;
    var modal = document.getElementById("ceChartModal");
    var title = document.getElementById("ceChartTitle");
    var meta = document.getElementById("ceChartMeta");
    var summary = document.getElementById("ceChartSummary");
    var host = document.getElementById("ceChartHost");
    if (title) title.textContent = symbol + " · 5m futures";
    if (modal) modal.hidden = false;
    if (host) host.innerHTML = "";
    try {
      var data = await api("/api/camarilla-edge/chart/" + encodeURIComponent(symbol));
      if (!data.ok) throw new Error(data.error || "chart failed");
      if (meta) {
        meta.textContent =
          (data.future_symbol || "") +
          " · lot " +
          (data.lot_size || "—") +
          " · status " +
          ((data.summary && data.summary.status) || "—");
      }
      if (summary) {
        var shade = data.shade || {};
        summary.textContent = shade.entry_price
          ? (shade.direction || "") +
            " entry " +
            shade.entry_price +
            " SL " +
            shade.stop +
            " TP " +
            shade.target +
            (shade.exit_reason ? " · " + shade.exit_reason : shade.open ? " · OPEN" : "")
          : "No trade shade";
      }
      drawChart(host, data);
    } catch (e) {
      if (summary) summary.textContent = e.message || String(e);
    }
  }

  function drawChart(host, data) {
    if (!host || !window.LightweightCharts) {
      host.textContent = "Chart library unavailable";
      return;
    }
    if (state.chartApi) {
      try {
        state.chartApi.remove();
      } catch (e) {}
    }
    var chart = window.LightweightCharts.createChart(host, {
      layout: { background: { color: "#0a100e" }, textColor: "#8fa398" },
      grid: { vertLines: { color: "rgba(180,210,190,0.08)" }, horzLines: { color: "rgba(180,210,190,0.08)" } },
      rightPriceScale: { borderColor: "rgba(180,210,190,0.2)" },
      timeScale: { borderColor: "rgba(180,210,190,0.2)", timeVisible: true, secondsVisible: false },
      width: host.clientWidth,
      height: host.clientHeight || 420,
    });
    state.chartApi = chart;
    var candleSeries = chart.addCandlestickSeries({
      upColor: "#3dba7a",
      downColor: "#e06b6b",
      borderVisible: false,
      wickUpColor: "#3dba7a",
      wickDownColor: "#e06b6b",
    });
    var vwap = chart.addLineSeries({ color: "#86efac", lineWidth: 2, title: "VWAP" });
    var ema = chart.addLineSeries({ color: "#d4a017", lineWidth: 2, title: "EMA21" });

    function toUnix(iso) {
      return Math.floor(new Date(iso).getTime() / 1000);
    }

    var candles = (data.candles || []).map(function (c) {
      return {
        time: toUnix(c.time),
        open: c.open,
        high: c.high,
        low: c.low,
        close: c.close,
      };
    });
    candleSeries.setData(candles);
    vwap.setData(
      (data.candles || [])
        .filter(function (c) { return c.vwap != null; })
        .map(function (c) { return { time: toUnix(c.time), value: c.vwap }; })
    );
    ema.setData(
      (data.candles || [])
        .filter(function (c) { return c.ema21 != null; })
        .map(function (c) { return { time: toUnix(c.time), value: c.ema21 }; })
    );

    var levels = data.levels || {};
    ["h3", "h4", "h5", "l3", "l4", "l5"].forEach(function (k) {
      if (levels[k] == null) return;
      candleSeries.createPriceLine({
        price: Number(levels[k]),
        color: k.charAt(0) === "h" ? "rgba(224,107,107,0.55)" : "rgba(61,186,122,0.55)",
        lineWidth: 1,
        lineStyle: 2,
        axisLabelVisible: true,
        title: k.toUpperCase(),
      });
    });

    var shade = data.shade || {};
    if (shade.entry_price != null) {
      candleSeries.createPriceLine({
        price: Number(shade.entry_price),
        color: "#4fd48c",
        lineWidth: 2,
        title: "Entry",
      });
      if (shade.stop != null) {
        candleSeries.createPriceLine({
          price: Number(shade.stop),
          color: "#e06b6b",
          lineWidth: 1,
          title: "SL",
        });
      }
      if (shade.target != null) {
        candleSeries.createPriceLine({
          price: Number(shade.target),
          color: "#3dba7a",
          lineWidth: 1,
          title: "TP",
        });
      }
    }
    chart.timeScale().fitContent();
  }

  function bind() {
    detectAdmin();
    var refreshBtn = document.getElementById("ceRefreshBtn");
    if (refreshBtn) refreshBtn.addEventListener("click", refresh);
    var filter = document.getElementById("ceFilter");
    if (filter) {
      filter.addEventListener("change", function () {
        state.filter = filter.value;
        if (state.summary) renderCards(state.summary.cards || []);
      });
    }
    var masterBtn = document.getElementById("ceMasterBtn");
    if (masterBtn) masterBtn.addEventListener("click", openMaster);
    var masterClose = document.getElementById("ceMasterClose");
    if (masterClose) masterClose.addEventListener("click", closeMaster);
    var masterSave = document.getElementById("ceMasterSave");
    if (masterSave) masterSave.addEventListener("click", saveSetup);
    var masterChanges = document.getElementById("ceMasterSaveChanges");
    if (masterChanges) masterChanges.addEventListener("click", saveChanges);
    var chartClose = document.getElementById("ceChartClose");
    if (chartClose) chartClose.addEventListener("click", closeChart);
    var enable = document.getElementById("ceEnableToggle");
    if (enable) {
      enable.addEventListener("change", function () {
        if (!state.isAdmin) return;
        var turningOn = !!enable.checked;
        api("/api/camarilla-edge/config/enable", {
          method: "POST",
          body: JSON.stringify({ enabled: turningOn }),
        })
          .then(function () {
            // Backend queues a scan on enable; refresh twice so Active/Pending appear.
            return refresh().then(function () {
              if (turningOn) {
                setTimeout(refresh, 2500);
              }
            });
          })
          .catch(function (e) {
            alert(e.message || String(e));
            refresh();
          });
      });
    }
    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") {
        closeMaster();
        closeChart();
      }
    });
    refresh();
    setInterval(refresh, 30000);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bind);
  } else {
    bind();
  }
})();
