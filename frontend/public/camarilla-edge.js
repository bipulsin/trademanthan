/* TWCTO Camarilla Edge dashboard */
(function () {
  "use strict";

  var state = {
    summary: null,
    master: null,
    filter: "all",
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

  /** Format ISO / DB timestamps as HH:MM in Asia/Kolkata (never raw UTC slice). */
  function formatIstHm(iso) {
    if (!iso) return "—";
    var d = new Date(iso);
    if (isNaN(d.getTime())) return "—";
    return d.toLocaleTimeString("en-GB", {
      timeZone: "Asia/Kolkata",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    });
  }

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  var OPENALGO_MODAL_SRC = "./openalgo-chart/openalgo-chart-modal.js?v=6";
  var _openAlgoModalPromise = null;

  function loadOpenAlgoChartModal() {
    if (_openAlgoModalPromise) return _openAlgoModalPromise;
    _openAlgoModalPromise = import(OPENALGO_MODAL_SRC).catch(function (err) {
      _openAlgoModalPromise = null;
      throw err;
    });
    return _openAlgoModalPromise;
  }

  function buildPriceLines(card, levelsOverride) {
    var lines = [];
    var lv = levelsOverride || (card && card.levels) || null;
    if (lv && typeof lv === "object") {
      var camDefs = [
        { keys: ["h5", "r5"], badge: "R5", color: "#ef4444", lineWidth: 1.5, lineStyle: "dashed" },
        { keys: ["h4", "r4"], badge: "R4", color: "#f97316", lineWidth: 1.5, lineStyle: "solid" },
        { keys: ["h3", "r3"], badge: "R3", color: "#fbbf24", lineWidth: 1.5, lineStyle: "dashed" },
        { keys: ["l3", "s3"], badge: "S3", color: "#34d399", lineWidth: 1.5, lineStyle: "dashed" },
        { keys: ["l4", "s4"], badge: "S4", color: "#22c55e", lineWidth: 1.5, lineStyle: "solid" },
        { keys: ["l5", "s5"], badge: "S5", color: "#10b981", lineWidth: 1.5, lineStyle: "dashed" },
      ];
      for (var i = 0; i < camDefs.length; i++) {
        var def = camDefs[i];
        var raw = lv[def.keys[0]] != null ? lv[def.keys[0]] : lv[def.keys[1]];
        var price = Number(raw);
        if (raw != null && raw !== "" && isFinite(price) && price > 0) {
          lines.push({
            id: "ce_cam_" + def.badge.toLowerCase(),
            price: price,
            badge: def.badge,
            color: def.color,
            lineWidth: def.lineWidth,
            lineStyle: def.lineStyle,
          });
        }
      }
    }

    var trade = card && card.trade;
    if (trade && typeof trade === "object") {
      if (trade.entry_price != null && isFinite(Number(trade.entry_price))) {
        lines.push({ id: "ce_entry", price: Number(trade.entry_price), badge: "ENTRY", color: "#3dba7a", lineWidth: 2, lineStyle: "solid" });
      }
      if (trade.stop != null && isFinite(Number(trade.stop))) {
        lines.push({ id: "ce_sl", price: Number(trade.stop), badge: "SL", color: "#e06b6b", lineWidth: 2, lineStyle: "solid" });
      }
      if (trade.target != null && isFinite(Number(trade.target))) {
        lines.push({ id: "ce_tp", price: Number(trade.target), badge: "TP", color: "#d4a017", lineWidth: 1.5, lineStyle: "dashed" });
      }
    }
    return lines;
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
          "</div>" +
          "<div class='ce-trade-line'><strong class='ce-entry-time'>Entry " +
          esc(formatIstHm(trade.entry_time)) +
          "</strong></div>" +
          "<div class='ce-trade-line'>SL " +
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
        esc(formatIstHm(card.last_bar_time)) +
        " · VWAP " +
        num(card.vwap) +
        " · EMA21 " +
        num(card.ema21) +
        "</div>" +
        tradeHtml;
      el.addEventListener("click", function () {
        openChart(card);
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

  async function openChart(card) {
    if (!card || !card.symbol) return;
    var ik = String(card.future_instrument_key || "").trim();
    if (!ik) {
      window.alert("No futures instrument key for chart");
      return;
    }
    var sym = String(card.symbol || "").toUpperCase();
    var levels = card.levels || null;
    var hasLevels =
      levels &&
      (levels.h3 != null || levels.r3 != null || levels.h4 != null || levels.l3 != null);

    try {
      var results = await Promise.all([
        loadOpenAlgoChartModal(),
        hasLevels
          ? Promise.resolve(levels)
          : api("/api/camarilla-edge/levels/" + encodeURIComponent(sym))
              .then(function (r) {
                return (r && r.levels) || r || null;
              })
              .catch(function () {
                return null;
              }),
      ]);
      var mod = results[0];
      var resolvedLevels = results[1];
      if (!mod || typeof mod.openOpenAlgoChart !== "function") {
        throw new Error("OpenAlgo Chart module unavailable");
      }
      await mod.openOpenAlgoChart({
        symbol: sym,
        exchange: "NSE",
        instrumentType: "FUT",
        instrumentKey: ik,
        displaySymbol: card.future_symbol || (sym + " FUT"),
        lotSize: card.lot_size || 1,
        timeframe: "5m",
        persistKey: false,
        defaultIndicators: [
          {
            id: "vwap",
            instanceId: "ce_vwap",
            params: {
              anchor: "session",
              source: "hlc3",
              showBand1: false,
              showBand2: false,
              showBand3: false,
              color: "#a855f7",
            },
          },
          {
            id: "ema",
            instanceId: "ce_ema_9",
            params: {
              length: 9,
              source: "close",
              color: "#38bdf8",
            },
          },
          {
            id: "ema",
            instanceId: "ce_ema_21",
            params: {
              length: 21,
              source: "close",
              color: "#f59e0b",
            },
          },
        ],
        priceLines: buildPriceLines(card, resolvedLevels),
      });
    } catch (err) {
      if (window.console && window.console.warn) window.console.warn("Camarilla Edge chart:", err);
      window.alert((err && err.message) || "Failed to open chart");
    }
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
