/* TWCTO KAIROS — The Opening Momentum Strategy */
(function () {
  "use strict";

  var CHART_ENGINE_SRC = "security-chart/security-chart-engine.js?v=20";
  var _chartEnginePromise = null;

  var state = {
    payload: null,
    selectedFile: null,
    uploading: false,
    pollTimer: null,
  };

  function apiBase() {
    if (typeof trademanthanApiBase === "function") return trademanthanApiBase();
    var h = window.location.hostname;
    if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
    return window.location.origin;
  }

  function token() {
    return localStorage.getItem("trademanthan_token") || "";
  }

  function authHeaders(isJson) {
    var h = { Authorization: "Bearer " + token() };
    if (isJson) h["Content-Type"] = "application/json";
    return h;
  }

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function num(v, maxDigits) {
    if (v === null || v === undefined || v === "") return "—";
    var n = Number(v);
    if (!isFinite(n)) return "—";
    return n.toLocaleString("en-IN", {
      maximumFractionDigits: maxDigits == null ? 2 : maxDigits,
    });
  }

  function intNum(v) {
    if (v === null || v === undefined || v === "") return "—";
    var n = Number(v);
    if (!isFinite(n)) return "—";
    return Math.round(n).toLocaleString("en-IN");
  }

  function formatIstTime(iso) {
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

  async function apiJson(path, opts) {
    var o = Object.assign({ cache: "no-store" }, opts || {});
    var res = await fetch(apiBase() + path, o);
    var data = null;
    try {
      data = await res.json();
    } catch (e) {
      data = null;
    }
    if (!res.ok) {
      var detail = (data && (data.detail || data.error)) || res.statusText || "Request failed";
      throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    }
    return data;
  }

  function setBanner(msg, isError) {
    var el = document.getElementById("krBanner");
    if (!el) return;
    if (!msg) {
      el.hidden = true;
      el.textContent = "";
      el.classList.remove("is-error");
      return;
    }
    el.hidden = false;
    el.textContent = msg;
    el.classList.toggle("is-error", !!isError);
  }

  function ensureChartEngine() {
    if (window.SecurityChartEngine) return Promise.resolve(window.SecurityChartEngine);
    if (_chartEnginePromise) return _chartEnginePromise;
    _chartEnginePromise = new Promise(function (resolve, reject) {
      var existing = document.querySelector('script[data-uscm-engine="1"]');
      if (existing) {
        existing.addEventListener("load", function () {
          if (window.SecurityChartEngine) resolve(window.SecurityChartEngine);
          else reject(new Error("Chart module unavailable"));
        });
        existing.addEventListener("error", function () {
          reject(new Error("Failed to load chart module"));
        });
        return;
      }
      var s = document.createElement("script");
      s.src = CHART_ENGINE_SRC;
      s.async = true;
      s.setAttribute("data-uscm-engine", "1");
      s.onload = function () {
        if (window.SecurityChartEngine) resolve(window.SecurityChartEngine);
        else reject(new Error("Chart module unavailable"));
      };
      s.onerror = function () {
        reject(new Error("Failed to load chart module"));
      };
      document.head.appendChild(s);
    });
    return _chartEnginePromise;
  }

  function openSymbolChart(row) {
    if (!row || !row.symbol) return;
    var ik = String(row.instrument_key || "").trim();
    if (!ik) {
      window.alert("No Upstox instrument key resolved for " + row.symbol);
      return;
    }
    var direction = row.bias === "BEARISH" ? "SHORT" : "LONG";
    var lines = [];
    if (row.first_1m_high != null && row.bias === "BULLISH") {
      lines.push({ price: Number(row.first_1m_high), title: "1m High", color: "#34d399", lineWidth: 2 });
    }
    if (row.first_1m_low != null && row.bias === "BEARISH") {
      lines.push({ price: Number(row.first_1m_low), title: "1m Low", color: "#f43f5e", lineWidth: 2 });
    }
    ensureChartEngine()
      .then(function (eng) {
        if (!eng || typeof eng.openSecurityChart !== "function") {
          throw new Error("Chart module unavailable");
        }
        return eng.openSecurityChart({
          symbol: String(row.symbol).toUpperCase(),
          instrumentType: "EQ",
          instrumentKey: ik,
          displaySymbol: String(row.symbol).toUpperCase(),
          exchange: "NSE",
          timeframe: "1m",
          direction: direction,
          skipSavedPrefs: true,
          vwapEnabled: true,
          volumeEnabled: true,
          priceLines: lines,
          metadata: { algo: "kairos" },
        });
      })
      .catch(function (err) {
        if (window.console && window.console.warn) window.console.warn("Kairos chart:", err);
      });
  }

  function sectorBadgeHtml(row) {
    var b = String((row && row.sector_badge) || "").trim().toUpperCase();
    if (!b) return "";
    var cls = b.charAt(0) === "S" ? "is-strong" : b.charAt(0) === "W" ? "is-weak" : "";
    if (!cls) return "";
    var title = (row.sector_label || (cls === "is-strong" ? "Top Gainer Sector" : "Top Loser Sector")) + " (" + b + ")";
    return '<span class="kr-sector-badge ' + cls + '" title="' + esc(title) + '">' + esc(b) + "</span>";
  }

  function stageBadgeHtml(row) {
    var stage = String((row && row.signal_stage) || "WATCHING").toUpperCase();
    if (stage === "READY_BUY") {
      return '<span class="kr-stage ready-buy">READY BUY</span>';
    }
    if (stage === "READY_SELL") {
      return '<span class="kr-stage ready-sell">READY SELL</span>';
    }
    if (stage === "ARMED") {
      return '<span class="kr-stage armed">ARMED</span>';
    }
    return '<span class="kr-stage watching">WATCHING</span>';
  }

  function renderSideTable(tbodyId, rows, emptyMsg) {
    var tbody = document.getElementById(tbodyId);
    if (!tbody) return;
    if (!rows || !rows.length) {
      tbody.innerHTML = '<tr class="kr-empty-row"><td colspan="9">' + esc(emptyMsg) + "</td></tr>";
      return;
    }
    tbody.innerHTML = rows
      .map(function (r, idx) {
        var pct = Number(r.pct_change || 0);
        var pctCls = pct > 0 ? "pos" : pct < 0 ? "neg" : "";
        var ratioText = r.qty_ratio_infinite ? "&infin;" : num(r.qty_ratio, 2);
        var ratioTitle = r.qty_ratio_infinite
          ? "One-sided order book (opposite side qty = 0)"
          : "QTY RATIO = " + num(r.qty_ratio, 2);
        var readyTime = r.ready_time_hhmm ? esc(r.ready_time_hhmm) : "—";
        return (
          "<tr>" +
          '<td><div class="kr-sym-cell">' +
          '<button type="button" class="kr-sym-btn" data-kr-side="' +
          esc(r.bias) +
          '" data-kr-idx="' +
          idx +
          '" title="Open 1m chart">' +
          esc(r.symbol) +
          "</button>" +
          sectorBadgeHtml(r) +
          "</div></td>" +
          '<td class="num">' + num(r.prev_close, 2) + "</td>" +
          '<td class="num">' + intNum(r.best_bid_qty) + "</td>" +
          '<td class="num">' + intNum(r.best_ask_qty) + "</td>" +
          '<td class="num ' + pctCls + '">' + (pct > 0 ? "+" : "") + num(pct, 2) + "%</td>" +
          '<td class="num kr-ratio" title="' + esc(ratioTitle) + '">' + ratioText + "</td>" +
          '<td class="num">' + num(r.ltp, 2) + "</td>" +
          "<td>" + stageBadgeHtml(r) + "</td>" +
          '<td class="num kr-ready-time">' + readyTime + "</td>" +
          "</tr>"
        );
      })
      .join("");

    tbody.querySelectorAll(".kr-sym-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var i = Number(btn.getAttribute("data-kr-idx"));
        if (isFinite(i) && rows[i]) openSymbolChart(rows[i]);
      });
    });
  }

  function renderPayload(data) {
    state.payload = data;
    var counts = (data && data.counts) || {};
    var bull = (data && data.bullish) || [];
    var bear = (data && data.bearish) || [];
    var ws = (data && data.ws) || {};
    var upload = data && data.upload;

    var setText = function (id, txt) {
      var el = document.getElementById(id);
      if (el) el.textContent = txt;
    };

    setText("krCountBull", String(counts.bullish != null ? counts.bullish : bull.length));
    setText("krCountBear", String(counts.bearish != null ? counts.bearish : bear.length));
    setText("krCountArmed", String(counts.armed || 0));
    setText("krCountReadyBuy", String(counts.ready_buy || 0));
    setText("krCountReadySell", String(counts.ready_sell || 0));
    setText("krBullBadgeCount", String(bull.length));
    setText("krBearBadgeCount", String(bear.length));
    setText("krDatePill", data && data.trade_date ? data.trade_date : "—");

    var wsPill = document.getElementById("krWsPill");
    if (wsPill) {
      var armed = ws.kairos_keys > 0 && ws.thread_alive;
      wsPill.classList.toggle("is-idle", !armed);
      if (armed) {
        wsPill.textContent =
          "WS P1 ARMED · " + ws.kairos_keys + (ws.priority_lock_active ? " (LOCK)" : "");
      } else if (ws.kairos_keys > 0) {
        wsPill.textContent = "WS P1 QUEUED · " + ws.kairos_keys;
      } else {
        wsPill.textContent = "WS P1 · Standby (09:14)";
      }
    }

    if (upload) {
      setText(
        "krUploadInfo",
        (upload.filename || "CSV") +
          " · " +
          (upload.total_rows || 0) +
          " rows · " +
          formatIstTime(upload.uploaded_at) +
          " IST"
      );
    } else {
      setText("krUploadInfo", "Not uploaded today");
    }

    renderSideTable(
      "krBullBody",
      bull,
      upload
        ? "No stocks matched Bullish criteria (%Chg > 0, Bid Qty > 1,000, Ratio > 20)."
        : "Upload pre-open CSV via Morning Setup to screen Bullish stocks."
    );
    renderSideTable(
      "krBearBody",
      bear,
      upload
        ? "No stocks matched Bearish criteria (%Chg < 0, Ask Qty > 1,000, Ratio > 20)."
        : "Upload pre-open CSV via Morning Setup to screen Bearish stocks."
    );
  }

  async function loadLive() {
    try {
      var data = await apiJson("/api/kairos/live", { headers: authHeaders(false) });
      setBanner("", false);
      renderPayload(data);
    } catch (e) {
      setBanner(e.message || "Failed to load Kairos live data", true);
    }
  }

  async function manualRefresh() {
    var btn = document.getElementById("krRefreshBtn");
    if (btn) btn.disabled = true;
    try {
      var data = await apiJson("/api/kairos/refresh", {
        method: "POST",
        headers: authHeaders(false),
      });
      setBanner("", false);
      renderPayload(data);
    } catch (e) {
      setBanner(e.message || "Refresh failed", true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  /* Morning Setup Modal */
  function openModal() {
    var modal = document.getElementById("krSetupModal");
    var err = document.getElementById("krUploadError");
    var st = document.getElementById("krUploadStatus");
    if (err) err.hidden = true;
    if (st) st.hidden = true;
    if (modal) modal.hidden = false;
  }

  function closeModal() {
    var modal = document.getElementById("krSetupModal");
    if (modal) modal.hidden = true;
  }

  function setSelectedFile(file) {
    state.selectedFile = file || null;
    var label = document.getElementById("krFileLabel");
    var btn = document.getElementById("krUploadBtn");
    var err = document.getElementById("krUploadError");
    if (err) err.hidden = true;
    if (file) {
      if (label) {
        label.textContent = file.name + " (" + Math.max(1, Math.round(file.size / 1024)) + " KB)";
      }
      if (btn) btn.disabled = false;
    } else {
      if (label) {
        label.textContent = "Required columns: SYMBOL, PREV. CLOSE, BEST BID QTY, BEST ASK QTY, %CHANGE";
      }
      if (btn) btn.disabled = true;
    }
  }

  async function submitCsvUpload(fileToUpload) {
    var file = fileToUpload || state.selectedFile;
    if (!file || state.uploading) return;
    state.uploading = true;
    var btn = document.getElementById("krUploadBtn");
    var err = document.getElementById("krUploadError");
    var st = document.getElementById("krUploadStatus");
    if (btn) btn.disabled = true;
    if (err) err.hidden = true;
    if (st) {
      st.hidden = false;
      st.textContent = "Uploading " + file.name + " and processing pre-open data…";
    }
    try {
      var fd = new FormData();
      fd.append("file", file, file.name);
      var data = await apiJson("/api/kairos/upload", {
        method: "POST",
        headers: authHeaders(false),
        body: fd,
      });
      renderPayload(data);
      var up = (data.upload_result && data.upload_result.upload) || data.upload || {};
      var wsArm = (data.upload_result && data.upload_result.ws_arm) || {};
      var msg =
        "Processed " +
        (up.total_rows || 0) +
        " symbols → " +
        (up.bullish_count || 0) +
        " Bullish, " +
        (up.bearish_count || 0) +
        " Bearish. Upstox WS priority keys armed: " +
        (wsArm.keys || 0) +
        ".";
      if (st) {
        st.hidden = false;
        st.textContent = msg;
      }
      setBanner(msg, false);
      setSelectedFile(null);
      var inp = document.getElementById("krCsvInput");
      if (inp) inp.value = "";
      setTimeout(closeModal, 900);
    } catch (e) {
      if (st) st.hidden = true;
      if (err) {
        err.hidden = false;
        err.textContent = e.message || "CSV upload failed";
      }
    } finally {
      state.uploading = false;
      if (btn) btn.disabled = !state.selectedFile;
    }
  }

  function bind() {
    var setupBtn = document.getElementById("krMorningSetupBtn");
    if (setupBtn) setupBtn.addEventListener("click", openModal);

    var closeBtn = document.getElementById("krSetupClose");
    if (closeBtn) closeBtn.addEventListener("click", closeModal);
    var cancelBtn = document.getElementById("krSetupCancel");
    if (cancelBtn) cancelBtn.addEventListener("click", closeModal);

    var modal = document.getElementById("krSetupModal");
    if (modal) {
      modal.addEventListener("click", function (ev) {
        if (ev.target === modal) closeModal();
      });
    }

    var refreshBtn = document.getElementById("krRefreshBtn");
    if (refreshBtn) refreshBtn.addEventListener("click", manualRefresh);

    var dz = document.getElementById("krDropzone");
    var inp = document.getElementById("krCsvInput");
    if (dz && inp) {
      dz.addEventListener("click", function () {
        inp.click();
      });
      dz.addEventListener("keydown", function (ev) {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          inp.click();
        }
      });
      dz.addEventListener("dragover", function (ev) {
        ev.preventDefault();
        dz.classList.add("is-dragover");
      });
      dz.addEventListener("dragleave", function () {
        dz.classList.remove("is-dragover");
      });
      dz.addEventListener("drop", function (ev) {
        ev.preventDefault();
        dz.classList.remove("is-dragover");
        var files = ev.dataTransfer && ev.dataTransfer.files;
        if (files && files[0]) {
          setSelectedFile(files[0]);
          // Start processing immediately upon drop.
          submitCsvUpload(files[0]);
        }
      });
      inp.addEventListener("change", function () {
        var f = inp.files && inp.files[0];
        if (f) {
          setSelectedFile(f);
          // Start processing immediately upon file selection.
          submitCsvUpload(f);
        }
      });
    }

    var uploadBtn = document.getElementById("krUploadBtn");
    if (uploadBtn) {
      uploadBtn.addEventListener("click", function () {
        submitCsvUpload();
      });
    }

    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") closeModal();
    });

    loadLive();
    state.pollTimer = setInterval(loadLive, 10000);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bind);
  } else {
    bind();
  }
})();
