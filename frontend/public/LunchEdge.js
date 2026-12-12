/* LunchEdge strategy dashboard */
(function () {
  "use strict";

  function token() {
    return localStorage.getItem("trademanthan_token") || "";
  }

  function headers(json) {
    var h = { Authorization: "Bearer " + token() };
    if (json) h["Content-Type"] = "application/json";
    return h;
  }

  async function api(path, opts) {
    var res = await fetch(path, opts || {});
    var data = null;
    try {
      data = await res.json();
    } catch (e) {
      data = null;
    }
    if (!res.ok) {
      var msg = (data && (data.detail || data.error)) || res.statusText || "Request failed";
      throw new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
    }
    return data;
  }

  function setStatus(msg, isErr) {
    var el = document.getElementById("leStatus");
    if (!el) return;
    el.textContent = msg || "";
    el.classList.toggle("err", !!isErr);
  }

  function fillConfig(cfg) {
    if (!cfg) return;
    var map = {
      cfg_intraday_rr: "intraday_rr",
      cfg_btst_rr: "btst_rr",
      cfg_btst_entry_start: "btst_entry_start",
      cfg_btst_entry_end: "btst_entry_end",
      cfg_btst_mandatory_exit: "btst_mandatory_exit",
      cfg_intraday_square_off: "intraday_square_off",
      cfg_brokerage_pct: "brokerage_pct",
      cfg_slippage_pct: "slippage_pct",
      cfg_other_charges_pct: "other_charges_pct",
      cfg_data_provider: "data_provider",
    };
    Object.keys(map).forEach(function (id) {
      var el = document.getElementById(id);
      if (!el) return;
      var v = cfg[map[id]];
      if (v == null) return;
      if (id.indexOf("_rr") >= 0) el.value = String(v);
      else if (el.type === "time" && String(v).length === 5) el.value = v;
      else el.value = v;
    });
  }

  function readConfig() {
    function val(id) {
      var el = document.getElementById(id);
      return el ? el.value : null;
    }
    return {
      intraday_rr: parseFloat(val("cfg_intraday_rr")),
      btst_rr: parseFloat(val("cfg_btst_rr")),
      btst_entry_start: val("cfg_btst_entry_start"),
      btst_entry_end: val("cfg_btst_entry_end"),
      btst_mandatory_exit: val("cfg_btst_mandatory_exit"),
      intraday_square_off: val("cfg_intraday_square_off"),
      brokerage_pct: parseFloat(val("cfg_brokerage_pct")),
      slippage_pct: parseFloat(val("cfg_slippage_pct")),
      other_charges_pct: parseFloat(val("cfg_other_charges_pct")),
      data_provider: val("cfg_data_provider"),
    };
  }

  function fillUniverse(uni) {
    if (!uni) return;
    document.getElementById("uniBull").textContent = uni.bull_records ?? "—";
    document.getElementById("uniBear").textContent = uni.bear_records ?? "—";
    document.getElementById("uniSym").textContent = uni.unique_symbols ?? "—";
    document.getElementById("uniDates").textContent = uni.unique_trading_dates ?? "—";
    document.getElementById("uniStatus").textContent = uni.import_status ?? "—";
  }

  var pollTimer = null;

  function showProgress(pct) {
    var wrap = document.getElementById("leProgress");
    var bar = document.getElementById("leProgressBar");
    if (!wrap || !bar) return;
    wrap.hidden = false;
    bar.style.width = Math.max(0, Math.min(100, pct || 0)) + "%";
  }

  async function pollRun(runId) {
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(async function () {
      try {
        var st = await api("/api/lunchedge/backtest/status?run_id=" + encodeURIComponent(runId), {
          headers: headers(),
        });
        var pct = Number(st.progress || 0);
        showProgress(pct);
        setStatus((st.message || st.status || "") + " (" + pct + "%)");
        if (st.status === "completed" || st.status === "failed") {
          clearInterval(pollTimer);
          pollTimer = null;
          if (st.status === "completed") {
            window.location.href = "LunchEdgeBT.html?run_id=" + encodeURIComponent(runId);
          } else {
            setStatus(st.error || "Backtest failed", true);
          }
        }
      } catch (e) {
        setStatus(e.message || String(e), true);
      }
    }, 1500);
  }

  async function load() {
    setStatus("Loading…");
    try {
      var data = await api("/api/lunchedge/overview", { headers: headers() });
      fillConfig(data.config);
      fillUniverse(data.universe);
      setStatus("");
      if (data.latest_run && (data.latest_run.status === "running" || data.latest_run.status === "pending")) {
        showProgress(Number(data.latest_run.progress || 0));
        setStatus(data.latest_run.message || "Backtest in progress…");
        pollRun(data.latest_run.run_id);
      }
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  }

  document.getElementById("leRefreshBtn").addEventListener("click", load);

  document.getElementById("leSaveCfg").addEventListener("click", async function () {
    try {
      setStatus("Saving configuration…");
      var cfg = await api("/api/lunchedge/config", {
        method: "PUT",
        headers: headers(true),
        body: JSON.stringify(readConfig()),
      });
      fillConfig(cfg);
      setStatus("Configuration saved.");
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  });

  document.getElementById("leImportPdf").addEventListener("click", async function () {
    try {
      setStatus("Importing default PDF…");
      var rep = await api("/api/lunchedge/universe/import-default", {
        method: "POST",
        headers: headers(),
      });
      fillUniverse({
        bull_records: rep.bull_records,
        bear_records: rep.bear_records,
        unique_symbols: rep.unique_symbols,
        unique_trading_dates: rep.unique_dates,
        import_status: "ready",
      });
      setStatus(
        "Imported " +
          (rep.valid_records || 0) +
          " records (BULL " +
          (rep.bull_records || 0) +
          " / BEAR " +
          (rep.bear_records || 0) +
          ")."
      );
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  });

  document.getElementById("leRunBtn").addEventListener("click", async function () {
    try {
      setStatus("Starting backtest…");
      showProgress(1);
      var out = await api("/api/lunchedge/backtest/run", {
        method: "POST",
        headers: headers(true),
        body: JSON.stringify({ config: readConfig() }),
      });
      var runId = out.run_id;
      try {
        sessionStorage.setItem("lunchedge_run_id", runId);
      } catch (e) {}
      setStatus("Backtest queued: " + runId);
      pollRun(runId);
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  });

  load();
})();
