/* LunchEdge backtest analytics */
(function () {
  "use strict";

  var state = {
    runId: null,
    page: 1,
    pageSize: 50,
    sortBy: "trade_date",
    sortDir: "desc",
    charts: {},
    tradeChart: null,
  };

  function token() {
    return localStorage.getItem("trademanthan_token") || "";
  }

  function headers() {
    return { Authorization: "Bearer " + token() };
  }

  async function api(path) {
    var res = await fetch(path, { headers: headers() });
    var data = await res.json().catch(function () {
      return null;
    });
    if (!res.ok) {
      var msg = (data && (data.detail || data.error)) || res.statusText;
      throw new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
    }
    return data;
  }

  function qs() {
    var p = new URLSearchParams(window.location.search);
    // Prefer explicit URL only. Stale sessionStorage often points at a failed 0-trade run.
    return p.get("run_id") || "";
  }

  function fmt(n, d) {
    if (n == null || n === "") return "—";
    var x = Number(n);
    if (isNaN(x)) return String(n);
    return x.toLocaleString(undefined, {
      minimumFractionDigits: d == null ? 0 : d,
      maximumFractionDigits: d == null ? 2 : d,
    });
  }

  function setStatus(msg, isErr) {
    var el = document.getElementById("leStatus");
    el.textContent = msg || "";
    el.classList.toggle("err", !!isErr);
  }

  function metric(label, val) {
    return (
      '<div class="le-metric"><span class="le-metric-label">' +
      label +
      '</span><span class="le-metric-val">' +
      val +
      "</span></div>"
    );
  }

  function renderKpis(m) {
    if (!m) return;
    var el = document.getElementById("leKpis");
    var pf =
      m.profit_factor_infinite ? "∞" : m.profit_factor == null ? "—" : fmt(m.profit_factor, 2);
    el.innerHTML = [
      metric("Total Trades", fmt(m.total_trades, 0)),
      metric("Winning", fmt(m.winning_trades, 0)),
      metric("Losing", fmt(m.losing_trades, 0)),
      metric("Win Rate %", fmt(m.win_rate, 2)),
      metric("Profit Factor", pf),
      metric("Gross Profit", fmt(m.total_gross_profit, 2)),
      metric("Gross Loss", fmt(m.total_gross_loss, 2)),
      metric("Net P&L", fmt(m.net_pnl, 2)),
      metric("Avg Profit", fmt(m.avg_profit_per_trade, 2)),
      metric("Avg Loss", fmt(m.avg_loss_per_trade, 2)),
      metric("Max Drawdown", fmt(m.max_drawdown, 2)),
      metric("Avg RR", fmt(m.avg_risk_reward, 2)),
      metric("Max Consec Wins", fmt(m.max_consecutive_wins, 0)),
      metric("Max Consec Losses", fmt(m.max_consecutive_losses, 0)),
      metric("Intraday", fmt(m.intraday_trades, 0)),
      metric("BTST", fmt(m.btst_trades, 0)),
      metric("Bullish", fmt(m.bullish_trades, 0)),
      metric("Bearish", fmt(m.bearish_trades, 0)),
    ].join("");
  }

  function renderSetups(s) {
    var el = document.getElementById("leSetups");
    s = s || {};
    el.innerHTML = [
      metric("Universe / setups", fmt(s.total_setups || s.universe_records, 0)),
      metric("Executed trades", fmt(s.executed_trades || s.executed, 0)),
      metric("No breakout", fmt(s.no_breakout, 0)),
      metric("Setup expired", fmt(s.setup_expired, 0)),
      metric("Missing price data", fmt(s.missing_market_data, 0)),
      metric("Missing lot size", fmt(s.missing_lot_size, 0)),
    ].join("");
  }

  function destroyChart(key) {
    if (state.charts[key]) {
      state.charts[key].destroy();
      delete state.charts[key];
    }
  }

  function lineChart(key, canvasId, labels, data, color) {
    destroyChart(key);
    var ctx = document.getElementById(canvasId);
    if (!ctx || typeof Chart === "undefined") return;
    state.charts[key] = new Chart(ctx, {
      type: "line",
      data: {
        labels: labels,
        datasets: [
          {
            data: data,
            borderColor: color || "#f59e0b",
            backgroundColor: "rgba(245,158,11,0.12)",
            fill: true,
            tension: 0.2,
            pointRadius: 0,
          },
        ],
      },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: "#8fa398", maxTicksLimit: 8 }, grid: { color: "rgba(255,255,255,0.04)" } },
          y: { ticks: { color: "#8fa398" }, grid: { color: "rgba(255,255,255,0.06)" } },
        },
      },
    });
  }

  function barChart(key, canvasId, labels, data, colors) {
    destroyChart(key);
    var ctx = document.getElementById(canvasId);
    if (!ctx || typeof Chart === "undefined") return;
    state.charts[key] = new Chart(ctx, {
      type: "bar",
      data: {
        labels: labels,
        datasets: [
          {
            data: data,
            backgroundColor: colors || data.map(function (v) {
              return v >= 0 ? "rgba(61,186,122,0.7)" : "rgba(224,107,107,0.7)";
            }),
          },
        ],
      },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: "#8fa398" }, grid: { display: false } },
          y: { ticks: { color: "#8fa398" }, grid: { color: "rgba(255,255,255,0.06)" } },
        },
      },
    });
  }

  function renderCharts(m) {
    var c = (m && m.charts) || {};
    var eq = c.equity_curve || [];
    lineChart(
      "eq",
      "chEquity",
      eq.map(function (p) {
        return p.date;
      }),
      eq.map(function (p) {
        return p.cumulative_net_pnl;
      }),
      "#3dba7a"
    );
    var mon = c.monthly_pnl || [];
    barChart(
      "mon",
      "chMonthly",
      mon.map(function (p) {
        return p.month;
      }),
      mon.map(function (p) {
        return p.net_pnl;
      })
    );
    var dir = c.bullish_vs_bearish || [];
    barChart(
      "dir",
      "chDir",
      dir.map(function (p) {
        return p.label;
      }),
      dir.map(function (p) {
        return p.net_pnl;
      }),
      ["rgba(61,186,122,0.75)", "rgba(224,107,107,0.75)"]
    );
    var typ = c.intraday_vs_btst || [];
    barChart(
      "typ",
      "chType",
      typ.map(function (p) {
        return p.label;
      }),
      typ.map(function (p) {
        return p.net_pnl;
      }),
      ["rgba(245,158,11,0.75)", "rgba(56,189,248,0.75)"]
    );
    var wr = c.monthly_win_rate || [];
    lineChart(
      "wr",
      "chWin",
      wr.map(function (p) {
        return p.month;
      }),
      wr.map(function (p) {
        return p.win_rate;
      }),
      "#38bdf8"
    );
    var dd = c.drawdown || [];
    lineChart(
      "dd",
      "chDd",
      dd.map(function (p) {
        return p.date;
      }),
      dd.map(function (p) {
        return p.drawdown;
      }),
      "#e06b6b"
    );
  }

  function renderTable(trades) {
    var body = document.getElementById("leTbody");
    var items = (trades && trades.items) || [];
    body.innerHTML = items
      .map(function (t) {
        var cls = Number(t.net_pnl) > 0 ? "win" : Number(t.net_pnl) < 0 ? "loss" : "";
        return (
          '<tr class="' +
          cls +
          '" data-id="' +
          t.id +
          '">' +
          "<td>" +
          (t.trade_date || "—") +
          "</td>" +
          "<td>" +
          (t.symbol || "—") +
          "</td>" +
          "<td>" +
          (t.direction || "—") +
          "</td>" +
          "<td>" +
          (t.trade_type || "—") +
          "</td>" +
          "<td>" +
          fmt(t.reference_high, 2) +
          "</td>" +
          "<td>" +
          fmt(t.reference_low, 2) +
          "</td>" +
          "<td>" +
          (t.entry_date || "") +
          " " +
          (t.entry_time || "") +
          "</td>" +
          "<td>" +
          fmt(t.entry_price, 2) +
          "</td>" +
          "<td>" +
          fmt(t.stop_loss, 2) +
          "</td>" +
          "<td>" +
          fmt(t.target, 2) +
          "</td>" +
          "<td>" +
          fmt(t.quantity, 0) +
          "</td>" +
          "<td>" +
          (t.exit_date || "") +
          " " +
          (t.exit_time || "") +
          "</td>" +
          "<td>" +
          fmt(t.exit_price, 2) +
          "</td>" +
          "<td>" +
          (t.exit_reason || "—") +
          "</td>" +
          "<td>" +
          fmt(t.gross_pnl, 2) +
          "</td>" +
          "<td>" +
          fmt(t.charges, 2) +
          "</td>" +
          "<td>" +
          fmt(t.net_pnl, 2) +
          "</td>" +
          "<td>" +
          fmt(t.net_return_pct, 2) +
          "</td>" +
          "</tr>"
        );
      })
      .join("");

    var total = (trades && trades.total) || 0;
    var page = (trades && trades.page) || state.page;
    var pages = Math.max(1, Math.ceil(total / state.pageSize));
    document.getElementById("lePageInfo").textContent =
      "Page " + page + " / " + pages + " · " + total + " trades";
  }

  function filterParams() {
    var p = new URLSearchParams();
    if (state.runId) p.set("run_id", state.runId);
    var dir = document.getElementById("fDirection").value;
    var sym = document.getElementById("fSymbol").value;
    var typ = document.getElementById("fType").value;
    var out = document.getElementById("fOutcome").value;
    var month = document.getElementById("fMonth").value;
    var year = document.getElementById("fYear").value;
    var start = document.getElementById("fStart").value;
    var end = document.getElementById("fEnd").value;
    if (dir && dir !== "ALL") p.set("direction", dir);
    if (sym && sym !== "ALL") p.set("symbol", sym);
    if (typ && typ !== "ALL") p.set("trade_type", typ);
    if (out) p.set("outcome", out);
    if (month) p.set("month", month);
    if (year) p.set("year", year);
    if (start) p.set("start", start);
    if (end) p.set("end", end);
    p.set("page", String(state.page));
    p.set("page_size", String(state.pageSize));
    p.set("sort_by", state.sortBy);
    p.set("sort_dir", state.sortDir);
    return p.toString();
  }

  function fillSymbols(symbols) {
    var sel = document.getElementById("fSymbol");
    var cur = sel.value || "ALL";
    sel.innerHTML =
      '<option value="ALL">All</option>' +
      (symbols || [])
        .map(function (s) {
          return '<option value="' + s + '">' + s + "</option>";
        })
        .join("");
    sel.value = cur;
  }

  async function load() {
    try {
      setStatus("Loading analytics…");
      var latest = await api("/api/lunchedge/backtest/status");
      var urlRun = qs();
      // Always prefer the latest completed run unless URL explicitly asks for another.
      if (urlRun) {
        state.runId = urlRun;
      } else if (latest && latest.run_id) {
        state.runId = latest.run_id;
        try {
          sessionStorage.setItem("lunchedge_run_id", latest.run_id);
        } catch (e) {}
      } else {
        state.runId = sessionStorage.getItem("lunchedge_run_id") || "";
      }
      if (!state.runId) {
        setStatus("No backtest run found. Start one from LunchEdge.", true);
        return;
      }
      var data = await api("/api/lunchedge/analytics?" + filterParams());
      if (data.error) {
        setStatus(data.error, true);
        return;
      }
      // If this run has 0 trades but a newer completed run exists, switch automatically
      // (covers stale ?run_id= / sessionStorage pointing at a failed MISSING_LOT run).
      var m0 = data.metrics || {};
      var nTrades = Number(m0.total_trades || 0);
      if (
        nTrades === 0 &&
        latest &&
        latest.run_id &&
        latest.run_id !== state.runId &&
        latest.status === "completed"
      ) {
        state.runId = latest.run_id;
        try {
          sessionStorage.setItem("lunchedge_run_id", latest.run_id);
          if (window.history && window.history.replaceState) {
            window.history.replaceState({}, "", "LunchEdgeBT.html?run_id=" + encodeURIComponent(latest.run_id));
          }
        } catch (e) {}
        data = await api("/api/lunchedge/analytics?" + filterParams());
        m0 = data.metrics || {};
        nTrades = Number(m0.total_trades || 0);
      }
      if (data.run && data.run.status && data.run.status !== "completed") {
        setStatus("Run " + data.run.run_id + ": " + data.run.status + " — " + (data.run.message || ""));
        if (data.run.status === "running" || data.run.status === "pending") {
          setTimeout(load, 2000);
        }
      } else {
        var s0 = data.setups || (m0 && m0.setups) || {};
        var missingLot = Number(s0.missing_lot_size || 0);
        var missingPx = Number(s0.missing_market_data || 0);
        if (nTrades === 0) {
          var why = [];
          if (missingLot) why.push(missingLot + " missing lot size");
          if (missingPx) why.push(missingPx + " missing market data");
          if (s0.setup_expired) why.push(s0.setup_expired + " expired");
          if (s0.no_breakout) why.push(s0.no_breakout + " no breakout");
          setStatus(
            "Run " +
              (data.run && data.run.run_id) +
              " completed with 0 trades" +
              (why.length ? " (" + why.join(", ") + ")" : "") +
              ". Open LunchEdge and click Run Backtest.",
            true
          );
        } else {
          setStatus(
            "Run " +
              (data.run && data.run.run_id) +
              " · completed · " +
              nTrades +
              " trades · Net P&L " +
              fmt(m0.net_pnl, 2)
          );
        }
      }
      renderKpis(data.metrics);
      renderSetups(data.setups || (data.metrics && data.metrics.setups));
      try {
        renderCharts(data.metrics);
      } catch (chartErr) {
        if (window.console && console.warn) console.warn("LunchEdge charts", chartErr);
      }
      fillSymbols(data.symbols);
      renderTable(data.trades);
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  }

  async function openTrade(id) {
    try {
      var data = await api("/api/lunchedge/trades/" + encodeURIComponent(state.runId) + "/" + id);
      var t = data.trade || {};
      document.getElementById("leModalTitle").textContent =
        (t.symbol || "") + " · " + (t.trade_date || "");
      var grid = document.getElementById("leModalGrid");
      var fields = [
        ["Direction", t.direction],
        ["Type", t.trade_type],
        ["Ref High", fmt(t.reference_high, 2)],
        ["Ref Low", fmt(t.reference_low, 2)],
        ["Entry", (t.entry_date || "") + " " + (t.entry_time || "")],
        ["Entry price", fmt(t.entry_price, 2)],
        ["Stop loss", fmt(t.stop_loss, 2)],
        ["Target", fmt(t.target, 2)],
        ["Exit", (t.exit_date || "") + " " + (t.exit_time || "")],
        ["Exit price", fmt(t.exit_price, 2)],
        ["Qty", fmt(t.quantity, 0)],
        ["Gross P&L", fmt(t.gross_pnl, 2)],
        ["Charges", fmt(t.charges, 2)],
        ["Net P&L", fmt(t.net_pnl, 2)],
        ["Exit reason", t.exit_reason],
        ["Data quality", t.data_quality_status],
      ];
      grid.innerHTML = fields
        .map(function (f) {
          return metric(f[0], f[1] == null ? "—" : f[1]);
        })
        .join("");

      document.getElementById("leModal").hidden = false;

      if (state.tradeChart) {
        state.tradeChart.destroy();
        state.tradeChart = null;
      }
      var bars = t.bars || [];
      if (bars.length && typeof Chart !== "undefined") {
        var closes = bars.map(function (b) {
          return b.c;
        });
        var labels = bars.map(function (b) {
          return String(b.t).slice(11, 16);
        });
        state.tradeChart = new Chart(document.getElementById("leTradeChart"), {
          type: "line",
          data: {
            labels: labels,
            datasets: [
              {
                label: "Close",
                data: closes,
                borderColor: "#f59e0b",
                pointRadius: 0,
                tension: 0.1,
              },
              {
                label: "Ref High",
                data: closes.map(function () {
                  return t.reference_high;
                }),
                borderColor: "#3dba7a",
                borderDash: [4, 4],
                pointRadius: 0,
              },
              {
                label: "Ref Low",
                data: closes.map(function () {
                  return t.reference_low;
                }),
                borderColor: "#e06b6b",
                borderDash: [4, 4],
                pointRadius: 0,
              },
              {
                label: "SL",
                data: closes.map(function () {
                  return t.stop_loss;
                }),
                borderColor: "#e06b6b",
                pointRadius: 0,
              },
              {
                label: "Target",
                data: closes.map(function () {
                  return t.target;
                }),
                borderColor: "#38bdf8",
                pointRadius: 0,
              },
            ],
          },
          options: {
            responsive: true,
            plugins: { legend: { labels: { color: "#8fa398", boxWidth: 10 } } },
            scales: {
              x: { ticks: { color: "#8fa398", maxTicksLimit: 10 }, grid: { display: false } },
              y: { ticks: { color: "#8fa398" }, grid: { color: "rgba(255,255,255,0.06)" } },
            },
          },
        });
      }
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  }

  state.runId = qs();

  ["fDirection", "fSymbol", "fMonth", "fYear", "fType", "fOutcome", "fStart", "fEnd"].forEach(
    function (id) {
      document.getElementById(id).addEventListener("change", function () {
        state.page = 1;
        load();
      });
    }
  );

  document.getElementById("lePrev").addEventListener("click", function () {
    if (state.page > 1) {
      state.page -= 1;
      load();
    }
  });
  document.getElementById("leNext").addEventListener("click", function () {
    state.page += 1;
    load();
  });
  document.getElementById("leRefreshBtn").addEventListener("click", load);
  document.getElementById("leExportBtn").addEventListener("click", async function () {
    if (!state.runId) return;
    try {
      var res = await fetch("/api/lunchedge/export/" + encodeURIComponent(state.runId) + ".csv", {
        headers: headers(),
      });
      if (!res.ok) throw new Error("Export failed");
      var blob = await res.blob();
      var url = URL.createObjectURL(blob);
      var a = document.createElement("a");
      a.href = url;
      a.download = "lunchedge_" + state.runId + ".csv";
      a.click();
      URL.revokeObjectURL(url);
    } catch (e) {
      setStatus(e.message || String(e), true);
    }
  });
  document.getElementById("leModalClose").addEventListener("click", function () {
    document.getElementById("leModal").hidden = true;
  });
  document.getElementById("leTbody").addEventListener("click", function (ev) {
    var tr = ev.target.closest("tr[data-id]");
    if (tr) openTrade(tr.getAttribute("data-id"));
  });
  document.querySelectorAll("#leTable th[data-sort]").forEach(function (th) {
    th.addEventListener("click", function () {
      var key = th.getAttribute("data-sort");
      if (state.sortBy === key) state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
      else {
        state.sortBy = key;
        state.sortDir = "desc";
      }
      load();
    });
  });

  load();
})();
