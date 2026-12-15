/* TWCTO KAIROS — Stage 2 Live Confirmation, Top-6 Candidate Limit, 09:45 Freeze & Monotonic Exit Monitor */
(function () {
  "use strict";

  var OPENALGO_MODAL_SRC = "./openalgo-chart/openalgo-chart-modal.js?v=5";
  var _openAlgoModalPromise = null;

  var state = {
    payload: null,
    selectedFile: null,
    uploading: false,
    pollTimer: null,
    expanded: {}, // { SYMBOL: true }
    actualModalRow: null,
    activeTab: "live",
    logLoaded: false,
    logPayload: null,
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
      minimumFractionDigits: maxDigits == null ? 2 : maxDigits,
      maximumFractionDigits: maxDigits == null ? 2 : maxDigits,
    });
  }

  function intNum(v) {
    if (v === null || v === undefined || v === "") return "—";
    var n = Number(v);
    if (!isFinite(n)) return "—";
    return Math.round(n).toLocaleString("en-IN");
  }

  function compactVol(v) {
    if (v === null || v === undefined || v === "") return "—";
    var n = Number(v);
    if (!isFinite(n)) return "—";
    if (n >= 1000000) return (n / 1000000).toFixed(2) + "M";
    if (n >= 1000) return (n / 1000).toFixed(1) + "K";
    return String(Math.round(n));
  }

  function formatIstTime(iso, withSeconds) {
    if (!iso) return "—";
    var d = new Date(iso);
    if (isNaN(d.getTime())) return "—";
    var opts = {
      timeZone: "Asia/Kolkata",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    };
    if (withSeconds) opts.second = "2-digit";
    return d.toLocaleTimeString("en-GB", opts);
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

  function ensureOpenAlgoModal() {
    if (!_openAlgoModalPromise) {
      _openAlgoModalPromise = import(OPENALGO_MODAL_SRC);
    }
    return _openAlgoModalPromise;
  }

  function openSymbolChart(row) {
    if (!row || !row.symbol) return;
    ensureOpenAlgoModal()
      .then(function (mod) {
        if (!mod || typeof mod.openOpenAlgoChart !== "function") {
          throw new Error("OpenAlgo chart module unavailable");
        }
        return mod.openOpenAlgoChart({
          symbol: String(row.symbol).toUpperCase(),
          instrumentType: "FUT",
          instrumentKey: String(row.fut_instrument_key || row.instrument_key || "").trim(),
          exchange: "NSE",
          timeframe: "1m",
        });
      })
      .catch(function (err) {
        if (window.console && window.console.warn) window.console.warn("Kairos OpenAlgo chart:", err);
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

  function stage2BadgeHtml(row) {
    var st = String((row && row.stage2_state) || "PREOPEN_QUALIFIED").toUpperCase();
    if (st === "CONFIRMED_BUY") return '<span class="kr-stage ready-buy">CONFIRMED BUY</span>';
    if (st === "CONFIRMED_SELL") return '<span class="kr-stage ready-sell">CONFIRMED SELL</span>';
    if (st === "WAITING_FOR_CONFIRMATION_4" || st === "OPENING_CANDLE_QUALIFIED")
      return '<span class="kr-stage breakout">WAITING C4</span>';
    if (st === "PREOPEN_QUALIFIED" || st === "WAITING")
      return '<span class="kr-stage watching">PREOPEN</span>';
    if (st === "DROPPED_CONFIRMATION_3" || st === "INVALIDATED")
      return '<span class="kr-stage invalid">DROPPED C3</span>';
    if (st === "DROPPED_CONFIRMATION_4" || st === "FAILED_BREAKOUT")
      return '<span class="kr-stage failed">DROPPED C4</span>';
    if (st === "DATA_INCOMPLETE")
      return '<span class="kr-stage failed" title="Official candle data incomplete / delayed">DATA INCOMPLETE</span>';
    if (st === "FROZEN") return '<span class="kr-stage watching" title="Daily scan frozen">FROZEN</span>';
    return '<span class="kr-stage watching">' + esc(st) + "</span>";
  }

  function confChipHtml(v, label) {
    var s = String(v || "WAITING").toUpperCase();
    if (s === "PASS") return '<span class="kr-chip kr-chip-acc" title="' + esc(label) + '">PASS</span>';
    if (s === "FAIL") return '<span class="kr-chip kr-chip-rej" title="' + esc(label) + '">FAIL</span>';
    return '<span class="kr-chip kr-chip-hold" title="' + esc(label) + '">WAIT</span>';
  }

  function openStrengthHtml(row) {
    var s = String((row && row.opening_strength) || "NONE").toUpperCase();
    var label = row && row.opening_strength_label;
    if (s === "OPEN_EQ_LOW")
      return '<span class="kr-chip kr-chip-strong-open-bull" title="' + esc(label || "STRONG OPEN — OPEN = LOW") + '">OPEN=LOW</span>';
    if (s === "OPEN_EQ_HIGH")
      return '<span class="kr-chip kr-chip-strong-open-bear" title="' + esc(label || "STRONG OPEN — OPEN = HIGH") + '">OPEN=HIGH</span>';
    return "";
  }

  function candleColorHtml(color) {
    var c = String(color || "").toUpperCase();
    if (c === "GREEN") return '<span class="kr-chip kr-chip-acc">GREEN</span>';
    if (c === "RED") return '<span class="kr-chip kr-chip-rej">RED</span>';
    if (c === "NEUTRAL" || c === "DOJI") return '<span class="kr-chip kr-chip-hold">NEUTRAL</span>';
    return '<span class="kr-sub-val">—</span>';
  }

  function renderActiveTrades(activeTrades) {
    var panel = document.getElementById("krActiveTradesPanel");
    var grid = document.getElementById("krActiveTradesGrid");
    var cnt = document.getElementById("krActiveTradesCount");
    var freezePill = document.getElementById("krFreezeActiveTradesPill");
    if (!panel || !grid) return;

    var list = Array.isArray(activeTrades) ? activeTrades : [];
    if (cnt) cnt.textContent = String(list.length);
    if (freezePill) {
      freezePill.hidden = !list.length;
      freezePill.textContent = "Active Trade Monitor: " + list.length + " OPEN";
    }
    if (!list.length) {
      panel.hidden = true;
      grid.innerHTML = "";
      return;
    }

    panel.hidden = false;
    grid.innerHTML = list
      .map(function (t) {
        var isBreached = t.status === "STOP_BREACHED";
        var isBuy = t.side === "BUY";
        var entry = Number(t.entry_price || 0);
        var ltp = Number(t.last_ltp || entry);
        var pnlPct = entry > 0 ? ((isBuy ? ltp - entry : entry - ltp) / entry) * 100 : 0;
        var pnlCls = pnlPct > 0 ? "pos" : pnlPct < 0 ? "neg" : "";
        var typeChip =
          t.trade_type === "ACTUAL"
            ? '<span class="kr-chip kr-chip-actual">ACTUAL</span>'
            : '<span class="kr-chip kr-chip-paper">PAPER</span>';
        var trailChip = t.profit_1pct_reached
          ? '<span class="kr-chip kr-chip-ema9">+1% → EMA9</span>'
          : '<span class="kr-chip kr-chip-mod">EMA5 / PREV</span>';
        var breachChip = isBreached ? '<span class="kr-chip kr-chip-breach">STOP BREACHED</span>' : "";
        return (
          '<div class="kr-trade-card' + (isBreached ? " is-breached" : "") + '">' +
          '<div class="kr-trade-top">' +
          '<div class="kr-trade-badges">' +
          "<strong>" + esc(t.symbol) + "</strong> " +
          '<span class="' + (isBuy ? "pos" : "neg") + '">' + esc(t.side) + "</span>" +
          typeChip + trailChip + breachChip +
          "</div>" +
          '<button type="button" class="kr-btn kr-btn-xs" data-kr-close-trade="' + esc(t.id) + '">Close</button>' +
          "</div>" +
          '<div class="kr-trade-metrics">' +
          '<div><span class="kr-tm-lbl">Entry</span><span class="kr-tm-val">' + num(entry, 2) + "</span></div>" +
          '<div><span class="kr-tm-lbl">LTP (' + (pnlPct >= 0 ? "+" : "") + num(pnlPct, 2) + '%)</span><span class="kr-tm-val ' + pnlCls + '">' + num(ltp, 2) + "</span></div>" +
          '<div><span class="kr-tm-lbl">Stop (' + esc(t.stop_source || "—") + ')</span><span class="kr-tm-val warn">' + num(t.active_stop, 2) + "</span></div>" +
          "</div>" +
          (t.exit_reason ? '<div class="kr-trade-reason">' + esc(t.exit_reason) + "</div>" : "") +
          "</div>"
        );
      })
      .join("");
  }

  function detailDrawerHtml(r, isFrozen) {
    var events = Array.isArray(r.events) ? r.events : [];
    var isConfirmed = r.stage2_state === "CONFIRMED_BUY" || r.stage2_state === "CONFIRMED_SELL";
    var hasPaper = r.paper_trade && r.paper_trade.status !== "CLOSED";
    var hasActual = r.actual_trade && r.actual_trade.status !== "CLOSED";

    var eventsHtml = events.length
      ? events
          .map(function (ev) {
            return (
              '<div class="kr-event-item">' +
              "<strong>" + formatIstTime(ev.event_time, true) + "</strong>" +
              "<span>" + esc(ev.prev_state || "—") + " → <strong>" + esc(ev.new_state) + "</strong></span>" +
              "<span>Px " + num(ev.price, 2) + " · VWAP " + num(ev.vwap, 2) + " · Vol " + intNum(ev.candle_volume) + "</span>" +
              "<span>" + esc(ev.reason || "") + "</span>" +
              "</div>"
            );
          })
          .join("")
      : '<div class="kr-sub-val">No state transitions recorded yet.</div>';

    var actionsHtml = "";
    if (isFrozen) {
      actionsHtml =
        '<span class="kr-sub-val"><i class="fas fa-lock"></i> New entries disabled after 09:45 AM freeze (existing active trades remain monitored).</span>';
    } else {
      actionsHtml =
        '<button type="button" class="kr-btn kr-btn-xs" data-kr-paper="' + esc(r.symbol) + '"' +
        (!isConfirmed || hasPaper ? " disabled" : "") +
        ' title="Track paper trade exit discipline">' +
        '<i class="fas fa-flask"></i> ' + (hasPaper ? "Paper Active" : "Track Paper Trade") +
        "</button>" +
        '<button type="button" class="kr-btn kr-btn-xs kr-btn-primary" data-kr-actual="' + esc(r.symbol) + '"' +
        (hasActual ? " disabled" : "") +
        ' title="Record actual broker execution price for exit monitoring">' +
        '<i class="fas fa-receipt"></i> ' + (hasActual ? "Actual Active" : "Record Actual Execution") +
        "</button>";
    }

    var volNote = r.current_1m_vol_forming
      ? " (forming live)"
      : r.current_1m_vol_complete
      ? " (1m candle)"
      : "";

    return (
      '<tr class="kr-detail-row"><td colspan="9"><div class="kr-detail-box">' +
      '<div class="kr-detail-grid">' +
      '<div class="kr-detail-kv"><span>Contract</span><strong>' + esc(r.fut_symbol || r.symbol) + (r.lot_size ? " · Lot " + intNum(r.lot_size) : "") + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Display / Stage 1 Rank</span><strong>#' + esc(r.displayed_rank || "—") + " / S1 #" + esc(r.stage1_rank || "—") + (r.promoted ? " · PROMOTED" : "") + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Pre-open % &amp; Bid/Ask</span><strong>' + (Number(r.pct_change || 0) >= 0 ? "+" : "") + num(r.pct_change, 2) + "% · Bid " + intNum(r.best_bid_qty) + " / Ask " + intNum(r.best_ask_qty) + " (" + (r.qty_ratio_infinite ? "&infin;" : num(r.qty_ratio, 2)) + "x)</strong></div>" +
      '<div class="kr-detail-kv"><span>9:15 OHLC</span><strong>O ' + num(r.first_1m_open, 2) + " · H " + num(r.first_1m_high, 2) + " · L " + num(r.first_1m_low, 2) + " · C " + num(r.first_1m_close, 2) + "</strong></div>" +
      '<div class="kr-detail-kv"><span>9:15 Colour / Strength</span><strong>' + candleColorHtml(r.first_1m_color) + " " + openStrengthHtml(r) + "</strong></div>" +
      '<div class="kr-detail-kv"><span>9:15 Volume (1m)</span><strong>' + intNum(r.first_1m_volume) + "</strong></div>" +
      '<div class="kr-detail-kv"><span>LTP / VWAP</span><strong>' + num(r.ltp, 2) + " / " + num(r.vwap, 2) + "</strong></div>" +
      '<div class="kr-detail-kv"><span>EMA5 / EMA9</span><strong>' + num(r.ema_5, 2) + " / " + num(r.ema_9, 2) + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Confirmation 3 / 4</span><strong>' + confChipHtml(r.confirmation_3, "Confirmation 3") + " " + confChipHtml(r.confirmation_4, "Confirmation 4") + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Current 1m Volume</span><strong>' + intNum(r.current_1m_volume) + volNote + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Signal candle time (IST)</span><strong>' + formatIstTime(r.signal_at, true) + (r.signal_late ? ' <span class="kr-chip kr-chip-hold" title="Evaluated later than candle close">LATE EVAL</span>' : "") + "</strong></div>" +
      '<div class="kr-detail-kv"><span>Evaluated at (IST)</span><strong>' + formatIstTime(r.evaluated_at, true) + (r.candle_source ? " · src " + esc(r.candle_source) : "") + "</strong></div>" +
      "</div>" +
      (r.stage2_reason ? '<div class="kr-detail-reason">' + esc(r.stage2_reason) + "</div>" : "") +
      '<div class="kr-events-list">' + eventsHtml + "</div>" +
      '<div class="kr-detail-actions">' + actionsHtml + "</div>" +
      "</div></td></tr>"
    );
  }

  function renderSideTable(tbodyId, rows, emptyMsg, isFrozen) {
    var tbody = document.getElementById(tbodyId);
    if (!tbody) return;
    if (!rows || !rows.length) {
      tbody.innerHTML = '<tr class="kr-empty-row"><td colspan="9">' + esc(emptyMsg) + "</td></tr>";
      return;
    }
    tbody.innerHTML = rows
      .map(function (r, idx) {
        var st = String(r.stage2_state || "PREOPEN_QUALIFIED").toUpperCase();
        var isDropped = st.indexOf("DROPPED") === 0 || st === "INVALIDATED" || st === "FAILED_BREAKOUT";
        var isOpen = !!state.expanded[r.symbol];
        var pct = Number(r.pct_change || 0);
        var pctCls = pct > 0 ? "pos" : pct < 0 ? "neg" : "";
        var pctText = (pct >= 0 ? "+" : "") + num(r.pct_change, 2) + "%";
        var ratioText = r.qty_ratio_infinite ? "∞" : num(r.qty_ratio, 2);
        var rowCls = isDropped
          ? "kr-row-invalid"
          : r.is_strong_open
          ? "kr-row-strong-open"
          : r.is_strongest
          ? "kr-row-strongest"
          : "";
        var sigTime = r.signal_at
          ? formatIstTime(r.signal_at, false) + (r.signal_late ? "*" : "")
          : r.promoted
          ? "↑ " + formatIstTime(r.promoted_at, false)
          : "—";
        if (r.signal_at && r.signal_late) {
          sigTime = '<span title="Candle time; evaluated later at ' + esc(formatIstTime(r.evaluated_at, true)) + '">' + sigTime + "</span>";
        }

        var mainRow =
          '<tr' + (rowCls ? ' class="' + rowCls + '"' : "") + ">" +
          '<td><div class="kr-sym-cell">' +
          '<button type="button" class="kr-expand-btn' + (isOpen ? " is-open" : "") + '" data-kr-expand="' + esc(r.symbol) + '" title="Toggle Stage 2 details"><i class="fas fa-chevron-right"></i></button>' +
          '<span class="kr-rank-tag" title="Display rank / Stage 1 rank">#' + esc(r.displayed_rank || idx + 1) + "<small>S1#" + esc(r.stage1_rank || "—") + "</small></span>" +
          '<button type="button" class="kr-sym-btn" data-kr-side="' + esc(r.bias) + '" data-kr-idx="' + idx + '" title="Open 1m FUT chart">' +
          esc(r.symbol) +
          "</button>" +
          (r.is_strongest || r.is_strong_open ? '<i class="fas fa-star kr-star" title="' + esc(r.opening_strength_label || "Opening candle strength") + '"></i>' : "") +
          (r.promoted ? '<span class="kr-chip kr-chip-promoted" title="Promoted from Stage 1 reserve">↑</span>' : "") +
          sectorBadgeHtml(r) +
          "</div></td>" +
          "<td>" + stage2BadgeHtml(r) + openStrengthHtml(r) + "</td>" +
          '<td class="num"><strong class="' + pctCls + '">' + pctText + "</strong></td>" +
          '<td class="num" title="Bid ' + intNum(r.best_bid_qty) + " / Ask " + intNum(r.best_ask_qty) + '">' + esc(ratioText) + "</td>" +
          "<td>" + candleColorHtml(r.first_1m_color) + "</td>" +
          "<td>" + confChipHtml(r.confirmation_3, "Confirmation 3") + "</td>" +
          "<td>" + confChipHtml(r.confirmation_4, "Confirmation 4") + "</td>" +
          '<td class="num" title="VWAP ' + num(r.vwap, 2) + " · EMA5 " + num(r.ema_5, 2) + " · EMA9 " + num(r.ema_9, 2) + '">' + num(r.ltp, 2) + "</td>" +
          '<td class="num kr-ready-time">' + esc(sigTime) + "</td>" +
          "</tr>";

        return mainRow + (isOpen ? detailDrawerHtml(r, isFrozen) : "");
      })
      .join("");
  }

  function findRowBySymbol(sym) {
    if (!state.payload) return null;
    var all = (state.payload.bullish || []).concat(state.payload.bearish || []);
    for (var i = 0; i < all.length; i++) {
      if (all[i].symbol === sym) return all[i];
    }
    return null;
  }

  function renderOpsBar(data) {
    var ops = (data && data.ops) || {};
    var buildEl = document.getElementById("krOpsBuild");
    var strategyEl = document.getElementById("krOpsStrategy");
    var modeEl = document.getElementById("krOpsMode");
    var scannerEl = document.getElementById("krOpsScanner");
    var lastEl = document.getElementById("krOpsLastEval");
    var feedEl = document.getElementById("krOpsFeed");
    var freezeEl = document.getElementById("krOpsFreeze");
    var warnEl = document.getElementById("krOpsWarn");
    var bar = document.getElementById("krOpsBar");
    if (!scannerEl) return;

    if (buildEl) {
      buildEl.textContent = String(ops.app_commit || (ops.version && ops.version.app_commit) || "—");
    }
    if (strategyEl) {
      var sv = String(ops.strategy_version || (ops.version && ops.version.strategy_version) || "—");
      strategyEl.textContent = sv.length > 28 ? sv.slice(0, 26) + "…" : sv;
      strategyEl.title = sv;
    }
    if (modeEl) {
      var mode = String(ops.execution_mode || (ops.observation_only === false ? "LIVE" : "OBSERVATION")).toUpperCase();
      modeEl.textContent = mode;
      modeEl.className = "kr-ops-val" + (mode === "OBSERVATION" ? " is-ok" : "");
    }

    var scanner = String(ops.scanner || "—").toUpperCase();
    scannerEl.textContent = scanner;
    scannerEl.className = "kr-ops-val" + (scanner === "RUNNING" ? " is-ok" : scanner === "ERROR" || scanner === "STOPPED" ? " is-bad" : "");

    lastEl.textContent = ops.last_successful_cycle_at
      ? formatIstTime(ops.last_successful_cycle_at, true)
      : ops.last_cycle_at
      ? formatIstTime(ops.last_cycle_at, true)
      : "—";

    var feed = String(ops.market_data_feed || "—").toUpperCase();
    feedEl.textContent = feed;
    feedEl.className = "kr-ops-val" + (feed === "HEALTHY" ? " is-ok" : feed === "DISCONNECTED" || feed === "DELAYED" ? " is-bad" : "");

    var fz = (ops.freeze_job_status && ops.freeze_job_status.status) || "—";
    freezeEl.textContent = fz;
    freezeEl.className = "kr-ops-val" + (fz === "LATE" || fz === "MISSED" ? " is-bad" : fz === "ON_TIME" ? " is-ok" : "");

    var warns = [];
    if (scanner === "STOPPED" || scanner === "ERROR") {
      warns.push("Stage 2 scanner is not running — live C3/C4 will not advance");
    }
    if (ops.last_error) warns.push(String(ops.last_error).slice(0, 120));
    if (fz === "MISSED" || fz === "LATE") warns.push("09:45 freeze missed or late");
    if (warnEl) {
      if (warns.length) {
        warnEl.hidden = false;
        warnEl.textContent = warns.join(" · ");
      } else {
        warnEl.hidden = true;
        warnEl.textContent = "";
      }
    }
    if (bar) {
      bar.classList.toggle("is-unhealthy", scanner === "STOPPED" || scanner === "ERROR" || feed === "DISCONNECTED");
    }
  }

  function renderPayload(data) {
    state.payload = data;
    var bull = (data && data.bullish) || [];
    var bear = (data && data.bearish) || [];
    var sess = (data && data.stage2_session) || {};
    var maxSide = sess.max_per_side || 6;
    var isFrozen = !!sess.frozen;

    var dateFull = document.getElementById("krDateFull");
    var dateShort = document.getElementById("krDateShort");
    var td = (data && data.trade_date) || "—";
    if (dateFull) dateFull.textContent = td;
    if (dateShort) {
      var parts = String(td).split("-");
      dateShort.textContent = parts.length === 3 ? parts[2] + "/" + parts[1] : td;
    }

    // Freeze banner — title reflects on-time vs late freeze (never imply 09:45 if late).
    var fzBanner = document.getElementById("krFreezeBanner");
    var fzSub = document.getElementById("krFreezeSub");
    var fzTitle = document.getElementById("krFreezeTitle");
    if (fzBanner) {
      fzBanner.hidden = !isFrozen;
      if (isFrozen) {
        var onTime = sess.freeze_on_time !== false && !sess.missed_freeze;
        if (fzTitle) {
          fzTitle.textContent = onTime
            ? sess.banner || "DAILY SCAN COMPLETED – FROZEN AT 09:45 AM"
            : sess.banner || "STAGE 2 FROZEN LATE — NO RETROSPECTIVE SIGNALS";
        }
        if (fzSub) {
          var fzTime = sess.frozen_at ? formatIstTime(sess.frozen_at, true) + " IST" : "—";
          var trig = sess.freeze_trigger ? " · trigger " + sess.freeze_trigger : "";
          fzSub.textContent =
            "Frozen at " +
            fzTime +
            trig +
            ". Candidate scanning stopped & final statuses locked. Active trade exit monitoring continues.";
        }
      }
    }

    renderOpsBar(data);

    // Selected candidate counts (e.g. Bullish 6/6, Bearish 4/6)
    var bullBadge = document.getElementById("krBullBadgeCount");
    var bearBadge = document.getElementById("krBearBadgeCount");
    var bullPool = document.getElementById("krBullPoolHint");
    var bearPool = document.getElementById("krBearPoolHint");
    if (bullBadge) bullBadge.textContent = bull.length + "/" + maxSide;
    if (bearBadge) bearBadge.textContent = bear.length + "/" + maxSide;
    if (bullPool) {
      bullPool.textContent =
        sess.stage1_total_bullish > bull.length ? "(top " + bull.length + " of " + sess.stage1_total_bullish + " Stage 1)" : "";
    }
    if (bearPool) {
      bearPool.textContent =
        sess.stage1_total_bearish > bear.length ? "(top " + bear.length + " of " + sess.stage1_total_bearish + " Stage 1)" : "";
    }

    renderActiveTrades((data && data.active_trades) || []);
    renderSideTable("krBullBody", bull, "No Bullish stocks selected for Stage 2 today.", isFrozen);
    renderSideTable("krBearBody", bear, "No Bearish stocks selected for Stage 2 today.", isFrozen);
  }

  function directionBadgeHtml(direction) {
    var d = String(direction || "").trim();
    if (d === "Bullish" || d.toUpperCase() === "BULLISH") {
      return '<span class="kr-dir kr-dir-bull">Bullish</span>';
    }
    if (d === "Bearish" || d.toUpperCase() === "BEARISH") {
      return '<span class="kr-dir kr-dir-bear">Bearish</span>';
    }
    return esc(d || "—");
  }

  function formatLogDateLabel(isoDate) {
    var s = String(isoDate || "").slice(0, 10);
    var parts = s.split("-");
    if (parts.length !== 3) return s || "—";
    var months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    var mi = parseInt(parts[1], 10) - 1;
    var mon = months[mi] || parts[1];
    return parts[2] + " " + mon + " " + parts[0];
  }

  function renderTradeLog(data) {
    var host = document.getElementById("krLogHost");
    var empty = document.getElementById("krLogEmpty");
    var hint = document.getElementById("krLogHint");
    if (!host) return;
    state.logPayload = data || null;
    var sections = (data && data.sections) || [];
    var total = (data && data.total) || 0;
    if (hint) {
      hint.textContent =
        total + " Stage 1 qualified · last " + ((data && data.limit_days) || 60) + " trade dates · newest first";
    }
    if (!sections.length) {
      host.innerHTML = "";
      if (empty) empty.hidden = false;
      return;
    }
    if (empty) empty.hidden = true;

    host.innerHTML = sections
      .map(function (sec) {
        var rows = sec.rows || [];
        var body = rows
          .map(function (r) {
            var dir = r.direction || (r.bias === "BULLISH" ? "Bullish" : r.bias === "BEARISH" ? "Bearish" : "");
            var ratioText = r.qty_ratio_infinite ? "∞" : num(r.qty_ratio, 2);
            var pct = Number(r.pct_change || 0);
            var pctCls = pct > 0 ? "pos" : pct < 0 ? "neg" : "";
            var pctText = (pct >= 0 ? "+" : "") + num(r.pct_change, 2) + "%";
            var rank = r.stage1_rank != null ? "#" + r.stage1_rank : "—";
            var contract = r.fut_symbol || "—";
            return (
              "<tr>" +
              "<td><div class=\"kr-sym-cell\">" +
              '<span class="kr-rank-tag">' + esc(rank) + "</span>" +
              "<strong>" + esc(r.symbol || "") + "</strong>" +
              sectorBadgeHtml(r) +
              "</div></td>" +
              "<td>" + directionBadgeHtml(dir) + "</td>" +
              '<td class="num ' + pctCls + '">' + esc(pctText) + "</td>" +
              '<td class="num">' + esc(ratioText) + "</td>" +
              '<td class="num">' + intNum(r.best_bid_qty) + "</td>" +
              '<td class="num">' + intNum(r.best_ask_qty) + "</td>" +
              '<td class="num">' + num(r.prev_close, 2) + "</td>" +
              "<td>" + stage2BadgeHtml(r) + "</td>" +
              "<td>" + esc(contract) + "</td>" +
              "</tr>"
            );
          })
          .join("");
        return (
          '<div class="kr-log-section">' +
          '<h3 class="kr-log-date">' +
          esc(formatLogDateLabel(sec.date)) +
          ' <span class="kr-count">' +
          rows.length +
          "</span></h3>" +
          '<div class="kr-table-wrap"><table class="kr-table kr-log-table">' +
          "<thead><tr>" +
          "<th>SYMBOL</th>" +
          "<th>DIRECTION</th>" +
          '<th class="num">% CHANGE</th>' +
          '<th class="num">QTY RATIO</th>' +
          '<th class="num">BID QTY</th>' +
          '<th class="num">ASK QTY</th>' +
          '<th class="num">PREV CLOSE</th>' +
          "<th>STAGE 2</th>" +
          "<th>CONTRACT</th>" +
          "</tr></thead>" +
          "<tbody>" +
          (body || '<tr class="kr-empty-row"><td colspan="9">No qualified symbols for this date.</td></tr>') +
          "</tbody></table></div></div>"
        );
      })
      .join("");
  }

  async function loadTradeLog() {
    var biasEl = document.getElementById("krLogBias");
    var bias = biasEl ? String(biasEl.value || "").trim() : "";
    var q = "?limit_days=60" + (bias ? "&bias=" + encodeURIComponent(bias) : "");
    try {
      var data = await apiJson("/api/kairos/trade-log" + q, { headers: authHeaders(false) });
      state.logLoaded = true;
      renderTradeLog(data);
      if (state.activeTab === "log") setBanner("");
    } catch (err) {
      state.logLoaded = false;
      renderTradeLog({ sections: [], total: 0, limit_days: 60 });
      setBanner(err.message || "Failed to load Kairos Trade Log", true);
    }
  }

  function switchTab(name) {
    state.activeTab = name === "log" ? "log" : "live";
    document.querySelectorAll(".kr-tab").forEach(function (btn) {
      var on = btn.getAttribute("data-kr-tab") === state.activeTab;
      btn.classList.toggle("active", on);
      btn.setAttribute("aria-selected", on ? "true" : "false");
    });
    document.querySelectorAll("[data-kr-panel]").forEach(function (panel) {
      panel.hidden = panel.getAttribute("data-kr-panel") !== state.activeTab;
    });
    // Freeze banner / active trades belong to Live Trade view.
    var fz = document.getElementById("krFreezeBanner");
    var tradesPanel = document.getElementById("krActiveTradesPanel");
    if (state.activeTab !== "live") {
      if (fz) fz.hidden = true;
      if (tradesPanel) tradesPanel.hidden = true;
    } else if (state.payload) {
      renderPayload(state.payload);
    }
    if (state.activeTab === "log") loadTradeLog();
  }

  async function loadLive() {
    try {
      var data = await apiJson("/api/kairos/live", { headers: authHeaders(false) });
      setBanner("");
      renderPayload(data);
    } catch (err) {
      setBanner(err.message || "Failed to load Kairos live data", true);
    }
  }

  async function refreshNow() {
    var btn = document.getElementById("krRefreshBtn");
    if (btn) btn.disabled = true;
    try {
      var data = await apiJson("/api/kairos/refresh", {
        method: "POST",
        headers: authHeaders(false),
      });
      setBanner("");
      renderPayload(data);
    } catch (err) {
      setBanner(err.message || "Refresh failed", true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  async function startPaperTrade(symbol) {
    try {
      await apiJson("/api/kairos/trades/paper", {
        method: "POST",
        headers: authHeaders(true),
        body: JSON.stringify({
          symbol: symbol,
          trade_date: state.payload && state.payload.trade_date,
        }),
      });
      setBanner("Paper trade exit monitor started for " + symbol + ".", false);
      await loadLive();
    } catch (err) {
      setBanner(err.message || "Could not start paper trade", true);
    }
  }

  function openActualModal(row) {
    state.actualModalRow = row;
    var modal = document.getElementById("krActualTradeModal");
    var sub = document.getElementById("krActualModalSub");
    var px = document.getElementById("krActualPrice");
    var qty = document.getElementById("krActualQty");
    var oid = document.getElementById("krActualOrderId");
    var err = document.getElementById("krActualError");
    if (sub) {
      sub.textContent =
        row.symbol + " (" + (row.bias === "BULLISH" ? "BUY" : "SELL") + ") — Enter actual broker execution price for monotonic EMA5/EMA9 exit monitoring.";
    }
    if (px) px.value = row.ltp != null ? Number(row.ltp).toFixed(2) : "";
    if (qty) qty.value = row.lot_size ? String(row.lot_size) : "";
    if (oid) oid.value = "";
    if (err) {
      err.hidden = true;
      err.textContent = "";
    }
    if (modal) modal.hidden = false;
  }

  function closeActualModal() {
    var modal = document.getElementById("krActualTradeModal");
    if (modal) modal.hidden = true;
    state.actualModalRow = null;
  }

  async function submitActualTrade() {
    if (!state.actualModalRow) return;
    var err = document.getElementById("krActualError");
    var px = Number((document.getElementById("krActualPrice") || {}).value || 0);
    var qty = Number((document.getElementById("krActualQty") || {}).value || 0);
    var oid = ((document.getElementById("krActualOrderId") || {}).value || "").trim();
    if (!isFinite(px) || px <= 0) {
      if (err) {
        err.hidden = false;
        err.textContent = "Enter a valid positive broker execution price.";
      }
      return;
    }
    try {
      await apiJson("/api/kairos/trades/actual", {
        method: "POST",
        headers: authHeaders(true),
        body: JSON.stringify({
          symbol: state.actualModalRow.symbol,
          trade_date: state.payload && state.payload.trade_date,
          entry_price: px,
          quantity: qty > 0 ? Math.round(qty) : null,
          broker_order_id: oid || null,
        }),
      });
      closeActualModal();
      setBanner("Actual trade exit monitor started for " + state.actualModalRow.symbol + " @ " + px.toFixed(2) + ".", false);
      await loadLive();
    } catch (e) {
      if (err) {
        err.hidden = false;
        err.textContent = e.message || "Failed to start actual trade monitor";
      }
    }
  }

  async function closeTrackedTrade(tradeId) {
    try {
      await apiJson("/api/kairos/trades/" + encodeURIComponent(tradeId) + "/close", {
        method: "POST",
        headers: authHeaders(true),
        body: JSON.stringify({ exit_reason: "MANUAL_CLOSE" }),
      });
      await loadLive();
    } catch (err) {
      setBanner(err.message || "Could not close tracked trade", true);
    }
  }

  /* Morning Setup modal (Stage 1 — untouched) */
  function openSetupModal() {
    var modal = document.getElementById("krSetupModal");
    if (!modal) return;
    state.selectedFile = null;
    var inp = document.getElementById("krCsvInput");
    if (inp) inp.value = "";
    var lbl = document.getElementById("krFileLabel");
    if (lbl) lbl.textContent = "Required columns: SYMBOL, PREV. CLOSE, BEST BID QTY, BEST ASK QTY, %CHANGE";
    var sub = document.getElementById("krUploadSubmit");
    if (sub) sub.disabled = true;
    var st = document.getElementById("krUploadStatus");
    if (st) { st.hidden = true; st.textContent = ""; }
    var er = document.getElementById("krUploadError");
    if (er) { er.hidden = true; er.textContent = ""; }
    modal.hidden = false;
  }

  function closeSetupModal() {
    if (state.uploading) return;
    var modal = document.getElementById("krSetupModal");
    if (modal) modal.hidden = true;
  }

  function pickFile(file) {
    if (!file) return;
    state.selectedFile = file;
    var lbl = document.getElementById("krFileLabel");
    if (lbl) lbl.textContent = "Selected: " + file.name + " (" + Math.max(1, Math.round(file.size / 1024)) + " KB)";
    var sub = document.getElementById("krUploadSubmit");
    if (sub) sub.disabled = false;
    var er = document.getElementById("krUploadError");
    if (er) { er.hidden = true; er.textContent = ""; }
  }

  async function uploadSelectedFile() {
    if (!state.selectedFile || state.uploading) return;
    state.uploading = true;
    var sub = document.getElementById("krUploadSubmit");
    var st = document.getElementById("krUploadStatus");
    var er = document.getElementById("krUploadError");
    if (sub) sub.disabled = true;
    if (er) { er.hidden = true; er.textContent = ""; }
    if (st) {
      st.hidden = false;
      st.textContent = "Uploading CSV, screening Stage 1, selecting top 6/side, and arming NSE_FO Futures WS…";
    }
    try {
      var fd = new FormData();
      fd.append("file", state.selectedFile);
      var data = await apiJson("/api/kairos/upload", {
        method: "POST",
        headers: authHeaders(false),
        body: fd,
      });
      renderPayload(data);
      var ur = (data && data.upload_result) || {};
      var up = ur.upload || {};
      var ws = ur.ws_arm || {};
      if (st) {
        st.textContent =
          "Uploaded " + intNum(up.total_rows) + " rows (" +
          intNum(up.bullish_count) + " Bullish, " + intNum(up.bearish_count) +
          " Bearish Stage 1). Stage 2 armed " + intNum(ws.keys) + " NSE_FO FUT keys.";
      }
      setTimeout(function () {
        state.uploading = false;
        closeSetupModal();
      }, 900);
    } catch (err) {
      state.uploading = false;
      if (st) st.hidden = true;
      if (er) {
        er.hidden = false;
        er.textContent = err.message || "CSV upload failed";
      }
      if (sub) sub.disabled = false;
    }
  }

  function wireEvents() {
    document.querySelectorAll(".kr-tab").forEach(function (btn) {
      btn.addEventListener("click", function () {
        switchTab(btn.getAttribute("data-kr-tab") || "live");
      });
    });

    var logBias = document.getElementById("krLogBias");
    if (logBias) logBias.addEventListener("change", function () { loadTradeLog(); });
    var logReload = document.getElementById("krLogReload");
    if (logReload) logReload.addEventListener("click", function () { loadTradeLog(); });

    var setupBtn = document.getElementById("krMorningSetupBtn");
    if (setupBtn) setupBtn.addEventListener("click", openSetupModal);

    var refreshBtn = document.getElementById("krRefreshBtn");
    if (refreshBtn) {
      refreshBtn.addEventListener("click", function () {
        if (state.activeTab === "log") loadTradeLog();
        else refreshNow();
      });
    }

    var closeBtn = document.getElementById("krSetupClose");
    var cancelBtn = document.getElementById("krSetupCancel");
    if (closeBtn) closeBtn.addEventListener("click", closeSetupModal);
    if (cancelBtn) cancelBtn.addEventListener("click", closeSetupModal);

    var modal = document.getElementById("krSetupModal");
    if (modal) {
      modal.addEventListener("click", function (e) {
        if (e.target === modal) closeSetupModal();
      });
    }

    var actualClose = document.getElementById("krActualClose");
    var actualCancel = document.getElementById("krActualCancel");
    var actualSubmit = document.getElementById("krActualSubmit");
    if (actualClose) actualClose.addEventListener("click", closeActualModal);
    if (actualCancel) actualCancel.addEventListener("click", closeActualModal);
    if (actualSubmit) actualSubmit.addEventListener("click", submitActualTrade);

    var drop = document.getElementById("krDropzone");
    var inp = document.getElementById("krCsvInput");
    if (drop && inp) {
      drop.addEventListener("click", function () { inp.click(); });
      drop.addEventListener("keydown", function (e) {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); inp.click(); }
      });
      drop.addEventListener("dragover", function (e) { e.preventDefault(); drop.classList.add("is-dragover"); });
      drop.addEventListener("dragleave", function () { drop.classList.remove("is-dragover"); });
      drop.addEventListener("drop", function (e) {
        e.preventDefault();
        drop.classList.remove("is-dragover");
        if (e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0]) pickFile(e.dataTransfer.files[0]);
      });
      inp.addEventListener("change", function () {
        if (inp.files && inp.files[0]) pickFile(inp.files[0]);
      });
    }

    var uploadBtn = document.getElementById("krUploadSubmit");
    if (uploadBtn) uploadBtn.addEventListener("click", uploadSelectedFile);

    // Delegated clicks for symbol chart, expand drawer, paper/actual trade actions, and close trade.
    document.addEventListener("click", function (e) {
      var symBtn = e.target && e.target.closest ? e.target.closest(".kr-sym-btn") : null;
      if (symBtn && state.payload) {
        var side = symBtn.getAttribute("data-kr-side");
        var idx = parseInt(symBtn.getAttribute("data-kr-idx"), 10);
        var list = side === "BULLISH" ? state.payload.bullish : state.payload.bearish;
        if (list && list[idx]) openSymbolChart(list[idx]);
        return;
      }

      var expBtn = e.target && e.target.closest ? e.target.closest("[data-kr-expand]") : null;
      if (expBtn && state.payload) {
        var sym = expBtn.getAttribute("data-kr-expand");
        state.expanded[sym] = !state.expanded[sym];
        renderPayload(state.payload);
        return;
      }

      var paperBtn = e.target && e.target.closest ? e.target.closest("[data-kr-paper]") : null;
      if (paperBtn && !paperBtn.disabled) {
        startPaperTrade(paperBtn.getAttribute("data-kr-paper"));
        return;
      }

      var actualBtn = e.target && e.target.closest ? e.target.closest("[data-kr-actual]") : null;
      if (actualBtn && !actualBtn.disabled) {
        var row = findRowBySymbol(actualBtn.getAttribute("data-kr-actual"));
        if (row) openActualModal(row);
        return;
      }

      var closeTrBtn = e.target && e.target.closest ? e.target.closest("[data-kr-close-trade]") : null;
      if (closeTrBtn) {
        closeTrackedTrade(closeTrBtn.getAttribute("data-kr-close-trade"));
      }
    });
  }

  function startPolling() {
    if (state.pollTimer) clearInterval(state.pollTimer);
    state.pollTimer = setInterval(function () {
      if (document.visibilityState !== "visible") return;
      if (state.activeTab === "live") loadLive();
    }, 5000);
  }

  document.addEventListener("DOMContentLoaded", function () {
    wireEvents();
    loadLive();
    startPolling();
  });
})();
