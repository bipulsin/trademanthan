/* Multi-Leg Options journal */
(function () {
  "use strict";

  var MIN_LEGS = { STRADDLE: 2, SHORT_STRANGLE: 2, IRON_FLY: 4, IRON_CONDOR: 4, LADDER: 1, CALENDAR: 2 };
  var LADDER_EXIT_MIN = 4;
  var LADDER_EXIT_MAX = 6;
  var instruments = { indices: [], crypto: [], equities: [], commodities: [] };
  var CRYPTO_LOT_QTY = { BITCOIN: 0.001, ETHEREUM: 0.01 };
  var activeTrades = [];
  var ladderTrades = [];
  var orphanLegs = [];
  var assignableTrades = [];
  var reportRows = [];
  var calendarRows = [];
  var reportSort = { key: "exit_date", dir: -1 };
  var tab = "active";
  var expandedTrades = {};
  var expandedOrphans = {};
  var mode = "new";
  var editingId = null;
  var editingTradeType = "";
  var expiryTouched = false;
  var pollTimer = null;
  var payoffTimer = null;
  var activeLoadInFlight = false;
  var ladderLoadInFlight = false;
  var alertLatch = {};
  var NIFTY_ADJ_AUDIO_MS = 60 * 60 * 1000;
  var PAYOFF_REFRESH_MS = 10 * 60 * 1000;
  var payoffClock = {};
  var lastInstrumentSpot = {};
  var lotCache = {};
  var lotFlight = {};
  var lotMiss = {};
  var modalPayoffTimer = null;

  function $(id) { return document.getElementById(id); }

  function apiBase() {
    if (typeof trademanthanApiBase === "function") return trademanthanApiBase();
    var h = window.location.hostname;
    if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
    return window.location.origin;
  }

  function authHeaders() {
    var t = "";
    try { t = localStorage.getItem("trademanthan_token") || ""; } catch (e) { t = ""; }
    var h = { "Content-Type": "application/json", Accept: "application/json" };
    if (t) h.Authorization = "Bearer " + t;
    return h;
  }

  async function api(path, opts) {
    var res = await fetch(apiBase() + "/api/multi-leg-options" + path, Object.assign({ headers: authHeaders() }, opts || {}));
    var data = await res.json().catch(function () { return {}; });
    if (!res.ok) {
      throw new Error(apiErrorText(data, res));
    }
    return data;
  }

  function apiErrorText(data, res) {
    function from(value) {
      if (value == null) return "";
      if (typeof value === "string") return value.trim();
      if (Array.isArray(value)) {
        return value.map(from).filter(Boolean).join("; ");
      }
      if (typeof value === "object") {
        if (value.msg) return from(value.msg);
        if (value.message) return from(value.message);
        if (value.error && value.error !== value) return from(value.error);
        try { return JSON.stringify(value); } catch (e) { return ""; }
      }
      return String(value).trim();
    }
    var text = from(data && data.detail);
    if (!text) text = from(data && (data.message || data.error));
    if (!text || text === "Error") {
      var status = res && res.status ? " (" + res.status + ")" : "";
      var statusText = res && res.statusText && res.statusText !== "Error" ? res.statusText : "Sync failed";
      text = statusText + status;
    }
    return text;
  }

  function saveErrorText(err, fallback) {
    var text = String((err && err.message) || "").trim();
    if (!text || text === "Unprocessable Entity" || text.charAt(0) === "[" || text.charAt(0) === "{") {
      return fallback;
    }
    return text;
  }

  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  function inr(n) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    return new Intl.NumberFormat("en-IN", {
      style: "currency",
      currency: "INR",
      maximumFractionDigits: 2,
    }).format(Number(n));
  }

  function money(n, instrument) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    if (isCryptoInstrument(instrument)) {
      return new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: "USD",
        maximumFractionDigits: 2,
      }).format(Number(n));
    }
    return inr(n);
  }

  function priceText(n, instrument) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    if (isCryptoInstrument(instrument)) {
      return "$" + Number(n).toLocaleString("en-US", {
        minimumFractionDigits: 0,
        maximumFractionDigits: 4,
      });
    }
    return String(n);
  }

  function zoneNum(n) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    var num = Number(n);
    if (Math.abs(num - Math.round(num)) < 1e-4) return String(Math.round(num));
    return String(num);
  }

  function futureLtpText(n) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    return new Intl.NumberFormat("en-IN", { maximumFractionDigits: 2 }).format(Number(n));
  }

  function greenZoneText(t) {
    return "PE " + zoneNum(t && t.green_zone_pe) + " - " + zoneNum(t && t.green_zone_ce) + " CE";
  }

  function pnlClass(n) {
    if (n == null || Number.isNaN(Number(n))) return "";
    return Number(n) >= 0 ? "mlo-pos" : "mlo-neg";
  }

  function todayISO() {
    try {
      var parts = new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
      }).format(new Date());
      if (/^\d{4}-\d{2}-\d{2}$/.test(parts)) return parts;
    } catch (e) { /* local date below */ }
    var d = new Date();
    var m = String(d.getMonth() + 1).padStart(2, "0");
    var day = String(d.getDate()).padStart(2, "0");
    return d.getFullYear() + "-" + m + "-" + day;
  }

  function pad2(n) { return String(n).padStart(2, "0"); }

  var MONTHS_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var DEFAULT_CLOCK = "03:10 PM";

  /** Display as "YYYY Mon dd hh:mm AM/PM"; date-only values omit the clock. */
  function formatHumanDateTime(v) {
    if (v == null || v === "") return "—";
    var s = String(v).trim();
    if (!s) return "—";
    var day = s.slice(0, 10);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return s;
    var mo = Number(day.slice(5, 7)) - 1;
    if (mo < 0 || mo > 11) return s;
    var label = day.slice(0, 4) + " " + MONTHS_SHORT[mo] + " " + day.slice(8, 10);
    if (/^\d{4}-\d{2}-\d{2}$/.test(s) || !/\d{1,2}:\d{2}/.test(s)) return label;
    var ampm = s.match(/(\d{1,2}):(\d{2})\s*(AM|PM)/i);
    if (ampm) {
      var shown = normalizeClock(ampm[0]);
      return shown ? label + " " + shown : label;
    }
    var parts = clockParts(s);
    if (!parts) return label;
    // Midnight-only stamps (legacy DATE→timestamp) stay date-only.
    if (parts.hour === 0 && parts.minute === 0 && /[T ]00:00(:00)?/.test(s)) return label;
    return label + " " + formatClock(parts.hour, parts.minute);
  }

  function legRole(leg) {
    return String((leg && leg.qualifier) || "").trim().toUpperCase();
  }

  function earliestLegStamp(legs) {
    var bestTime = "";
    var best = null;
    (legs || []).forEach(function (leg) {
      if (!leg || !leg.entry_time) return;
      var parts = clockParts(leg.entry_time);
      if (!parts) return;
      if (!best || parts.date < best.date ||
          (parts.date === best.date &&
            (parts.hour < best.hour || (parts.hour === best.hour && parts.minute < best.minute)))) {
        best = parts;
        bestTime = leg.entry_time;
      }
    });
    return bestTime;
  }

  /** First entry of the original main leg. Later adjustment fills do not move this date. */
  function tradeEntryStamp(t) {
    var legs = (t && t.legs) || [];
    var mains = legs.filter(function (leg) { return legRole(leg) === "MAIN"; });
    var stamp = earliestLegStamp(mains);
    if (!stamp) {
      stamp = earliestLegStamp(legs.filter(function (leg) {
        var role = legRole(leg);
        return role !== "ADJ" && role !== "EXIT";
      }));
    }
    if (!stamp) stamp = earliestLegStamp(legs);
    if (stamp) return stamp;
    return t && t.entry_date ? String(t.entry_date).slice(0, 10) : "";
  }

  function tradeEntryDateText(t) {
    var stamp = tradeEntryStamp(t);
    if (!stamp) return "—";
    var parts = clockParts(stamp);
    if (parts) return formatHumanDateTime(parts.date);
    var day = String(stamp).slice(0, 10);
    return /^\d{4}-\d{2}-\d{2}$/.test(day) ? formatHumanDateTime(day) : formatHumanDateTime(stamp);
  }

  function parseClock(text) {
    var match = String(text || "").trim().match(/^(\d{1,2}):(\d{2})\s*(AM|PM)$/i);
    if (!match) return null;
    var hour = Number(match[1]);
    var minute = Number(match[2]);
    if (hour < 1 || hour > 12 || minute > 59) return null;
    var ap = match[3].toUpperCase();
    var hour24 = ap === "AM" ? (hour === 12 ? 0 : hour) : (hour === 12 ? 12 : hour + 12);
    return { hour: hour24, minute: minute };
  }

  function formatClock(hour24, minute) {
    var ap = hour24 >= 12 ? "PM" : "AM";
    var hour = hour24 % 12;
    if (hour === 0) hour = 12;
    return pad2(hour) + ":" + pad2(minute) + " " + ap;
  }

  function normalizeClock(text) {
    var parsed = parseClock(text);
    if (!parsed) return "";
    return formatClock(parsed.hour, parsed.minute);
  }

  function composeClock(dateStr, clockText) {
    var shown = normalizeClock(clockText);
    if (!dateStr || !shown) return "";
    return String(dateStr) + "T" + shown;
  }

  function parseISODate(s) {
    var p = String(s || "").slice(0, 10).split("-");
    if (p.length < 3) return NaN;
    return Date.UTC(+p[0], +p[1] - 1, +p[2]);
  }

  function dayDiff(fromIso, toIso) {
    var a = parseISODate(fromIso);
    var b = parseISODate(toIso);
    if (!Number.isFinite(a) || !Number.isFinite(b)) return null;
    return Math.round((b - a) / 86400000);
  }

  function typeLabel(t) {
    return {
      STRADDLE: "Straddle",
      SHORT_STRANGLE: "Short Strangle",
      IRON_FLY: "Iron Fly",
      IRON_CONDOR: "Iron Condor",
      LADDER: "Ladder",
      CALENDAR: "Calendar",
      UNCLASSIFIED: "Unclassified",
    }[t] || t;
  }

  function isCalendarType(kind) {
    var raw = kind && kind.trade_type != null ? kind.trade_type : kind;
    return String(raw || "").toUpperCase().replace(/[\s-]/g, "_") === "CALENDAR";
  }

  /** Calendar created by the Safe Calendar-NIFTY button (strategy_tag SAFE_CALENDAR). */
  function isSafeCalendar(t) {
    return !!t && String(t.strategy_tag || "").toUpperCase() === "SAFE_CALENDAR" && isCalendarType(t);
  }

  function tradeTypeText(t) {
    return isSafeCalendar(t) ? "Safe Calendar" : typeLabel(t && t.trade_type);
  }

  function vixOneDecimal(value) {
    if (value == null || value === "" || Number.isNaN(Number(value))) return "—";
    return Number(value).toFixed(1);
  }

  /** Active-card VIX: from the trade entry day, up to three sessions. No pre-entry days. */
  function safeVixText(t) {
    var points = t && t.safe_calendar && t.safe_calendar.vix && t.safe_calendar.vix.points;
    if (!points || !points.length) return "—";
    var entry = String((t && t.entry_date) || "").slice(0, 10);
    var kept = [];
    points.forEach(function (p) {
      var day = p && p.date ? String(p.date).slice(0, 10) : "";
      if (entry && day && day < entry) return;
      kept.push(p);
    });
    var vals = kept.slice(-3).map(function (p) { return vixOneDecimal(p && p.value); });
    if (!vals.length || vals.every(function (v) { return v === "—"; })) return "—";
    return vals.join(" - ");
  }

  function liveThenPaper(trades) {
    var live = [];
    var paper = [];
    (trades || []).forEach(function (t) {
      if (t && t.is_paper) paper.push(t);
      else live.push(t);
    });
    return live.concat(paper);
  }

  /** Active tab: live trades first in server order, then paper trades by Trade No, lowest first. */
  function activeOrder(trades) {
    function no(t) {
      return t.trade_no == null ? Infinity : Number(t.trade_no);
    }
    return liveThenPaper(trades).sort(function (a, b) {
      if (!a.is_paper || !b.is_paper) return Number(!!a.is_paper) - Number(!!b.is_paper);
      return no(a) === no(b) ? 0 : no(a) - no(b);
    });
  }

  /** "27 Jan", plus "'27" when it is not the current IST year. */
  function shortExpiry(iso) {
    var day = String(iso || "").slice(0, 10);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return "—";
    var label = Number(day.slice(8, 10)) + " " + MONTHS_SHORT[Number(day.slice(5, 7)) - 1];
    return day.slice(0, 4) === todayISO().slice(0, 4) ? label : label + " '" + day.slice(2, 4);
  }

  /** Calendar header expiry: every leg expiry, e.g. "27 Jan / 24 Feb". Other types keep expiry_date. */
  function tradeExpiryText(t) {
    if (isSafeCalendar(t) && t.safe_calendar && t.safe_calendar.expiry_text) {
      var safe = t.safe_calendar.expiry_text;
      if (Number(t.expired_open_legs) > 0) safe += " · " + t.expired_open_legs + " expired";
      return safe;
    }
    if (isCalendarType(t) && t.expiries && t.expiries.length) {
      var text = t.expiries.map(shortExpiry).join(" / ");
      if (Number(t.expired_open_legs) > 0) text += " · " + t.expired_open_legs + " expired";
      return text;
    }
    return (t && t.expiry_date) || "—";
  }

  function legExpiryText(leg) {
    if (!leg || !leg.leg_expiry_date) return "—";
    if (leg.expired) return shortExpiry(leg.leg_expiry_date) + " · Expired";
    if (leg.exited || leg.dte == null) return shortExpiry(leg.leg_expiry_date);
    return shortExpiry(leg.leg_expiry_date) + " · " + leg.dte + "d";
  }

  function isCryptoInstrument(name) {
    return !!CRYPTO_LOT_QTY[String(name || "").trim().toUpperCase()];
  }

  function cryptoQtyPerLot(name) {
    return CRYPTO_LOT_QTY[String(name || "").trim().toUpperCase()] || null;
  }

  function effectiveLegQty(instrument, lots, fallbackQty) {
    if (fallbackQty != null && fallbackQty !== "" && !Number.isNaN(Number(fallbackQty)) && Number(fallbackQty) > 0) {
      return Number(fallbackQty);
    }
    var n = Number(lots);
    if (!(n > 0)) return null;
    var per = cryptoQtyPerLot(instrument);
    return per != null ? n * per : n;
  }

  function formSizeUnit() {
    var el = $("mloQtyUnit");
    return el && el.value === "qty" ? "qty" : "lots";
  }

  /**
   * Crypto stores lot_size as Delta lots. Equity/index/MCX (including Ladder)
   * store contract units; the Size-as selector converts for display/edit.
   */
  function sizeStoredAsLots(instrument) {
    return isCryptoInstrument(instrument);
  }

  function unitsPerLot(instrument, row) {
    if (isCryptoInstrument(instrument)) return cryptoQtyPerLot(instrument) || 0.001;
    var fromRow = row && Number(row.dataset.contractLot);
    if (fromRow > 0) return fromRow;
    var fromTrade = Number(window.__mloTradeContractLot);
    if (fromTrade > 0) return fromTrade;
    // Unknown contract size: do not invent 1 (would turn "1 lot" into 1 unit).
    return 0;
  }

  /**
   * Convert the size field to the API lot_size value.
   * Crypto: always lots (Qty mode divides by contract size).
   * Equity/index/MCX: Lots → units (lots × contractLot); Qty → units as typed.
   */
  function canonicalFromSizeInput(display, instrument, row, unit) {
    var n = Number(display);
    if (!(n > 0) || Number.isNaN(n)) return null;
    unit = unit || formSizeUnit();
    var upl = unitsPerLot(instrument, row);
    if (sizeStoredAsLots(instrument)) {
      if (unit === "qty" && upl > 0) return Math.max(1, Math.round(n / upl));
      return Math.max(1, Math.round(n));
    }
    if (unit === "lots") {
      if (!(upl > 0)) return null;
      return Math.max(1, Math.round(n * upl));
    }
    return Math.max(1, Math.round(n));
  }

  function sizeInputFromCanonical(canonical, instrument, row, unit) {
    var n = Number(canonical);
    if (!(n > 0) || Number.isNaN(n)) return "";
    unit = unit || formSizeUnit();
    var upl = unitsPerLot(instrument, row);
    if (sizeStoredAsLots(instrument)) {
      if (unit === "qty" && upl > 0) return String(Number((n * upl).toFixed(6)));
      return String(Math.round(n));
    }
    if (unit === "lots") {
      if (!(upl > 0)) return "";
      var lots = n / upl;
      return Math.abs(lots - Math.round(lots)) < 1e-6 ? String(Math.round(lots)) : String(Number(lots.toFixed(4)));
    }
    return String(Math.round(n));
  }

  function legTypeLabel(qualifier) {
    var role = String(qualifier || "").trim().toUpperCase();
    if (role === "MAIN") return "Main";
    if (role === "WING") return "Wing";
    if (role === "ADJ") return "Adj";
    if (role === "EXIT") return "Exit";
    return "—";
  }

  function isLadderType(kind) {
    return String(kind || "").toUpperCase().replace(/[\s-]/g, "_") === "LADDER";
  }

  function lastWeekday(year, month, weekday) {
    var last = new Date(Date.UTC(year, month, 0));
    while (last.getUTCDay() !== weekday) last.setUTCDate(last.getUTCDate() - 1);
    var m = String(last.getUTCMonth() + 1).padStart(2, "0");
    var d = String(last.getUTCDate()).padStart(2, "0");
    return last.getUTCFullYear() + "-" + m + "-" + d;
  }

  function nextMonth(year, monthIndex) {
    return monthIndex === 11 ? [year + 1, 0] : [year, monthIndex + 1];
  }

  // Client preview. Server /expiry is the source of truth (NSE holiday shift + MCX master).
  // JS weekday: Sun=0 … Tue=2, Thu=4. Step one month at a time until DTE from IST today is 40+.
  var MIN_DTE = 40;

  function clientExpiry(entryIso, instrument) {
    var p = String(entryIso || "").split("-");
    if (p.length < 3) return "";
    var y = +p[0];
    var m = +p[1] - 1;
    var mcx = (instruments.commodities || []).indexOf(String(instrument || "").toUpperCase()) >= 0;
    var weekday = mcx ? 4 : 2;
    var exp = lastWeekday(y, m + 1, weekday);
    if (entryIso > exp) {
      var nm = nextMonth(y, m);
      exp = lastWeekday(nm[0], nm[1] + 1, weekday);
    }
    var today = todayISO();
    for (var i = 0; i < 24 && dayDiff(today, exp) < MIN_DTE; i++) {
      var parts = exp.split("-");
      var nxt = nextMonth(+parts[0], +parts[1] - 1);
      exp = lastWeekday(nxt[0], nxt[1] + 1, weekday);
    }
    return exp;
  }

  /** Monthly expiry `offset` months after `fromIso` (client preview; the server snaps to the listed date). */
  function monthlyExpiryAfter(fromIso, instrument, offset) {
    var p = String(fromIso || "").split("-");
    if (p.length < 3 || !(offset > 0)) return fromIso || "";
    var mcx = (instruments.commodities || []).indexOf(String(instrument || "").toUpperCase()) >= 0;
    var weekday = mcx ? 4 : 2;
    var y = +p[0];
    var m = +p[1] - 1;
    for (var i = 0; i < offset; i++) {
      var nm = nextMonth(y, m);
      y = nm[0];
      m = nm[1];
    }
    return lastWeekday(y, m + 1, weekday);
  }

  function setBanner(msg) {
    var el = $("mloBanner");
    if (!msg) { el.hidden = true; el.textContent = ""; el.classList.remove("mlo-banner-adj"); return; }
    el.hidden = false;
    el.textContent = msg;
  }

  function setAdjBanner(show) {
    var el = $("mloAdjBanner");
    if (!el) return;
    el.hidden = !show;
  }

  function fmtRatio(n) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    return Number(n).toFixed(2);
  }

  function normalizeTradeType(t) {
    return String((t && t.trade_type != null ? t.trade_type : t) || "")
      .toUpperCase()
      .replace(/[\s-]/g, "_");
  }

  function isStraddle(t) {
    return normalizeTradeType(t) === "STRADDLE";
  }

  /** Straddle and Short Strangle share LTP-ratio UI and 3× adjustment alerts. */
  function isRatioTrade(t) {
    var kind = normalizeTradeType(t);
    return kind === "STRADDLE" || kind === "SHORT_STRANGLE";
  }

  function legIsExited(leg) {
    return !!(leg && leg.exit_price != null && leg.exit_price !== "" && leg.exit_time);
  }

  function exitClockText(iso) {
    var parts = clockParts(iso);
    return parts ? formatClock(parts.hour, parts.minute) : "";
  }

  function setSyncBanner(msg, isError) {
    var el = $("mloSyncBanner");
    if (!msg) { el.hidden = true; el.textContent = ""; el.classList.remove("is-error"); return; }
    el.hidden = false;
    el.classList.toggle("is-error", !!isError);
    el.textContent = msg;
  }

  function countPhrase(n, singular, plural) {
    var value = Number(n) || 0;
    return value + " " + (value === 1 ? singular : plural);
  }

  function syncSummary(data) {
    var parts = [
      countPhrase(data.new_legs, "new leg", "new legs"),
      countPhrase(data.new_trades, "new trade created", "new trades created"),
      countPhrase(data.orphans, "orphan flagged", "orphans flagged"),
      countPhrase(data.duplicates_skipped, "duplicate skipped", "duplicates skipped"),
    ];
    if (data.skipped_no_lot) parts.push(countPhrase(data.skipped_no_lot, "skipped (no lot)", "skipped (no lot)"));
    if (data.skipped_unmapped) parts.push(countPhrase(data.skipped_unmapped, "skipped (unmapped)", "skipped (unmapped)"));
    if (data.master_empty) parts.push("instrument master had no index option contracts");
    var text = parts.join(", ") + ".";
    if (data.note) text += " " + String(data.note);
    return text;
  }

  function minForType() {
    if ($("mloType").value === "UNCLASSIFIED") return 1;
    return MIN_LEGS[$("mloType").value] || 2;
  }

  function typeTemplate(kind) {
    if (kind === "LADDER") return [];
    if (kind === "IRON_FLY" || kind === "IRON_CONDOR") {
      return [
        { qualifier: "MAIN", option_type: "CE" },
        { qualifier: "MAIN", option_type: "PE" },
        { qualifier: "WING", option_type: "CE" },
        { qualifier: "WING", option_type: "PE" },
      ];
    }
    if (kind === "STRADDLE" || kind === "SHORT_STRANGLE") {
      return [
        { qualifier: "MAIN", option_type: "CE" },
        { qualifier: "MAIN", option_type: "PE" },
      ];
    }
    if (kind === "CALENDAR") {
      // Sell the near Main on the default expiry, buy the far Main one month later. Every field stays editable.
      return [
        { qualifier: "MAIN", option_type: "CE", side: "SELL", expiry_offset: 0 },
        { qualifier: "MAIN", option_type: "CE", side: "BUY", expiry_offset: 1 },
      ];
    }
    return [];
  }

  function refreshTypeChrome() {
    var lbl = $("mloExpiryLbl");
    if (lbl) lbl.textContent = isCalendarType($("mloType").value) ? "Default leg expiry" : "Expiry";
  }

  function applyTypeTemplate() {
    if (mode !== "new") return;
    refreshTypeChrome();
    if (isLadderType($("mloType").value)) {
      var existing = $("mloLegs").querySelectorAll(".mlo-leg");
      var untouched = true;
      existing.forEach(function (row) {
        var entry = row.querySelector('[data-f="entry_price"]');
        var strike = row.querySelector('[data-f="strike_price"]');
        if (row.dataset.id || (entry && entry.value) || (strike && strike.value)) untouched = false;
      });
      if (untouched) {
        $("mloLegs").innerHTML = "";
        addLeg({ side: "BUY", qualifier: "MAIN" });
      }
      refreshSaveGate();
      return;
    }
    var slots = typeTemplate($("mloType").value);
    while (legCount() < slots.length) addLeg(null);
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    slots.forEach(function (slot, i) {
      var row = rows[i];
      if (!row) return;
      var role = row.querySelector('[data-f="qualifier"]');
      var right = row.querySelector('[data-f="option_type"]');
      var side = row.querySelector('[data-f="side"]');
      if (role) role.value = slot.qualifier;
      if (right) right.value = slot.option_type;
      if (side && slot.side) side.value = slot.side;
    });
    rows.forEach(function (row, i) {
      var exp = row.querySelector('[data-f="leg_expiry_date"]');
      if (!exp || exp.dataset.touched) return;
      var offset = slots[i] && slots[i].expiry_offset;
      if (offset > 0) exp.dataset.monthOffset = String(offset);
      else delete exp.dataset.monthOffset;
    });
    syncLegExpiries();
    refreshSaveGate();
  }

  function legCount() {
    return $("mloLegs").querySelectorAll(".mlo-leg").length;
  }

  function visibleLegCount() {
    var n = 0;
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      if (!rowIsBlankExitSlot(row)) n++;
    });
    return n;
  }

  function refreshSaveGate() {
    var under = visibleLegCount() < minForType();
    $("mloSave").disabled = under;
    $("mloSave").title = under ? "Need at least " + minForType() + " legs" : "";
    var closeBtn = $("mloCloseTrade");
    if (!closeBtn.hidden) {
      closeBtn.disabled = isLadderType($("mloType").value) ? !ladderHasExitedExitLeg() : !allLegsExited();
    }
    refreshLadderRowPnls();
    refreshDte();
    scheduleModalPayoff();
  }

  /** Distinct expiries typed on open (not exited) leg rows, sorted. */
  function formLegExpiries(openOnly) {
    var seen = {};
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      if (rowIsBlankExitSlot(row)) return;
      if (openOnly && row.closest(".mlo-leg-wrap.is-exited")) return;
      var el = row.querySelector('[data-f="leg_expiry_date"]');
      var exp = el && /^\d{4}-\d{2}-\d{2}$/.test(el.value) ? el.value : "";
      if (exp) seen[exp] = true;
    });
    return Object.keys(seen).sort();
  }

  function refreshDte() {
    var today = todayISO();
    if (isCalendarType($("mloType").value)) {
      var days = formLegExpiries(true).map(function (exp) { return dayDiff(today, exp); })
        .filter(function (d) { return d != null && d >= 0; });
      $("mloDte").textContent = days.length ? "DTE " + days.join(" / ") : "DTE —";
      return;
    }
    var exp = $("mloExpiry").value;
    var single = dayDiff(today, exp);
    $("mloDte").textContent = single == null ? "DTE —" : "DTE " + single;
  }

  function clockParts(iso) {
    if (!iso) return null;
    var d = new Date(iso);
    if (!Number.isNaN(d.getTime())) {
      var bag = {};
      new Intl.DateTimeFormat("en-GB", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
      }).formatToParts(d).forEach(function (part) { bag[part.type] = part.value; });
      var hour = Number(bag.hour);
      if (hour === 24) hour = 0;
      return {
        date: bag.year + "-" + bag.month + "-" + bag.day,
        hour: hour,
        minute: Number(bag.minute),
      };
    }
    var match = String(iso).match(/(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2})/);
    if (!match) return null;
    return { date: match[1], hour: Number(match[2]), minute: Number(match[3]) };
  }

  function dateField(name, value, placeholder) {
    var shown = value ? ' value="' + esc(value) + '"' : "";
    var typ = value ? "date" : "text";
    return '<input data-f="' + name + '" data-ph="' + esc(placeholder) + '" type="' + typ +
      '" placeholder="' + esc(placeholder) + '" aria-label="' + esc(placeholder) + '" required' + shown + ">";
  }

  function bindDateField(inp) {
    function show() {
      inp.type = inp.value ? "date" : "text";
    }
    inp.addEventListener("focus", function () { inp.type = "date"; });
    inp.addEventListener("blur", show);
  }

  function bindClockField(inp) {
    inp.addEventListener("blur", function () {
      var shown = normalizeClock(inp.value);
      if (shown) inp.value = shown;
    });
  }

  function ladderRowRole(row) {
    var role = row && row.querySelector('[data-f="qualifier"]');
    return role ? String(role.value || "").toUpperCase() : "";
  }

  function ladderSignedPnl(mainSide, entry, mark, qty) {
    if (entry == null || mark == null || mark === "" || !(Number(qty) > 0)) return null;
    var px = Number(mark);
    var basis = Number(entry);
    if (Number.isNaN(px) || Number.isNaN(basis)) return null;
    if (String(mainSide || "").toUpperCase() === "SELL") return (basis - px) * Number(qty);
    return (px - basis) * Number(qty);
  }

  function ladderAnchorFromForm() {
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    var inst = String($("mloInstrument").value || "").trim().toUpperCase();
    var first = null;
    for (var i = 0; i < rows.length; i++) {
      if (rowIsBlankExitSlot(rows[i])) continue;
      if (ladderRowRole(rows[i]) === "EXIT") continue;
      var sideEl = rows[i].querySelector('[data-f="side"]');
      var entryEl = rows[i].querySelector('[data-f="entry_price"]');
      var lotEl = rows[i].querySelector('[data-f="lot_size"]');
      var rightEl = rows[i].querySelector('[data-f="option_type"]');
      var strikeEl = rows[i].querySelector('[data-f="strike_price"]');
      var entry = entryEl && String(entryEl.value).trim() !== "" ? Number(entryEl.value) : null;
      var qty = lotEl && String(lotEl.value).trim() !== ""
        ? (canonicalFromSizeInput(lotEl.value, inst, rows[i]) || 0)
        : 0;
      var found = {
        side: sideEl ? String(sideEl.value).toUpperCase() : "",
        entry: entry,
        qty: qty,
        ltp: rows[i].dataset.ltp != null && rows[i].dataset.ltp !== "" ? Number(rows[i].dataset.ltp) : null,
        option_type: rightEl ? rightEl.value : "",
        strike_price: strikeEl && strikeEl.value !== "" ? Number(strikeEl.value) : null,
      };
      if (!first) first = found;
      if (found.side === "BUY" && entry != null) return found;
    }
    return first;
  }

  function refreshLadderRowPnls() {
    if (!$("mloType") || !isLadderType($("mloType").value)) return;
    var inst = String($("mloInstrument").value || "").trim().toUpperCase();
    var anchor = ladderAnchorFromForm();
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      var pnlEl = row.querySelector("[data-ladder-pnl]");
      if (!pnlEl) return;
      var isExit = ladderRowRole(row) === "EXIT";
      if (!isExit) {
        pnlEl.hidden = true;
        pnlEl.textContent = "";
        return;
      }
      var pxEl = row.querySelector('[data-f="exit_price"]');
      var lotEl = row.querySelector('[data-f="lot_size"]');
      var px = pxEl ? pxEl.value.trim() : "";
      var qty = lotEl && lotEl.value.trim() !== ""
        ? (canonicalFromSizeInput(lotEl.value, inst, row) || 0)
        : 0;
      var pnl = px === "" || !anchor ? null : ladderSignedPnl(anchor.side, anchor.entry, px, qty);
      pnlEl.hidden = false;
      pnlEl.textContent = money(pnl, inst);
      pnlEl.className = "mlo-leg-realized " + pnlClass(pnl);
    });
  }

  function ladderFormLivePnl() {
    var inst = String($("mloInstrument").value || "").trim().toUpperCase();
    var anchor = ladderAnchorFromForm();
    if (!anchor || anchor.entry == null) return null;
    var filled = 0;
    var total = 0;
    var any = false;
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      if (ladderRowRole(row) !== "EXIT") return;
      var pxEl = row.querySelector('[data-f="exit_price"]');
      var lotEl = row.querySelector('[data-f="lot_size"]');
      if (!pxEl || pxEl.value.trim() === "") return;
      var qty = lotEl && lotEl.value.trim() !== ""
        ? (canonicalFromSizeInput(lotEl.value, inst, row) || 0)
        : 0;
      var pnl = ladderSignedPnl(anchor.side, anchor.entry, pxEl.value, qty);
      if (pnl == null) return;
      total += pnl;
      filled += qty;
      any = true;
    });
    var remain = (Number(anchor.qty) || 0) - filled;
    if (remain > 0 && anchor.ltp != null && !Number.isNaN(Number(anchor.ltp))) {
      var openPnl = ladderSignedPnl(anchor.side, anchor.entry, anchor.ltp, remain);
      if (openPnl != null) {
        total += openPnl;
        any = true;
      }
    }
    return any ? total : null;
  }

  function ladderPayoffLegs(legs) {
    var list = legs || [];
    var anchor = null;
    for (var i = 0; i < list.length; i++) {
      if (String(list[i].qualifier || "").toUpperCase() === "EXIT") continue;
      if (!anchor) anchor = list[i];
      if (String(list[i].side || "").toUpperCase() === "BUY") {
        anchor = list[i];
        break;
      }
    }
    if (!anchor) return list;
    var entry = Number(anchor.entry_price);
    var side = String(anchor.side || "BUY").toUpperCase();
    var filled = 0;
    var out = [];
    for (var j = 0; j < list.length; j++) {
      var leg = list[j];
      if (String(leg.qualifier || "").toUpperCase() !== "EXIT") continue;
      if (leg.exit_price == null || leg.exit_price === "") continue;
      var qty = Number(leg.lot_size) || 0;
      filled += qty;
      out.push({
        side: side,
        option_type: anchor.option_type,
        strike_price: anchor.strike_price,
        entry_price: entry,
        lot_size: qty,
        exit_price: Number(leg.exit_price),
        exit_time: leg.exit_time || "set",
      });
    }
    var remain = (Number(anchor.lot_size) || 0) - filled;
    if (remain > 0) {
      out.unshift({
        side: side,
        option_type: anchor.option_type,
        strike_price: anchor.strike_price,
        entry_price: entry,
        lot_size: remain,
        exit_price: null,
        exit_time: null,
      });
    }
    return out;
  }

  function applyLadderLegChrome(shell, wrap) {
    var ladder = isLadderType($("mloType").value);
    var isExit = ladder && ladderRowRole(wrap) === "EXIT";
    shell.classList.toggle("is-ladder-exit", isExit);
    shell.classList.toggle("is-ladder-main", ladder && !isExit);
    wrap.classList.toggle("is-ladder-exit", isExit);
    wrap.classList.toggle("is-ladder-main", ladder && !isExit);
    var entry = wrap.querySelector('[data-f="entry_price"]');
    var entryClock = wrap.querySelector('[data-f="entry_clock"]');
    var exitPx = wrap.querySelector('[data-f="exit_price"].mlo-ladder-px');
    var exitClock = wrap.querySelector('[data-f="exit_clock"].mlo-ladder-px');
    var panel = shell.querySelector(".mlo-leg-exit-panel");
    var exitBtn = wrap.querySelector(".mlo-leg-exit-btn");
    if (exitBtn) exitBtn.hidden = ladder;
    if (!ladder) {
      shell.classList.remove("is-ladder-main", "is-ladder-exit");
      wrap.classList.remove("is-ladder-main", "is-ladder-exit");
      if (entry) entry.hidden = false;
      if (entryClock) entryClock.hidden = false;
      if (exitPx) exitPx.hidden = true;
      if (exitClock) exitClock.hidden = true;
      return;
    }
    if (panel) panel.hidden = true;
    if (isExit) {
      if (exitPx && entry && String(exitPx.value).trim() === "" && String(entry.value).trim() !== "") {
        exitPx.value = entry.value;
      }
      if (exitClock && entryClock && String(exitClock.value).trim() === "" && String(entryClock.value).trim() !== "") {
        exitClock.value = entryClock.value;
      }
      if (entry) {
        entry.required = false;
        entry.hidden = true;
        entry.value = "";
      }
      if (entryClock) {
        entryClock.required = false;
        entryClock.hidden = true;
      }
      if (exitPx) {
        exitPx.hidden = false;
        exitPx.required = false;
        exitPx.placeholder = "Exit price";
        exitPx.setAttribute("aria-label", "Exit price");
      }
      if (exitClock) {
        exitClock.hidden = false;
        exitClock.required = false;
        exitClock.placeholder = "Time";
        exitClock.setAttribute("aria-label", "Exit time");
      }
    } else {
      if (entry) {
        entry.hidden = false;
        entry.required = wrap.dataset.exitSlot !== "1";
      }
      if (entryClock) {
        entryClock.hidden = false;
        entryClock.required = wrap.dataset.exitSlot !== "1";
      }
      if (exitPx) {
        exitPx.value = "";
        exitPx.required = false;
        exitPx.hidden = true;
      }
      if (exitClock) {
        exitClock.value = "";
        exitClock.required = false;
        exitClock.hidden = true;
      }
    }
  }

  function legCard(leg, exitMode) {
    var shell = document.createElement("div");
    shell.className = "mlo-leg-wrap";
    var wrap = document.createElement("div");
    wrap.className = "mlo-leg";
    if (leg && leg.id) wrap.dataset.id = leg.id;
    var ladder = isLadderType($("mloType").value);
    var ladderExit = ladder && leg && String(leg.qualifier || "").toUpperCase() === "EXIT";
    var exited = !exitMode && !ladder && legIsExited(leg);
    if (exited) shell.classList.add("is-exited");
    // A Calendar near leg past its expiry stays open until its settlement exit is recorded.
    var expiredOpen = !exitMode && !exited && isCalendarType($("mloType").value) && !!(leg && leg.expired);
    var entryClock = clockParts(leg && leg.entry_time);
    var entryText = entryClock ? formatClock(entryClock.hour, entryClock.minute) : DEFAULT_CLOCK;
    var exit = "";
    var ladderExitPx = "";
    var ladderExitClock = "";
    if (ladder) {
      var exitShown = "";
      var exitClockShown = "";
      if (ladderExit) {
        if (leg.exit_price != null && leg.exit_price !== "") exitShown = leg.exit_price;
        else if (leg.entry_price != null) exitShown = leg.entry_price;
        var exitSrc = clockParts(leg.exit_time) || (leg.exit_price == null ? clockParts(leg.entry_time) : null);
        exitClockShown = exitSrc ? formatClock(exitSrc.hour, exitSrc.minute) : DEFAULT_CLOCK;
      }
      ladderExitPx = '<input class="mlo-ladder-px" data-f="exit_price" type="number" min="0" step="0.01" placeholder="Exit price" aria-label="Exit price" value="' + esc(exitShown) + '">';
      ladderExitClock = '<input class="mlo-ladder-px" data-f="exit_clock" type="text" placeholder="Time" aria-label="Exit time" value="' + esc(exitClockShown) + '">';
    } else if (exitMode) {
      var exitClock = clockParts(leg && leg.exit_time);
      var exitDate = exitClock ? exitClock.date : todayISO();
      var exitText = exitClock ? formatClock(exitClock.hour, exitClock.minute) : DEFAULT_CLOCK;
      exit = '<input data-f="exit_price" type="number" min="0" step="0.01" placeholder="Exit price" aria-label="Exit price" value="' + esc(leg && leg.exit_price != null ? leg.exit_price : "") + '">' +
        dateField("exit_date", exitDate, "Exit date") +
        '<input data-f="exit_clock" type="text" placeholder="Time" aria-label="Exit time" value="' + esc(exitText) + '" required>';
    } else if (exited) {
      var doneClock = clockParts(leg.exit_time);
      var doneDate = doneClock ? doneClock.date : todayISO();
      var doneText = doneClock ? formatClock(doneClock.hour, doneClock.minute) : DEFAULT_CLOCK;
      exit = '<input data-f="exit_price" type="hidden" value="' + esc(leg.exit_price) + '">' +
        '<input data-f="exit_date" type="hidden" value="' + esc(doneDate) + '">' +
        '<input data-f="exit_clock" type="hidden" value="' + esc(doneText) + '">' +
        '<span class="mlo-leg-realized ' + pnlClass(leg.leg_pnl) + '">' +
          esc(money(leg.leg_pnl, $("mloInstrument").value)) + "</span>";
    }
    var exitBtn = (!ladder && !exitMode && !exited)
      ? '<button type="button" class="mlo-icon-btn mlo-leg-exit-btn" aria-label="Exit leg"><i class="fas fa-right-from-bracket" aria-hidden="true"></i></button>'
      : "";
    var ladderPnl = ladder ? '<span class="mlo-leg-realized" data-ladder-pnl hidden></span>' : "";
    wrap.innerHTML =
      '<select data-f="qualifier" aria-label="Qualifier"><option value="" hidden>Role</option><option value="MAIN">Main</option><option value="WING">Wing</option><option value="ADJ">Adj</option><option value="EXIT">Exit</option></select>' +
      '<select data-f="side" aria-label="Side" required><option value="" hidden>Side</option><option>BUY</option><option>SELL</option></select>' +
      '<select data-f="option_type" aria-label="Type" required><option value="" hidden>Type</option><option>CE</option><option>PE</option></select>' +
      '<input data-f="strike_price" type="number" min="0" step="0.01" placeholder="Strike" aria-label="Strike" required>' +
      dateField("leg_expiry_date", "", "Expiry") +
      '<input data-f="entry_price" type="number" min="0" step="0.01" placeholder="Entry price" aria-label="Entry price" required>' +
      ladderExitPx +
      '<input data-f="lot_size" type="number" min="0" step="any" placeholder="Lots" aria-label="Lots">' +
      '<input data-f="entry_clock" type="text" placeholder="Time" aria-label="Time" value="' + esc(entryText) + '" required>' +
      ladderExitClock +
      exit +
      ladderPnl +
      (expiredOpen
        ? '<span class="mlo-leg-expired-tag" title="Expiry has passed. Record the settlement exit for this leg.">Expired</span>'
        : "") +
      exitBtn +
      '<button type="button" class="mlo-icon-btn mlo-remove" aria-label="Remove leg"><i class="fas fa-trash" aria-hidden="true"></i></button>';
    if (leg && leg.exit_slot) wrap.dataset.exitSlot = "1";
    var role = wrap.querySelector('[data-f="qualifier"]');
    if (leg && leg.qualifier) role.value = String(leg.qualifier).toUpperCase();
    var sideEl = wrap.querySelector('[data-f="side"]');
    sideEl.value = (leg && leg.side) || "SELL";
    sideEl.addEventListener("change", function () { sideEl.dataset.userSet = "1"; });
    role.addEventListener("change", function () {
      applyLadderLegChrome(shell, wrap);
      refreshSaveGate();
    });
    wrap.querySelector('[data-f="option_type"]').value = (leg && leg.option_type) || "CE";
    wrap.querySelector('[data-f="strike_price"]').value = leg && leg.strike_price != null ? leg.strike_price : "";
    var expiryInp = wrap.querySelector('[data-f="leg_expiry_date"]');
    expiryInp.value = (leg && leg.leg_expiry_date) || $("mloExpiry").value || "";
    if (expiryInp.value) expiryInp.type = "date";
    var entryValue = leg && leg.entry_price != null ? leg.entry_price : "";
    if (ladderExit && (leg.exit_price == null || leg.exit_price === "")) entryValue = "";
    wrap.querySelector('[data-f="entry_price"]').value = entryValue;
    if (leg && leg.ltp != null && leg.ltp !== "") wrap.dataset.ltp = String(leg.ltp);
    var lotInp = wrap.querySelector('[data-f="lot_size"]');
    var instName = String($("mloInstrument").value || "").trim().toUpperCase();
    if (leg && leg.lot_size) {
      wrap.dataset.canonicalLot = String(leg.lot_size);
      wrap.dataset.lotSize = String(leg.lot_size);
      if (isCryptoInstrument(instName)) {
        wrap.dataset.contractLot = String(cryptoQtyPerLot(instName));
      } else if (leg.contract_lot_size && Number(leg.contract_lot_size) > 0) {
        wrap.dataset.contractLot = String(leg.contract_lot_size);
      } else if (leg.contract_qty_per_lot && Number(leg.contract_qty_per_lot) > 0) {
        wrap.dataset.contractLot = String(leg.contract_qty_per_lot);
      }
      // Prefer lots when painting Edit/Exit. If contractLot is still unknown for
      // equity non-ladder, leave blank until ensureFormLots resolves it so we
      // never show units (65) as if they were lots.
      if (sizeStoredAsLots(instName) || Number(wrap.dataset.contractLot) > 0) {
        lotInp.value = sizeInputFromCanonical(leg.lot_size, instName, wrap, "lots");
      } else {
        lotInp.value = "";
      }
      lotInp.dataset.auto = "1";
    }
    refreshLotFieldHint(lotInp);
    lotInp.addEventListener("input", function () {
      lotInp.dataset.auto = "";
      var inst = String($("mloInstrument").value || "").trim().toUpperCase();
      var canonical = canonicalFromSizeInput(lotInp.value, inst, wrap);
      if (canonical != null) {
        wrap.dataset.canonicalLot = String(canonical);
        wrap.dataset.lotSize = String(canonical);
      }
    });
    wrap.querySelectorAll("input[data-ph]").forEach(bindDateField);
    wrap.querySelectorAll('[data-f="entry_clock"], [data-f="exit_clock"]').forEach(bindClockField);
    if (leg && leg.lot_size) wrap.dataset.lotSize = String(leg.lot_size);
    if (leg && leg.leg_expiry_date) expiryInp.dataset.touched = "1";
    expiryInp.addEventListener("input", function () { expiryInp.dataset.touched = "1"; });
    wrap.querySelector(".mlo-remove").addEventListener("click", function () {
      shell.remove();
      refreshSaveGate();
    });
    if (wrap.dataset.exitSlot === "1") {
      wrap.querySelectorAll("[required]").forEach(function (inp) { inp.required = false; });
    }
    if (exited) {
      wrap.querySelectorAll("input, select").forEach(function (inp) {
        if (inp.type === "hidden") return;
        inp.disabled = true;
      });
    } else {
      wrap.querySelectorAll("input, select").forEach(function (inp) {
        inp.addEventListener("input", refreshSaveGate);
        inp.addEventListener("change", refreshSaveGate);
      });
    }
    shell.appendChild(wrap);
    applyLadderLegChrome(shell, wrap);
    if (!ladder && !exitMode && !exited) {
      var panel = document.createElement("div");
      panel.className = "mlo-leg-exit-panel";
      panel.hidden = true;
      var panelPx = expiredOpen && leg.ltp != null ? leg.ltp : "";
      var panelDay = expiredOpen && leg.leg_expiry_date ? leg.leg_expiry_date : todayISO();
      var panelClock = expiredOpen ? "03:30 PM" : DEFAULT_CLOCK;
      panel.innerHTML =
        '<input data-panel="exit_price" type="number" min="0" step="0.01" placeholder="Exit price" aria-label="Exit price" value="' + esc(panelPx) + '">' +
        '<input data-panel="exit_date" type="date" aria-label="Exit date" value="' + esc(panelDay) + '">' +
        '<input data-panel="exit_clock" type="text" placeholder="Time" aria-label="Exit time" value="' + esc(panelClock) + '">' +
        '<button type="button" class="mlo-btn so-modal-btn primary mlo-leg-exit-submit">Submit</button>';
      panel.querySelector('[data-panel="exit_clock"]').addEventListener("blur", function () {
        var shown = normalizeClock(this.value);
        if (shown) this.value = shown;
      });
      wrap.querySelector(".mlo-leg-exit-btn").addEventListener("click", function () {
        panel.hidden = !panel.hidden;
      });
      panel.querySelector(".mlo-leg-exit-submit").addEventListener("click", function () {
        submitPerLegExit(shell, wrap, panel);
      });
      shell.appendChild(panel);
    }
    return shell;
  }

  async function submitPerLegExit(shell, wrap, panel) {
    if (!editingId || mode !== "edit") {
      showFormError("Open Edit to exit a single leg");
      return;
    }
    var pxEl = panel.querySelector('[data-panel="exit_price"]');
    var dayEl = panel.querySelector('[data-panel="exit_date"]');
    var clockEl = panel.querySelector('[data-panel="exit_clock"]');
    var px = pxEl ? pxEl.value.trim() : "";
    var day = dayEl ? dayEl.value.trim() : "";
    var clock = clockEl ? clockEl.value.trim() : "";
    if (px === "" || Number(px) < 0 || !day || !parseClock(clock)) {
      showFormError("Exit needs a price, date, and time like 03:10 PM");
      return;
    }
    var clockErr = legClockError();
    if (clockErr) {
      showFormError(clockErr);
      return;
    }
    var roleErr = qualifierError();
    if (roleErr) {
      showFormError(roleErr);
      return;
    }
    // Stash exit onto this leg row so readLegs picks it up, then PUT (trade stays ACTIVE).
    var hiddenPx = wrap.querySelector('[data-f="exit_price"]');
    var hiddenDay = wrap.querySelector('[data-f="exit_date"]');
    var hiddenClock = wrap.querySelector('[data-f="exit_clock"]');
    if (!hiddenPx) {
      hiddenPx = document.createElement("input");
      hiddenPx.type = "hidden";
      hiddenPx.setAttribute("data-f", "exit_price");
      wrap.appendChild(hiddenPx);
    }
    if (!hiddenDay) {
      hiddenDay = document.createElement("input");
      hiddenDay.type = "hidden";
      hiddenDay.setAttribute("data-f", "exit_date");
      wrap.appendChild(hiddenDay);
    }
    if (!hiddenClock) {
      hiddenClock = document.createElement("input");
      hiddenClock.type = "hidden";
      hiddenClock.setAttribute("data-f", "exit_clock");
      wrap.appendChild(hiddenClock);
    }
    hiddenPx.value = px;
    hiddenDay.value = day;
    hiddenClock.value = normalizeClock(clock) || clock;
    showFormError("");
    try {
      var body = payload();
      var data = await api("/trades/" + editingId, { method: "PUT", body: JSON.stringify(body) });
      openModal("edit", data.trade);
      await reloadCurrent();
    } catch (e) {
      showFormError(saveErrorText(e, "Could not save this leg exit. Check the legs and try again."));
    }
  }

  function toLocal(iso) {
    var parts = clockParts(iso);
    if (!parts) return "";
    return parts.date + " " + formatClock(parts.hour, parts.minute);
  }

  function addLeg(leg) {
    $("mloLegs").appendChild(legCard(leg, mode === "exit"));
    refreshSaveGate();
  }

  function rowIsBlankExitSlot(row) {
    if (!row || row.getAttribute("data-exit-slot") !== "1") return false;
    var entry = row.querySelector('[data-f="entry_price"]');
    var exitPx = row.querySelector('[data-f="exit_price"]');
    var exitBlank = !exitPx || String(exitPx.value).trim() === "";
    if (isLadderType($("mloType").value) && ladderRowRole(row) === "EXIT") return exitBlank;
    var entryBlank = !entry || String(entry.value).trim() === "";
    return entryBlank && exitBlank;
  }

  function ladderHasExitedExitLeg() {
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    for (var i = 0; i < rows.length; i++) {
      if (rowIsBlankExitSlot(rows[i])) continue;
      if (ladderRowRole(rows[i]) !== "EXIT") continue;
      var px = rows[i].querySelector('[data-f="exit_price"]');
      var clock = rows[i].querySelector('[data-f="exit_clock"]');
      if (px && clock && px.value !== "" && parseClock(clock.value)) return true;
    }
    return false;
  }

  function allLegsExited() {
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    if (!rows.length) return false;
    for (var i = 0; i < rows.length; i++) {
      var px = rows[i].querySelector('[data-f="exit_price"]');
      var day = rows[i].querySelector('[data-f="exit_date"]');
      var clock = rows[i].querySelector('[data-f="exit_clock"]');
      if (!px || !day || !clock) return false;
      if (px.value === "" || !day.value || !parseClock(clock.value)) return false;
    }
    return true;
  }

  function readLegs() {
    var rows = Array.prototype.filter.call($("mloLegs").querySelectorAll(".mlo-leg"), function (row) {
      return !rowIsBlankExitSlot(row);
    });
    return rows.map(function (row) {
      function val(name) {
        var el = row.querySelector('[data-f="' + name + '"]');
        return el ? el.value : "";
      }
      var ladder = isLadderType($("mloType").value);
      var role = String(val("qualifier") || "").toUpperCase();
      var leg = {
        qualifier: val("qualifier") || null,
        side: val("side"),
        option_type: val("option_type"),
        strike_price: Number(val("strike_price")),
        leg_expiry_date: val("leg_expiry_date"),
      };
      var lotRaw = val("lot_size").trim();
      if (lotRaw !== "" && !Number.isNaN(Number(lotRaw))) {
        var inst = String($("mloInstrument").value || "").trim().toUpperCase();
        var canonical = canonicalFromSizeInput(lotRaw, inst, row);
        if (canonical != null) leg.lot_size = canonical;
      }
      if (row.dataset.id) leg.id = row.dataset.id;
      if (ladder && role === "EXIT") {
        // The price and clock on an Exit row are the exit. There is no second entry.
        var exitPx = val("exit_price");
        if (exitPx !== "") {
          leg.exit_price = Number(exitPx);
          leg.exit_time = composeClock($("mloEntryDate").value, val("exit_clock")) || null;
        } else {
          leg.exit_price = null;
          leg.exit_time = null;
        }
        return leg;
      }
      leg.entry_price = Number(val("entry_price"));
      leg.entry_time = composeClock($("mloEntryDate").value, val("entry_clock"));
      if (ladder) {
        leg.exit_price = null;
        leg.exit_time = null;
        return leg;
      }
      var exitPx = val("exit_price");
      var exitDay = val("exit_date");
      if (exitPx !== "") {
        leg.exit_price = Number(exitPx);
        leg.exit_time = composeClock(exitDay, val("exit_clock")) || null;
      } else {
        leg.exit_price = null;
        leg.exit_time = null;
      }
      return leg;
    });
  }

  function legClockError() {
    var ladder = isLadderType($("mloType").value);
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    for (var i = 0; i < rows.length; i++) {
      if (rowIsBlankExitSlot(rows[i])) continue;
      if (ladder && ladderRowRole(rows[i]) === "EXIT") {
        var exitPx = rows[i].querySelector('[data-f="exit_price"]');
        var exitClock = rows[i].querySelector('[data-f="exit_clock"]');
        if (exitPx && exitPx.value !== "" && exitClock && !parseClock(exitClock.value)) {
          return "Exit time must look like 03:10 PM";
        }
        continue;
      }
      var entry = rows[i].querySelector('[data-f="entry_clock"]');
      if (!entry || !parseClock(entry.value)) return "Time must look like 03:10 PM";
      if (ladder) continue;
      var otherPx = rows[i].querySelector('[data-f="exit_price"]');
      var otherClock = rows[i].querySelector('[data-f="exit_clock"]');
      if (otherPx && otherPx.value !== "" && otherClock && !parseClock(otherClock.value)) {
        return "Exit time must look like 03:10 PM";
      }
    }
    return "";
  }

  function legEntryError() {
    var ladder = isLadderType($("mloType").value);
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    for (var i = 0; i < rows.length; i++) {
      if (rowIsBlankExitSlot(rows[i])) continue;
      if (ladder && ladderRowRole(rows[i]) === "EXIT") continue;
      var entry = rows[i].querySelector('[data-f="entry_price"]');
      if (!entry || String(entry.value).trim() === "") return "Each leg needs an entry price";
    }
    return "";
  }

  function qualifierError() {
    var rows = $("mloLegs").querySelectorAll(".mlo-leg");
    for (var i = 0; i < rows.length; i++) {
      if (rowIsBlankExitSlot(rows[i])) continue;
      var role = rows[i].querySelector('[data-f="qualifier"]');
      if (role && role.value) continue;
      if (rows[i].dataset.id) continue;
      return "Each new leg needs Main, Wing, Adj, or Exit";
    }
    return "";
  }

  function firstBuyLeg(legs) {
    var first = null;
    for (var i = 0; i < (legs || []).length; i++) {
      var leg = legs[i];
      if (String(leg.side || "").toUpperCase() !== "BUY") continue;
      if (String(leg.qualifier || "").toUpperCase() === "EXIT") continue;
      if (!first) first = leg;
      if (!legIsExited(leg)) return leg;
    }
    return first;
  }

  function ensureLadderExitSlots(trade) {
    if (mode !== "edit" && mode !== "exit") return;
    if (!isLadderType($("mloType").value)) return;
    var exitRows = 0;
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      var role = row.querySelector('[data-f="qualifier"]');
      if (role && String(role.value).toUpperCase() === "EXIT") exitRows++;
    });
    if (exitRows >= LADDER_EXIT_MIN) return;
    var add = Math.min(LADDER_EXIT_MAX - exitRows, LADDER_EXIT_MIN - exitRows);
    if (add <= 0) return;
    var buy = firstBuyLeg((trade && trade.legs) || []);
    for (var i = 0; i < add; i++) {
      addLeg({
        qualifier: "EXIT",
        side: "SELL",
        option_type: (buy && buy.option_type) || "CE",
        strike_price: buy && buy.strike_price != null ? buy.strike_price : "",
        leg_expiry_date: (buy && buy.leg_expiry_date) || $("mloExpiry").value || "",
        exit_slot: true,
      });
    }
  }

  function payload() {
    var kind = $("mloType").value || editingTradeType;
    var body = {
      trade_type: kind,
      instrument: $("mloInstrument").value.trim().toUpperCase(),
      spot_price_entry: Number($("mloSpot").value),
      entry_date: $("mloEntryDate").value,
      expiry_date: $("mloExpiry").value,
      legs: readLegs(),
    };
    // Exit saves omit the field so the stored value stays.
    if (mode !== "exit") {
      var rawMax = $("mloMaxProfit").value.trim();
      body.max_profit = rawMax === "" ? null : Number(rawMax);
      function zone(id) {
        var raw = $(id).value.trim();
        return raw === "" ? null : Number(raw);
      }
      body.green_zone_ce = zone("mloGreenCe");
      body.green_zone_pe = zone("mloGreenPe");
    }
    return body;
  }

  function showFormError(msg) {
    var el = $("mloFormErr");
    el.hidden = !msg;
    el.textContent = msg || "";
  }

  async function loadExpiry() {
    if (mode !== "new" || expiryTouched) return;
    var inst = $("mloInstrument").value.trim();
    var entry = $("mloEntryDate").value;
    if (!inst || !entry) return;
    $("mloExpiry").value = clientExpiry(entry, inst);
    try {
      var data = await api("/expiry?instrument=" + encodeURIComponent(inst) + "&entry_date=" + encodeURIComponent(entry));
      if (!expiryTouched && data.expiry_date) $("mloExpiry").value = data.expiry_date;
    } catch (e) { /* keep client preview */ }
    syncLegExpiries();
    refreshDte();
    scheduleModalPayoff();
  }

  function syncLegExpiries() {
    var exp = $("mloExpiry").value;
    var inst = $("mloInstrument").value.trim();
    $("mloLegs").querySelectorAll('[data-f="leg_expiry_date"]').forEach(function (inp) {
      if (!inp.dataset.touched) {
        var offset = Number(inp.dataset.monthOffset) || 0;
        inp.value = exp && offset > 0 ? monthlyExpiryAfter(exp, inst, offset) : exp;
        inp.type = inp.value ? "date" : "text";
      }
    });
  }

  function ensureTypeOptions(trade) {
    var sel = $("mloType");
    var opt = sel.querySelector('option[value="UNCLASSIFIED"]');
    if (trade && trade.trade_type === "UNCLASSIFIED") {
      if (!opt) {
        opt = document.createElement("option");
        opt.value = "UNCLASSIFIED";
        opt.textContent = "Unclassified";
        sel.appendChild(opt);
      }
    } else if (opt) {
      opt.remove();
    }
  }

  function openModal(nextMode, trade) {
    mode = nextMode;
    editingId = trade ? trade.id : null;
    editingTradeType = trade && trade.trade_type ? String(trade.trade_type) : "";
    expiryTouched = !!trade;
    ensureTypeOptions(trade);
    $("mloModalTitle").textContent = nextMode === "new" ? "New Trade" : nextMode === "exit" ? "Exit Trade" : "Edit Trade";
    $("mloCloseTrade").hidden = nextMode !== "exit";
    var tradeNo = $("mloTradeNo");
    if (nextMode === "new") {
      tradeNo.hidden = true;
    } else {
      tradeNo.hidden = false;
      $("mloTradeNoVal").textContent = trade && trade.trade_no != null ? String(trade.trade_no) : "—";
    }
    $("mloType").value = editingTradeType || "STRADDLE";
    refreshTypeChrome();
    $("mloInstrument").value = (trade && trade.instrument) || "";
    // Edit/Exit always open in Lots. Qty is opt-in via the Size-as selector.
    var unitEl = $("mloQtyUnit");
    if (unitEl) unitEl.value = "lots";
    if (trade && trade.contract_qty_per_lot && Number(trade.contract_qty_per_lot) > 0) {
      // Seed contract lot for equity so the first paint can show lots, not units.
      window.__mloTradeContractLot = Number(trade.contract_qty_per_lot);
    } else {
      window.__mloTradeContractLot = null;
    }
    $("mloSpot").value = trade && trade.spot_price_entry != null ? trade.spot_price_entry : "";
    $("mloEntryDate").value = (trade && trade.entry_date) || todayISO();
    $("mloExpiry").value = (trade && trade.expiry_date) || "";
    var showHeaderExtras = nextMode !== "exit";
    var showGreen = showHeaderExtras && !isSafeCalendar(trade);
    $("mloMaxProfitField").hidden = !showHeaderExtras;
    $("mloMaxProfit").value = showHeaderExtras && trade && trade.max_profit != null ? trade.max_profit : "";
    $("mloGreenCeField").hidden = !showGreen;
    $("mloGreenPeField").hidden = !showGreen;
    $("mloGreenCe").value = showGreen && trade && trade.green_zone_ce != null ? trade.green_zone_ce : "";
    $("mloGreenPe").value = showGreen && trade && trade.green_zone_pe != null ? trade.green_zone_pe : "";
    $("mloLegs").innerHTML = "";
    showFormError("");
    var legs = (trade && trade.legs) || [];
    if (!legs.length) {
      var n = minForType();
      for (var i = 0; i < n; i++) addLeg(null);
    } else {
      legs.forEach(function (leg) {
        if (window.__mloTradeContractLot && !leg.contract_lot_size) {
          leg = Object.assign({}, leg, { contract_lot_size: window.__mloTradeContractLot });
        }
        addLeg(leg);
      });
    }
    if (nextMode === "new") applyTypeTemplate();
    else ensureLadderExitSlots(trade);
    if (!trade) loadExpiry();
    refreshDte();
    refreshSaveGate();
    refreshAllLotHints();
    $("mloModal").hidden = false;
    scheduleModalPayoff();
    ensureFormLots();
  }

  function closeModal() {
    $("mloModal").hidden = true;
    if ($("mloPayoff")) $("mloPayoff").hidden = true;
  }

  function assignFieldFocused() {
    var el = document.activeElement;
    return !!(el && el.closest && el.closest(".mlo-orphan-assign"));
  }

  function tradeChoiceExpiry(t) {
    return t.expiries && t.expiries.length ? t.expiries.join(" / ") : t.expiry_date;
  }

  function tradeChoiceLabel(t) {
    var num = t.trade_no != null ? String(t.trade_no) : "—";
    var label = num + " · " + t.instrument + " · " + tradeChoiceExpiry(t);
    if (isCalendarType(t)) label += " · " + tradeTypeText(t);
    return t && t.is_paper ? "PAPER · " + label : label;
  }

  function paperBadge(t) {
    return t && t.is_paper ? '<span class="mlo-badge mlo-badge-paper">PAPER</span>' : "";
  }

  function pnlSplitHtml(trades) {
    var live = 0;
    var paper = 0;
    var liveN = 0;
    var paperN = 0;
    (trades || []).forEach(function (t) {
      if (!t || t.total_pnl == null || t.total_pnl === "" || Number.isNaN(Number(t.total_pnl))) return;
      if (t.is_paper) {
        paper += Number(t.total_pnl);
        paperN += 1;
      } else {
        live += Number(t.total_pnl);
        liveN += 1;
      }
    });
    if (!paperN) return "";
    return '<p class="mlo-pnl-split">Live P&amp;L <strong class="' + pnlClass(live) + '">' + esc(inr(live)) +
      "</strong> (" + liveN + ") · Paper P&amp;L <strong class=\"" + pnlClass(paper) + "\">" + esc(inr(paper)) +
      "</strong> (" + paperN + ") · forward test, kept out of the live total</p>";
  }

  function rowField(label, value, extraClass, fieldClass) {
    return '<span class="mlo-row-field' + (fieldClass ? " " + fieldClass : "") + '"><span class="mlo-row-k">' + label + "</span>" +
      '<span class="' + (extraClass || "") + '">' + esc(value) + "</span></span>";
  }

  function iconButton(act, label, icon, expanded) {
    return '<button type="button" class="mlo-icon-btn' + (act === "toggle" ? " mlo-row-chevron" : "") + '" data-act="' + act + '" aria-label="' + esc(label) + '"' +
      (act === "toggle" ? ' aria-expanded="' + (expanded ? "true" : "false") + '"' : "") + ">" +
      '<i class="fas ' + icon + '" aria-hidden="true"></i></button>';
  }

  function orphanPnl(leg) {
    if (!leg || leg.leg_pnl == null || leg.leg_pnl === "" || Number.isNaN(Number(leg.leg_pnl))) return null;
    return Number(leg.leg_pnl);
  }

  function orphanIdentityText(leg) {
    var inst = (leg && leg.instrument) || "—";
    if (orphanPnl(leg) == null) return inst;
    var parts = [inst];
    if (leg.strike_price != null && leg.strike_price !== "") parts.push(zoneNum(leg.strike_price));
    if (leg.option_type) parts.push(String(leg.option_type).toUpperCase());
    return parts.join(" ");
  }

  function renderOrphans(orphans) {
    if (!orphans || !orphans.length) return "";
    var cards = orphans.map(function (leg) {
      var open = !!expandedOrphans[leg.id];
      var pnl = orphanPnl(leg);
      var value = pnl == null ? "" :
        '<span class="mlo-orphan-value ' + pnlClass(pnl) + '">' + esc(inr(pnl)) + "</span>";
      return '<article class="mlo-card mlo-orphan so-card' + (open ? " is-open" : "") + '" data-leg="' + esc(leg.id) + '">' +
        '<div class="mlo-orphan-summary">' +
          '<span class="mlo-orphan-identity">' + esc(orphanIdentityText(leg)) + "</span>" +
          value +
          iconButton("toggle", open ? "Collapse" : "Expand", open ? "fa-chevron-up" : "fa-chevron-down", open) +
        "</div>" +
        '<div class="mlo-orphan-details">' +
          '<div class="mlo-orphan-bar">' +
            '<div class="mlo-leg-ro">' +
              '<span data-label="Underlying">' + esc(leg.instrument || "—") + "</span>" +
              '<span data-label="Expiry">' + esc(leg.expiry_date) + "</span>" +
              '<span data-label="Strike">' + esc(leg.strike_price) + "</span>" +
              '<span data-label="Side">' + esc(leg.side) + "</span>" +
              '<span data-label="Type">' + esc(leg.option_type) + "</span>" +
              '<span data-label="Entry">' + esc(leg.entry_price) + "</span>" +
              '<span data-label="Entry time">' + esc(toLocal(leg.entry_time) || leg.entry_time || "—") + "</span>" +
              '<span class="mlo-badge">Orphan</span>' +
            "</div>" +
            '<span class="mlo-row-actions">' +
              iconButton("as-main", "Mark as Main (new Ladder)", "fa-flag") +
              iconButton("delete", "Delete orphan", "fa-trash") +
            "</span>" +
          "</div>" +
          '<div class="mlo-orphan-actions">' +
            '<button type="button" class="mlo-btn so-modal-btn secondary" data-act="as-main">Mark as Main → Ladder</button>' +
            '<div class="mlo-combo mlo-orphan-assign">' +
              '<input type="text" placeholder="Or assign to an existing trade — search number, instrument, or expiry" autocomplete="off" data-leg="' + esc(leg.id) + '" />' +
              '<div class="mlo-combo-list" hidden></div>' +
            "</div>" +
          "</div>" +
        "</div></article>";
    }).join("");
    return '<section class="mlo-orphans"><h2 class="mlo-orphans-title">Orphan legs</h2>' +
      '<p class="mlo-meta">These fills are not on a trade. Mark one as Main to start a new Ladder, or assign it to an existing trade.</p>' +
      cards + "</section>";
  }

  function pnlSpan(n, instrument) {
    return '<span class="' + pnlClass(n) + '">' + esc(money(n, instrument)) + "</span>";
  }

  function legPhoneBlock(lines) {
    return '<div class="mlo-leg-phone">' + lines.map(function (line) {
      return '<div class="mlo-leg-phone-line">' + line + "</div>";
    }).join("") + "</div>";
  }

  function sizeLabel(leg, instrument, trade) {
    var size = Number(leg && leg.lot_size);
    if (!(size > 0)) return "";
    if (isCryptoInstrument(instrument)) {
      var qty = leg.qty != null ? Number(leg.qty) : size * (cryptoQtyPerLot(instrument) || 0.001);
      return size + " lots · " + Number(qty) + " qty";
    }
    var per = Number((leg && leg.contract_lot_size) || (trade && trade.contract_qty_per_lot) || 0);
    if (per > 0) {
      var n = size / per;
      var shown = Math.abs(n - Math.round(n)) < 1e-6 ? String(Math.round(n)) : String(Number(n.toFixed(2)));
      return shown + (Number(shown) === 1 ? " lot" : " lots");
    }
    return size + " units";
  }

  function legTitleLine(leg, instrument, trade) {
    var size = sizeLabel(leg, instrument, trade);
    return esc(legTypeLabel(leg.qualifier)) + " · " + esc(leg.side) + " " +
      esc(leg.option_type) + " " + esc(leg.strike_price) +
      (isCalendarType(trade) ? " · " + esc(legExpiryText(leg)) : "") +
      (size ? " · " + esc(size) : "");
  }

  function activeLegPhone(leg, instrument, trade) {
    var mark = leg.exited ? leg.exit_price : leg.ltp;
    var delta = leg.delta == null || leg.delta === "" ? "—" : Number(leg.delta).toFixed(4);
    return legPhoneBlock([
      legTitleLine(leg, instrument, trade),
      esc(priceText(leg.entry_price, instrument)) + " → " + esc(priceText(mark, instrument)) +
        " · Δ " + esc(delta) + " · " + pnlSpan(leg.leg_pnl, instrument),
    ]);
  }

  function exitedStraddlePhone(leg, instrument, trade) {
    return legPhoneBlock([
      legTitleLine(leg, instrument, trade),
      esc(priceText(leg.entry_price, instrument)) + " → ExP-" + esc(priceText(leg.exit_price, instrument)) +
        " · ExT-" + esc(exitClockText(leg.exit_time)) + " · " + pnlSpan(leg.leg_pnl, instrument),
    ]);
  }

  function ladderLegPhone(leg, instrument, trade) {
    var role = String(leg.qualifier || "").toUpperCase();
    var parts = [
      esc(legTypeLabel(leg.qualifier)),
      esc(leg.side) + " " + esc(leg.option_type) + " " + esc(leg.strike_price),
      esc(sizeLabel(leg, instrument, trade) || "—"),
      esc(priceText(leg.entry_price, instrument)),
    ];
    if (role === "EXIT") {
      parts.push(esc(priceText(leg.exit_price, instrument)));
    } else {
      parts.push(esc(priceText(leg.ltp, instrument)));
      if (leg.delta != null && leg.delta !== "") parts.push("Δ " + esc(Number(leg.delta).toFixed(4)));
    }
    return legPhoneBlock([parts.join(" · ") + " · " + pnlSpan(leg.leg_pnl, instrument)]);
  }

  function ladderReportLeg(leg, instrument, trade) {
    var role = String(leg.qualifier || "").toUpperCase();
    var pnl = '<span data-label="P&L" class="' + pnlClass(leg.leg_pnl) + '">' + esc(money(leg.leg_pnl, instrument)) + "</span>";
    var common = '<div class="mlo-leg-ro">' +
      '<span data-label="Leg type">' + esc(legTypeLabel(leg.qualifier)) + "</span>" +
      '<span data-label="Side">' + esc(leg.side) + "</span>" +
      '<span data-label="Type">' + esc(leg.option_type) + "</span>" +
      '<span data-label="Strike">' + esc(leg.strike_price) + "</span>" +
      '<span data-label="Entry">' + esc(priceText(leg.entry_price, instrument)) + "</span>";
    var phone = ladderLegPhone(leg, instrument, trade);
    if (role === "EXIT") {
      return common +
        '<span data-label="Exit">' + esc(priceText(leg.exit_price, instrument)) + "</span>" +
        '<span data-label="Exit time">' + esc(exitClockText(leg.exit_time) || "—") + "</span>" +
        pnl + phone + "</div>";
    }
    return common +
      '<span data-label="LTP">' + esc(priceText(leg.ltp, instrument)) + "</span>" +
      '<span data-label="Delta">' + (leg.delta == null ? "—" : esc(Number(leg.delta).toFixed(4))) + "</span>" +
      pnl + phone + "</div>";
  }

  function tradeCard(t) {
      var open = !!expandedTrades[t.id];
      var inst = t.instrument;
      var calendar = isCalendarType(t);
      var safe = isSafeCalendar(t);
      var legs = (t.legs || []).map(function (leg) {
        if (isLadderType(t.trade_type)) return ladderReportLeg(leg, inst, t);
        if (isRatioTrade(t) && legIsExited(leg)) {
          return '<div class="mlo-leg-ro mlo-leg-exited">' +
            '<span data-label="Leg type">' + esc(legTypeLabel(leg.qualifier)) + "</span>" +
            '<span data-label="Side">' + esc(leg.side) + "</span>" +
            '<span data-label="Type">' + esc(leg.option_type) + "</span>" +
            '<span data-label="Strike">' + esc(leg.strike_price) + "</span>" +
            '<span data-label="Entry">' + esc(priceText(leg.entry_price, inst)) + "</span>" +
            '<span data-label="LTP">ExP-' + esc(priceText(leg.exit_price, inst)) + "</span>" +
            '<span data-label="Delta">ExT-' + esc(exitClockText(leg.exit_time)) + "</span>" +
            '<span data-label="P&L" class="' + pnlClass(leg.leg_pnl) + '">' + esc(money(leg.leg_pnl, inst)) + "</span>" +
            exitedStraddlePhone(leg, inst, t) +
            "</div>";
        }
        var mark = leg.exited ? leg.exit_price : leg.ltp;
        var markLabel = leg.exited ? "Exit" : "LTP";
        var calendarCell = calendar
          ? '<span data-label="Expiry"' + (leg.expired ? ' class="mlo-leg-expired"' : "") + ">" + esc(legExpiryText(leg)) + "</span>"
          : "";
        return '<div class="mlo-leg-ro' + (calendar ? " mlo-leg-cal" : "") + (calendar && leg.exited ? " mlo-leg-exited" : "") + '">' +
          '<span data-label="Leg type">' + esc(legTypeLabel(leg.qualifier)) + "</span>" +
          '<span data-label="Side">' + esc(leg.side) + "</span>" +
          '<span data-label="Type">' + esc(leg.option_type) + "</span>" +
          '<span data-label="Strike">' + esc(leg.strike_price) + "</span>" +
          calendarCell +
          '<span data-label="Entry">' + esc(priceText(leg.entry_price, inst)) + "</span>" +
          '<span data-label="' + markLabel + '">' + esc(priceText(mark, inst)) + "</span>" +
          '<span data-label="Delta">' + (leg.delta == null ? "—" : esc(Number(leg.delta).toFixed(4))) + "</span>" +
          '<span data-label="P&L" class="' + pnlClass(leg.leg_pnl) + '">' + esc(money(leg.leg_pnl, inst)) + "</span>" +
          activeLegPhone(leg, inst, t) +
          "</div>";
      }).join("");
      var head = isLadderType(t.trade_type)
        ? '<div class="mlo-leg-ro mlo-leg-head"><span>Leg type</span><span>Side</span><span>CE/PE</span><span>Strike</span><span>Entry</span><span>Exit / LTP</span><span>Time</span><span>Leg P&L</span></div>'
        : calendar
          ? '<div class="mlo-leg-ro mlo-leg-cal mlo-leg-head"><span>Leg type</span><span>Side</span><span>CE/PE</span><span>Strike</span><span>Expiry · DTE</span><span>Entry</span><span>LTP / Exit</span><span>Delta</span><span>Leg P&L</span></div>'
          : '<div class="mlo-leg-ro mlo-leg-head"><span>Leg type</span><span>Side</span><span>CE/PE</span><span>Strike</span><span>Entry</span><span>LTP</span><span>Delta</span><span>Leg P&L</span></div>';
      var ratioField = "";
      if (isRatioTrade(t)) {
        var hot = t.ltp_ratio != null && Number(t.ltp_ratio) >= 3;
        ratioField = rowField(
          "LTP Ratio",
          fmtRatio(t.ltp_ratio),
          hot ? "mlo-ratio-hot" : "mlo-ratio-ok",
          "mlo-row-ratio"
        );
      }
      return '<article class="mlo-trade so-card' + (open ? " is-open" : "") + (t.is_paper ? " is-paper" : "") + '" data-id="' + esc(t.id) + '">' +
        '<div class="mlo-row-summary">' +
          '<span class="mlo-row-hold">' +
            rowField("Trade No", t.trade_no == null ? "—" : t.trade_no, "", "mlo-row-no") +
          "</span>" +
          rowField("Instrument and Type", t.instrument + " · " + tradeTypeText(t), "", "mlo-row-identity") +
          '<span class="mlo-row-meta">' +
            rowField("Entry date", tradeEntryDateText(t), "", "mlo-row-entry") +
            rowField(calendar ? "Expiries" : "Expiry date", tradeExpiryText(t), "", "mlo-row-expiry") +
            rowField("DTE", t.dte == null ? "—" : t.dte, "", "mlo-row-dte") +
            ratioField +
          "</span>" +
          '<span class="mlo-row-hold">' +
            (safe
              ? rowField("India VIX", safeVixText(t), "mlo-row-vix", "mlo-row-future")
              : rowField("Future LTP", futureLtpText(t.future_ltp), "", "mlo-row-future") +
                rowField("Green zone", greenZoneText(t), "mlo-row-zone", "mlo-row-green")) +
          "</span>" +
          rowField("P&L", money(t.total_pnl, inst), pnlClass(t.total_pnl), "mlo-row-pnl") +
          '<span class="mlo-row-actions">' +
            paperBadge(t) +
            iconButton("edit", "Edit", "fa-pen") +
            iconButton("delete", "Delete", "fa-trash") +
            (String(t.status || "ACTIVE").toUpperCase() === "CLOSED"
              ? ""
              : iconButton("exit", "Exit Trade", "fa-right-from-bracket")) +
            iconButton("toggle", open ? "Collapse" : "Expand", open ? "fa-chevron-up" : "fa-chevron-down", open) +
          "</span></div>" +
        '<div class="mlo-row-body"' + (open ? "" : " hidden") + ">" + head + legs +
          '<div class="mlo-payoff" data-payoff="' + esc(t.id) + '"></div></div></article>';
  }

  function renderActive(trades, orphans) {
    activeTrades = activeOrder(trades || []);
    if (orphans) orphanLegs = orphans;
    if (assignFieldFocused()) return;
    var host = $("mloActive");
    var empty = '<p class="mlo-empty">No active trades. Use + New Trade to record a straddle, iron fly, or iron condor.</p>';
    var cards = activeTrades.length ? activeTrades.map(tradeCard).join("") : empty;
    host.innerHTML = pnlSplitHtml(activeTrades) + renderOrphans(orphanLegs) + cards;
    activeTrades.forEach(function (t) {
      if (t.spot_ltp != null && !isNaN(Number(t.spot_ltp))) {
        lastInstrumentSpot[String(t.instrument || "").toUpperCase()] = Number(t.spot_ltp);
      }
    });
    paintExpandedPayoffs(false);
  }

  function cmp(a, b, key) {
    var av = a[key];
    var bv = b[key];
    if (key === "total_pnl") {
      av = av == null ? -Infinity : Number(av);
      bv = bv == null ? -Infinity : Number(bv);
    } else {
      av = av == null ? "" : String(av);
      bv = bv == null ? "" : String(bv);
    }
    if (av < bv) return -1;
    if (av > bv) return 1;
    return 0;
  }

  var REPORT_MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function exitDayKey(iso) {
    var d = new Date(iso);
    if (isNaN(d.getTime())) {
      var raw = String(iso || "").slice(0, 10);
      return /^\d{4}-\d{2}-\d{2}$/.test(raw) ? raw : "";
    }
    try {
      var parts = new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Kolkata",
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
      }).format(d);
      if (/^\d{4}-\d{2}-\d{2}$/.test(parts)) return parts;
    } catch (e) { /* fall through */ }
    return String(iso).slice(0, 10);
  }

  function reportDayLabel(day) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return day || "—";
    var mo = Number(day.slice(5, 7)) - 1;
    return day.slice(8, 10) + "-" + (MONTHS_SHORT[mo] || day.slice(5, 7)) + "-" + day.slice(0, 4);
  }

  function reportMonthLabel(day) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return "—";
    var mo = Number(day.slice(5, 7)) - 1;
    return (REPORT_MONTHS[mo] || day.slice(5, 7)) + " " + day.slice(0, 4);
  }

  function groupMoney(rows) {
    var total = 0;
    var n = 0;
    (rows || []).forEach(function (t) {
      if (!t || t.total_pnl == null || t.total_pnl === "" || Number.isNaN(Number(t.total_pnl))) return;
      total += Number(t.total_pnl);
      n += 1;
    });
    return n ? inr(total) : "—";
  }

  function reportGroupHead(kind, label, rows) {
    return '<tr class="mlo-report-group mlo-report-' + kind + '"><td colspan="5">' +
      esc(label) + ' <span class="mlo-report-group-meta">' + rows.length +
      " · " + esc(groupMoney(rows)) + "</span></td></tr>";
  }

  function groupedExitRows(source) {
    var rows = (source || []).filter(function (t) {
      return !!(t && t.exit_date);
    });
    var months = [];
    var monthIndex = {};
    rows.forEach(function (t) {
      var day = exitDayKey(t.exit_date) || "unknown";
      var month = day.slice(0, 7);
      if (!monthIndex[month]) {
        monthIndex[month] = { key: month, days: [], dayIndex: {}, rows: [] };
        months.push(monthIndex[month]);
      }
      var bucket = monthIndex[month];
      bucket.rows.push(t);
      if (!bucket.dayIndex[day]) {
        bucket.dayIndex[day] = { key: day, rows: [] };
        bucket.days.push(bucket.dayIndex[day]);
      }
      bucket.dayIndex[day].rows.push(t);
    });
    months.sort(function (a, b) { return a.key < b.key ? 1 : a.key > b.key ? -1 : 0; });
    months.forEach(function (month) {
      month.days.sort(function (a, b) { return a.key < b.key ? 1 : a.key > b.key ? -1 : 0; });
      month.days.forEach(function (day) {
        day.rows = liveThenPaper(day.rows);
      });
    });
    return months;
  }

  function paintGroupedLog(body, months, emptyText) {
    if (!body) return;
    if (!months.length) {
      body.innerHTML = '<tr><td colspan="5" class="mlo-empty">' + emptyText + "</td></tr>";
      return;
    }
    var html = [];
    var idx = 0;
    months.forEach(function (month) {
      html.push(reportGroupHead("month", reportMonthLabel(month.days[0] && month.days[0].key), month.rows));
      month.days.forEach(function (day) {
        html.push(reportGroupHead("day", reportDayLabel(day.key), day.rows));
        day.rows.forEach(function (t) {
          html.push(reportTradeRows(t, idx));
          idx += 1;
        });
      });
    });
    body.innerHTML = html.join("");
  }

  function renderReport() {
    var rows = reportRows.filter(function (t) {
      return !!(t && t.exit_date);
    }).slice().sort(function (a, b) {
      return cmp(a, b, reportSort.key) * reportSort.dir;
    });
    paintGroupedLog($("mloReportBody"), groupedExitRows(rows), "No exited trades for these filters.");
  }

  function renderCalendarLog() {
    var rows = calendarRows.filter(function (t) {
      return isSafeCalendar(t) && !!(t && t.exit_date);
    });
    paintGroupedLog($("mloCalendarBody"), groupedExitRows(rows), "No exited Safe Calendar trades yet.");
  }

  function reportTradeRows(t, idx) {
      var inst = t.instrument;
      var calendar = isCalendarType(t);
      var legs = (t.legs || []).map(function (leg) {
        var mark = leg.exited ? leg.exit_price : leg.ltp;
        var strikeText = calendar ? leg.strike_price + " · " + shortExpiry(leg.leg_expiry_date) : leg.strike_price;
        return "<tr><td>" + esc(leg.side) + "</td><td>" + esc(leg.option_type) + "</td><td>" + esc(strikeText) +
          "</td><td>" + esc(priceText(leg.entry_price, inst)) + "</td><td>" + esc(priceText(mark, inst)) +
          '</td><td class="' + pnlClass(leg.leg_pnl) + '">' + esc(money(leg.leg_pnl, inst)) + "</td></tr>";
      }).join("");
      var phone = (t.legs || []).map(function (leg) {
        if (isRatioTrade(t) && legIsExited(leg)) return exitedStraddlePhone(leg, inst, t);
        return activeLegPhone(leg, inst, t);
      }).join("");
      var entryLabel = formatHumanDateTime(tradeEntryStamp(t));
      var exitLabel = formatHumanDateTime(t.exit_date);
      var whenHtml = '<span class="mlo-report-when"> · ' + esc(entryLabel) + " · " + esc(exitLabel) + "</span>";
      return '<tr class="mlo-report-row" data-idx="' + idx + '" tabindex="0" role="button" aria-expanded="false">' +
        '<td><span class="mlo-report-id"><button type="button" class="mlo-btn mlo-expand" data-idx="' + idx + '" aria-expanded="false">' +
        '<i class="fas fa-chevron-down mlo-report-chevron" aria-hidden="true"></i>' +
        esc(t.instrument) + "</button> " +
        '<span class="mlo-meta">' + esc(tradeTypeText(t)) + "</span>" + paperBadge(t) + "</span>" +
        '<span class="mlo-report-sub">' + esc(tradeExpiryText(t)) + whenHtml + "</span></td>" +
        '<td data-label="Contract expiry">' + esc(calendar ? tradeExpiryText(t) : t.expiry_date) + "</td>" +
        '<td data-label="Entry date">' + esc(entryLabel) + "</td>" +
        '<td data-label="Exit date">' + esc(exitLabel) + "</td>" +
        '<td class="mlo-row-pnl ' + pnlClass(t.total_pnl) + '">' + esc(money(t.total_pnl, inst)) + "</td></tr>" +
        '<tr class="mlo-legs-detail" data-detail="' + idx + '" hidden><td colspan="5">' +
        '<div class="mlo-report-legs-phone">' + phone + "</div>" +
        '<table class="mlo-table mlo-report-leg-table"><thead><tr>' +
        "<th>Side</th><th>CE/PE</th><th>Strike</th><th>Entry</th><th>Exit or LTP</th><th>Leg P&L</th></tr></thead><tbody>" +
        legs + "</tbody></table></td></tr>";
  }

  function applyActivePayload(data) {
    setBanner(data.quote_error ? "Live quotes unavailable. Showing last saved LTP. " + data.quote_error : "");
    assignableTrades = data.assignable_trades || [];
    renderActive(data.trades || [], data.orphans || []);
    handleAlerts(data.trades || []);
  }

  async function loadActive(refreshQuotes) {
    if (activeLoadInFlight) return;
    activeLoadInFlight = true;
    try {
      if (refreshQuotes && !(activeTrades && activeTrades.length)) {
        try {
          applyActivePayload(await api("/trades/active"));
        } catch (e) { /* live quotes still load below */ }
      }
      var data = refreshQuotes ? await api("/quotes") : await api("/trades/active");
      applyActivePayload(data);
    } catch (e) {
      if (activeTrades && activeTrades.length) {
        setBanner("Live quotes unavailable. Showing last saved LTP. " + (e.message || ""));
      } else {
        setBanner(e.message || "Could not load active trades");
      }
    } finally {
      activeLoadInFlight = false;
    }
  }

  async function loadCalendarLog() {
    try {
      var data = await api("/trades/calendar-log");
      calendarRows = data.trades || [];
      renderCalendarLog();
    } catch (e) {
      var body = $("mloCalendarBody");
      if (body) body.innerHTML = '<tr><td colspan="5" class="mlo-empty">' + esc(e.message || "Could not load Calendar Log") + "</td></tr>";
    }
  }

  async function loadReport() {
    var q = [];
    function add(name, id) {
      var v = $(id).value.trim();
      if (v) q.push(name + "=" + encodeURIComponent(v));
    }
    add("instrument", "mloFInstrument");
    add("trade_type", "mloFType");
    add("status", "mloFStatus");
    add("date_from", "mloFFrom");
    add("date_to", "mloFTo");
    add("paper", "mloFPaper");
    try {
      var data = await api("/trades/report" + (q.length ? "?" + q.join("&") : ""));
      reportRows = data.trades || [];
      renderReport();
    } catch (e) {
      setBanner(e.message || "Could not load report");
    }
  }

  async function loadLadder(refreshQuotes) {
    if (ladderLoadInFlight) return;
    ladderLoadInFlight = true;
    try {
      if (refreshQuotes) {
        try { await api("/quotes"); } catch (e) { /* stored marks still render */ }
      }
      var data = await api("/trades/ladder");
      renderLadder(data.trades || []);
    } catch (e) {
      setBanner(e.message || "Could not load ladder report");
    } finally {
      ladderLoadInFlight = false;
    }
  }

  function ladderMainLeg(trade) {
    var legs = (trade && trade.legs) || [];
    var nonExit = [];
    for (var i = 0; i < legs.length; i++) {
      if (String(legs[i].qualifier || "").toUpperCase() !== "EXIT") nonExit.push(legs[i]);
    }
    for (var j = 0; j < nonExit.length; j++) {
      if (String(nonExit[j].side || "").toUpperCase() === "BUY") return nonExit[j];
    }
    return nonExit[0] || null;
  }

  function ladderCell(label, value, extraClass) {
    return '<span class="mlo-ladder-cell' + (extraClass ? " " + extraClass : "") + '" data-label="' + esc(label) + '">' + value + "</span>";
  }

  function ladderTradeArticle(t) {
    var open = !!expandedTrades[t.id];
    var legs = (t.legs || []).map(function (leg) {
      return ladderReportLeg(leg, t.instrument, t);
    }).join("");
    var head = '<div class="mlo-leg-ro mlo-leg-head"><span>Leg type</span><span>Side</span><span>CE/PE</span><span>Strike</span><span>Entry</span><span>Exit / LTP</span><span>Time</span><span>Leg P&L</span></div>';
    var main = ladderMainLeg(t);
    var strike = main && main.strike_price != null && main.strike_price !== "" ? zoneNum(main.strike_price) : "—";
    var opt = main && main.option_type ? String(main.option_type).toUpperCase() : "—";
    var dateText = tradeEntryDateText(t);
    var closed = String(t.status || "ACTIVE").toUpperCase() === "CLOSED";
    return '<article class="mlo-trade mlo-ladder-trade' + (open ? " is-open" : "") + '" data-id="' + esc(t.id) + '">' +
      '<div class="mlo-ladder-row">' +
        '<span class="mlo-row-hold">' +
          ladderCell("Trade No", esc(t.trade_no == null ? "—" : t.trade_no), "mlo-ladder-no") +
        "</span>" +
        ladderCell("Instrument", esc((t.instrument || "—") + " · " + typeLabel(t.trade_type)), "mlo-row-identity") +
        '<span class="mlo-row-meta">' +
          ladderCell("Entry date", esc(dateText), "mlo-ladder-date") +
          ladderCell("Expiry", esc(t.expiry_date || "—"), "mlo-ladder-expiry") +
          ladderCell("DTE", esc(t.dte == null ? "—" : t.dte), "mlo-ladder-dte") +
        "</span>" +
        '<span class="mlo-row-hold">' +
          ladderCell("Strike", esc(strike), "mlo-ladder-strike") +
          ladderCell("CE/PE", esc(opt), "mlo-ladder-opt") +
        "</span>" +
        ladderCell("P&L", esc(inr(t.total_pnl)), (pnlClass(t.total_pnl) ? pnlClass(t.total_pnl) + " " : "") + "mlo-row-pnl") +
        '<span class="mlo-row-actions">' +
          iconButton("edit", "Edit", "fa-pen") +
          iconButton("delete", "Delete", "fa-trash") +
          (closed ? "" : iconButton("exit", "Exit Trade", "fa-right-from-bracket")) +
          iconButton("toggle", open ? "Collapse" : "Expand", open ? "fa-chevron-up" : "fa-chevron-down", open) +
        "</span></div>" +
      '<div class="mlo-row-body"' + (open ? "" : " hidden") + ">" + head + legs +
        '<div class="mlo-payoff" data-payoff="' + esc(t.id) + '"></div></div></article>';
  }

  function ladderListHead() {
    var cols = ["Trade No", "Instrument", "Entry date", "Expiry", "DTE", "Strike", "CE/PE", "P&L", ""];
    return '<div class="mlo-ladder-head">' + cols.map(function (col) {
      return "<span>" + esc(col) + "</span>";
    }).join("") + "</div>";
  }

  function ladderPnlText(n) {
    return '<span class="' + pnlClass(n) + '">' + esc(inr(n)) + "</span>";
  }

  function renderLadder(trades) {
    ladderTrades = trades || [];
    var host = $("mloLadder");
    if (!host) return;
    if (!ladderTrades.length) {
      host.innerHTML = '<p class="mlo-empty">No ladder trades.</p>';
      return;
    }
    var grouped = window.ladderReportGroups
      ? ladderReportGroups.groupLadderReport(ladderTrades)
      : { months: [] };
    host.innerHTML = '<div class="mlo-ladder-board">' + ladderListHead() +
      grouped.months.map(function (month) {
        return '<section class="mlo-ladder-month">' +
          '<h2 class="mlo-ladder-month-title">' + esc(month.label) + " · Monthly PnL " + ladderPnlText(month.pnl) + "</h2>" +
          month.days.map(function (day) {
            return '<section class="mlo-ladder-day">' +
              '<h3 class="mlo-ladder-day-title">' + esc(day.label) + " · PnL " + ladderPnlText(day.pnl) + "</h3>" +
              day.trades.map(ladderTradeArticle).join("") +
              "</section>";
          }).join("") +
          "</section>";
      }).join("") + "</div>";
    ladderTrades.forEach(function (t) {
      if (t.spot_ltp != null && !isNaN(Number(t.spot_ltp))) {
        lastInstrumentSpot[String(t.instrument || "").toUpperCase()] = Number(t.spot_ltp);
      }
    });
    paintExpandedPayoffs(false);
  }

  function showTab(name) {
    tab = name;
    document.querySelectorAll(".bf-tab").forEach(function (btn) {
      btn.classList.toggle("active", btn.dataset.tab === name);
    });
    $("mloActive").hidden = name !== "active";
    $("mloReport").hidden = name !== "report";
    var calendar = $("mloCalendar");
    if (calendar) calendar.hidden = name !== "calendar";
    var ladder = $("mloLadder");
    if (ladder) ladder.hidden = name !== "ladder";
    if (name === "report") loadReport();
    else if (name === "calendar") loadCalendarLog();
    else if (name === "ladder") loadLadder(true);
    else loadActive(true);
  }

  function fillCombo(query) {
    var list = $("mloInstrumentList");
    var q = String(query || "").trim().toUpperCase();
    function group(title, names) {
      var hits = names.filter(function (n) { return !q || n.indexOf(q) >= 0; }).slice(0, 40);
      if (!hits.length) return "";
      return '<div class="mlo-combo-group">' + esc(title) + "</div>" + hits.map(function (n) {
        return '<button type="button" data-sym="' + esc(n) + '">' + esc(n) + "</button>";
      }).join("");
    }
    var html = group("Index", instruments.indices || []) +
      group("Crypto", instruments.crypto || []) +
      group("Equity", instruments.equities || []) +
      group("MCX", instruments.commodities || []);
    list.innerHTML = html || '<div class="mlo-combo-group">No match</div>';
    list.hidden = false;
  }

  async function loadInstruments() {
    try {
      var data = await api("/instruments");
      instruments.indices = data.indices || [];
      instruments.crypto = data.crypto || [];
      instruments.equities = data.equities || [];
      instruments.commodities = data.commodities || [];
    } catch (e) {
      instruments.indices = ["NIFTY", "BANKNIFTY", "SENSEX"];
      instruments.crypto = ["BITCOIN", "ETHEREUM"];
    }
  }

  function tradeById(id) {
    var pools = [activeTrades, ladderTrades];
    for (var p = 0; p < pools.length; p++) {
      var hit = pools[p].filter(function (t) { return t.id === id; })[0];
      if (hit) return hit;
    }
    return null;
  }

  async function reloadCurrent() {
    if (tab === "ladder") await loadLadder(true);
    else if (tab === "report") await loadReport();
    else if (tab === "calendar") await loadCalendarLog();
    else await loadActive(true);
  }

  $("mloNewTrade").addEventListener("click", function () { openModal("new", null); });
  $("mloSyncUpstox").addEventListener("click", openSyncModal);
  $("mloCancel").addEventListener("click", closeModal);
  $("mloModalClose").addEventListener("click", closeModal);
  $("mloAddLeg").addEventListener("click", function () {
    if (isLadderType($("mloType").value)) {
      addLeg(null);
      return;
    }
    if (mode !== "new") {
      addLeg({ qualifier: "ADJ" });
      return;
    }
    var slots = typeTemplate($("mloType").value);
    // A new Calendar can carry any number of Main legs; other types add Adj past the template.
    if (legCount() >= slots.length) addLeg({ qualifier: isCalendarType($("mloType").value) ? "MAIN" : "ADJ" });
    else addLeg(slots[legCount()]);
  });
  $("mloType").addEventListener("change", function () {
    refreshTypeChrome();
    if (mode === "new") applyTypeTemplate();
    else ensureLadderExitSlots(tradeById(editingId));
    $("mloLegs").querySelectorAll(".mlo-leg-wrap").forEach(function (shell) {
      var wrap = shell.querySelector(".mlo-leg");
      if (wrap) applyLadderLegChrome(shell, wrap);
    });
    refreshSaveGate();
  });
  $("mloEntryDate").addEventListener("change", function () {
    if (mode !== "new") return;
    expiryTouched = false;
    loadExpiry();
  });
  $("mloExpiry").addEventListener("input", function () { expiryTouched = true; refreshDte(); syncLegExpiries(); scheduleModalPayoff(); });
  $("mloInstrument").addEventListener("focus", function () { fillCombo(this.value); });
  $("mloInstrument").addEventListener("input", function () {
    fillCombo(this.value);
    refreshAllLotHints();
    scheduleModalPayoff();
    if (mode !== "new") return;
    expiryTouched = false;
    loadExpiry();
  });
  $("mloInstrumentList").addEventListener("click", function (ev) {
    var btn = ev.target.closest("button[data-sym]");
    if (!btn) return;
    $("mloInstrument").value = btn.getAttribute("data-sym");
    $("mloInstrumentList").hidden = true;
    refreshAllLotHints();
    scheduleModalPayoff();
    if (mode !== "new") return;
    expiryTouched = false;
    loadExpiry();
  });
  (function bindQtyUnit() {
    var el = $("mloQtyUnit");
    if (!el) return;
    // Default is always Lots. Qty is opt-in for the current modal session only.
    el.value = "lots";
    var prev = "lots";
    el.addEventListener("change", function () {
      var next = el.value === "qty" ? "qty" : "lots";
      onQtyUnitChange(prev === "qty" ? "qty" : "lots", next);
      prev = next;
    });
  })();
  document.addEventListener("click", function (ev) {
    if (ev.target.closest(".mlo-combo")) return;
    $("mloInstrumentList").hidden = true;
    document.querySelectorAll(".mlo-orphan-assign .mlo-combo-list").forEach(function (el) { el.hidden = true; });
  });

  $("mloForm").addEventListener("submit", async function (ev) {
    ev.preventDefault();
    showFormError("");
    if (visibleLegCount() < minForType()) {
      showFormError(typeLabel($("mloType").value) + " needs at least " + minForType() + " legs");
      return;
    }
    var clockErr = legClockError();
    if (clockErr) {
      showFormError(clockErr);
      return;
    }
    var roleErr = qualifierError();
    if (roleErr) {
      showFormError(roleErr);
      return;
    }
    var entryErr = legEntryError();
    if (entryErr) {
      showFormError(entryErr);
      return;
    }
    if (isCalendarType($("mloType").value) && mode !== "exit") {
      var calendarExpiries = formLegExpiries(false);
      if (calendarExpiries.length < 1) {
        showFormError("Each Calendar leg needs an expiry");
        return;
      }
      if (calendarExpiries.length < 2 &&
          !window.confirm("Every leg of this Calendar is on " + calendarExpiries[0] +
            ". A Calendar normally spans two or more expiries. Save anyway?")) {
        return;
      }
    }
    var body = payload();
    try {
      if (mode === "exit" && isLadderType(body.trade_type)) {
        if (!ladderHasExitedExitLeg()) {
          showFormError("Close needs an exit leg with an exit price and exit time");
          return;
        }
        await api("/trades/" + editingId + "/close", { method: "POST", body: JSON.stringify({ legs: body.legs }) });
      } else if (mode === "new") {
        await api("/trades", { method: "POST", body: JSON.stringify(body) });
      } else {
        await api("/trades/" + editingId, { method: "PUT", body: JSON.stringify(body) });
      }
      closeModal();
      await reloadCurrent();
    } catch (e) {
      showFormError(saveErrorText(e, "Could not save this trade. Check the legs and try again."));
    }
  });

  $("mloCloseTrade").addEventListener("click", async function () {
    showFormError("");
    var ladder = isLadderType($("mloType").value);
    if (ladder) {
      if (!ladderHasExitedExitLeg()) {
        showFormError("Close needs an exit leg with an exit price and exit time");
        return;
      }
      var entryErr = legEntryError();
      if (entryErr) {
        showFormError(entryErr);
        return;
      }
    } else if (!allLegsExited()) {
      showFormError("Close requires every leg to have an exit price and exit time");
      return;
    }
    try {
      await api("/trades/" + editingId + "/close", { method: "POST", body: JSON.stringify({ legs: readLegs() }) });
      closeModal();
      await reloadCurrent();
    } catch (e) {
      showFormError(saveErrorText(e, "Could not close this trade. Check the legs and try again."));
    }
  });

  function showAssignList(input) {
    var list = input.parentElement.querySelector(".mlo-combo-list");
    if (!list) return;
    var q = input.value.trim().toUpperCase();
    var hits = assignableTrades.filter(function (t) {
      if (!q) return true;
      var hay = ((t.trade_no == null ? "" : t.trade_no) + " " + t.instrument + " " + tradeChoiceExpiry(t) + " " + t.trade_type).toUpperCase();
      return hay.indexOf(q) >= 0;
    }).slice(0, 30);
    list.innerHTML = hits.length ? hits.map(function (t) {
      return '<button type="button" data-trade="' + esc(t.id) + '" data-leg="' + esc(input.getAttribute("data-leg")) + '">' +
        esc(tradeChoiceLabel(t)) + "</button>";
    }).join("") : '<div class="mlo-combo-group">No matching trade</div>';
    list.hidden = false;
  }

  async function deleteOrphan(legId) {
    var leg = orphanLegs.filter(function (item) { return item.id === legId; })[0];
    var name = leg && leg.instrument ? leg.instrument + " orphan fill" : "orphan fill";
    if (!window.confirm("Delete this " + name + "?")) return;
    try {
      await api("/orphans/" + encodeURIComponent(legId), { method: "DELETE" });
      await loadActive(true);
    } catch (e) {
      setBanner(e.message || "Delete failed");
    }
  }

  async function assignOrphan(legId, tradeId) {
    try {
      await api("/orphans/" + encodeURIComponent(legId) + "/assign", {
        method: "POST",
        body: JSON.stringify({ trade_id: tradeId }),
      });
      await loadActive(true);
    } catch (e) {
      setBanner(e.message || "Could not assign the leg");
    }
  }

  async function orphanAsLadderMain(legId) {
    var leg = orphanLegs.filter(function (item) { return item.id === legId; })[0];
    var name = leg && leg.instrument ? leg.instrument : "this orphan";
    var detail = [
      leg && leg.side,
      leg && leg.option_type,
      leg && leg.strike_price != null ? leg.strike_price : "",
    ].filter(Boolean).join(" ");
    var label = detail ? name + " " + detail : name;
    if (!window.confirm("Create a new Ladder trade with " + label + " as the Main leg?")) return;
    try {
      var data = await api("/orphans/" + encodeURIComponent(legId) + "/as-main", { method: "POST" });
      var no = data && data.trade_no != null ? "#" + data.trade_no + " " : "";
      setBanner("Created Ladder " + no + "with this fill as Main. Open the Ladder Report tab to edit exits.");
      await loadActive(true);
    } catch (e) {
      setBanner(e.message || "Could not create Ladder from orphan");
    }
  }

  function normalizeTradeDate(raw) {
    var text = String(raw || "").trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(text)) return text;
    var match = text.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
    if (!match) return "";
    var dd = ("0" + match[1]).slice(-2);
    var mm = ("0" + match[2]).slice(-2);
    var iso = match[3] + "-" + mm + "-" + dd;
    var probe = new Date(iso + "T12:00:00Z");
    if (isNaN(probe.getTime())) return "";
    if (probe.getUTCDate() !== Number(dd) || (probe.getUTCMonth() + 1) !== Number(mm)) return "";
    return iso;
  }

  function openSyncModal() {
    $("mloSyncDate").value = todayISO();
    if ($("mloSyncBroker")) $("mloSyncBroker").value = "upstox";
    $("mloSyncErr").hidden = true;
    $("mloSyncErr").textContent = "";
    $("mloSyncModal").hidden = false;
  }

  function closeSyncModal() {
    $("mloSyncModal").hidden = true;
  }

  function brokerLabel(value) {
    if (value === "dhan") return "Dhan";
    if (value === "delta") return "Delta Exchange India";
    return "Upstox";
  }

  async function syncFromBroker(tradeDate, broker) {
    var btn = $("mloSyncUpstox");
    var label = btn.querySelector(".text");
    btn.disabled = true;
    if (label) label.textContent = "Syncing…";
    try {
      var data = await api("/sync/broker", {
        method: "POST",
        body: JSON.stringify({ trade_date: tradeDate, broker: broker }),
      });
      var dated = data.trade_date ? data.trade_date + ": " : "";
      setSyncBanner(brokerLabel(broker) + " " + dated + syncSummary(data), false);
      closeSyncModal();
      await reloadCurrent();
    } catch (e) {
      var message = (e && e.message) || "Sync failed";
      $("mloSyncErr").hidden = false;
      $("mloSyncErr").textContent = message;
      setSyncBanner(message, true);
    } finally {
      btn.disabled = false;
      if (label) label.textContent = "Sync frm Broker";
    }
  }

  var safePlan = null;
  var safeBusy = false;
  var safeMonthChoice = null;

  function fmtPlain(n, digits) {
    if (n == null || n === "" || Number.isNaN(Number(n))) return "—";
    return new Intl.NumberFormat("en-IN", { maximumFractionDigits: digits == null ? 2 : digits }).format(Number(n));
  }

  function safeCheckRow(title, gate, note) {
    if (!gate) return "";
    return '<div class="mlo-safe-check ' + (gate.ok ? "is-ok" : "is-bad") + '">' +
      '<span class="mlo-safe-pill">' + (gate.ok ? "PASS" : "FAIL") + "</span>" +
      "<div><strong>" + esc(title) + "</strong> " + esc(gate.message || "") +
      (note ? '<div class="mlo-meta">' + esc(note) + "</div>" : "") + "</div></div>";
  }

  function safeMonthPicker(plan) {
    if (!plan || !plan.late_month_available || !(plan.expiry_options || []).length) return "";
    var fromDay = plan.late_month_from_day || (plan.config && plan.config.late_month_from_day) || 20;
    var rows = plan.expiry_options.map(function (opt) {
      var checked = opt.choice === plan.month_choice ? " checked" : "";
      var rec = opt.recommended ? ' <span class="mlo-safe-rec">Recommended</span>' : "";
      var prem = opt.premium && opt.premium.value != null
        ? " · premium " + fmtPlain(opt.premium.value) + (opt.premium.ok ? " (in range)" : " (outside 800–1,200)")
        : "";
      return '<label class="mlo-safe-month' + (opt.choice === plan.month_choice ? " is-on" : "") + '">' +
        '<input type="radio" name="mloSafeMonth" value="' + esc(opt.choice) + '"' + checked + ">" +
        "<span><strong>" + esc(opt.label) + ":</strong> " + esc(opt.expiry_label || "—") + rec +
        '<span class="mlo-meta">' + esc(prem.replace(/^ · /, "")) + "</span></span></label>";
    }).join("");
    return '<div class="mlo-safe-months" role="radiogroup" aria-label="Buy-leg expiry">' +
      "<p>From the " + esc(fromDay) + "th, choose the buy-leg expiry. Sell legs use the weekly expiry after the nearest upcoming one. Nothing is created until you confirm.</p>" +
      rows + "</div>";
  }

  function renderSafePlan(plan, errorText) {
    safePlan = plan || null;
    if (plan && plan.month_choice) safeMonthChoice = plan.month_choice;
    var body = $("mloSafeBody");
    var err = $("mloSafeErr");
    if (!plan) {
      body.innerHTML = "";
    } else {
      var asOf = plan.as_of ? exitClockText(plan.as_of) : "";
      var head = '<p class="mlo-meta">NIFTY spot <strong>' + esc(fmtPlain(plan.spot)) + "</strong>" +
        " · ATM " + esc(fmtPlain(plan.atm, 0)) +
        (asOf ? " · " + esc(asOf) + " IST" : "") +
        " · " + (plan.market_open ? "Market open" : "Market closed — entries use last traded prices (LTP)") + "</p>";
      var cfg = plan.config || {};
      var checks = safeCheckRow("VIX", plan.vix) +
        safeCheckRow("Premium", plan.premium, cfg.premium_unit_note) +
        (plan.premium ? "" : '<div class="mlo-safe-check is-bad"><span class="mlo-safe-pill">FAIL</span><div><strong>Premium</strong> not computed.</div></div>');
      var rows = (plan.legs || []).map(function (leg) {
        var lots = leg.lots + (leg.qty ? " (" + leg.qty + ")" : "");
        return "<tr><td>" + esc(leg.leg) + "</td><td>" + esc(leg.side) + "</td><td>" + esc(lots) + "</td><td>" +
          esc(leg.option_type) + "</td><td>" + esc(leg.strike) + "</td><td>" + esc(leg.expiry_label || "—") + "</td><td>" +
          esc(fmtPlain(leg.ltp)) + "</td></tr>";
      }).join("");
      var table = rows
        ? '<div class="mlo-table-wrap so-table-wrap"><table class="mlo-table so-table mlo-safe-legs"><thead><tr>' +
          "<th>Leg</th><th>Side</th><th>Lots (qty)</th><th>CE/PE</th><th>Strike</th><th>Expiry</th><th>LTP</th></tr></thead><tbody>" +
          rows + "</tbody></table></div>"
        : "";
      var monthLabel = (plan.legs || []).filter(function (l) { return l.expiry_kind === "NEXT_MONTH"; }).map(function (l) { return l.expiry_label; })[0] || "—";
      var weekLabel = (plan.legs || []).filter(function (l) { return l.expiry_kind === "NEXT_WEEKLY"; }).map(function (l) { return l.expiry_label; })[0] || "—";
      var expiries = plan.next_month_expiry || plan.weekly_expiry
        ? '<p class="mlo-meta">' + esc(plan.month_choice === "LATE_MONTH" ? "Late month " : "Next month ") +
          esc(monthLabel) + " · Weekly expiry " + esc(weekLabel) + "</p>"
        : "";
      body.innerHTML = head + safeMonthPicker(plan) + checks + expiries + table +
        '<p class="mlo-meta mlo-safe-note">Paper trade for forward testing. Journal entry only. Entry price = current LTP, entry time = now. No broker order is placed.</p>';
      body.querySelectorAll('input[name="mloSafeMonth"]').forEach(function (input) {
        input.addEventListener("change", function () {
          if (!input.checked || input.value === safeMonthChoice) return;
          safeMonthChoice = input.value;
          loadSafePlan();
        });
      });
    }
    var message = errorText || (plan && !plan.can_create ? plan.message : "");
    err.hidden = !message;
    err.textContent = message || "";
    $("mloSafeConfirm").disabled = safeBusy || !(plan && plan.can_create);
  }

  function safePreviewPath() {
    return safeMonthChoice
      ? "/safe-calendar/preview?month_choice=" + encodeURIComponent(safeMonthChoice)
      : "/safe-calendar/preview";
  }

  async function loadSafePlan() {
    $("mloSafeConfirm").disabled = true;
    $("mloSafeBody").innerHTML = '<p class="mlo-meta">Checking NIFTY spot, India VIX, and option prices…</p>';
    $("mloSafeErr").hidden = true;
    try {
      renderSafePlan(await api(safePreviewPath()));
    } catch (e) {
      renderSafePlan(null, (e && e.message) || "Could not compute the Safe Calendar legs");
    }
  }

  function openSafeModal() {
    safePlan = null;
    safeMonthChoice = null;
    $("mloSafeModal").hidden = false;
    loadSafePlan();
  }

  function closeSafeModal() {
    $("mloSafeModal").hidden = true;
  }

  async function confirmSafeCalendar() {
    if (!safePlan || !safePlan.can_create || safeBusy) return;
    safeBusy = true;
    $("mloSafeConfirm").disabled = true;
    try {
      var data = await api("/safe-calendar", {
        method: "POST",
        body: JSON.stringify({ signature: safePlan.signature, month_choice: safePlan.month_choice || safeMonthChoice }),
      });
      if (data && data.created) {
        closeSafeModal();
        setSyncBanner(data.message || "Created Safe Calendar-NIFTY", false);
        await loadActive(true);
      } else {
        renderSafePlan((data && data.preview) || safePlan, (data && data.message) || "Not created");
      }
    } catch (e) {
      renderSafePlan(safePlan, (e && e.message) || "Not created");
    } finally {
      safeBusy = false;
      $("mloSafeConfirm").disabled = !(safePlan && safePlan.can_create);
    }
  }

  $("mloSafeCalendar").addEventListener("click", openSafeModal);
  $("mloSafeCancel").addEventListener("click", closeSafeModal);
  $("mloSafeClose").addEventListener("click", closeSafeModal);
  $("mloSafeRefresh").addEventListener("click", loadSafePlan);
  $("mloSafeConfirm").addEventListener("click", confirmSafeCalendar);

  $("mloSyncCancel").addEventListener("click", closeSyncModal);
  $("mloSyncClose").addEventListener("click", closeSyncModal);
  $("mloSyncForm").addEventListener("submit", function (ev) {
    ev.preventDefault();
    var day = normalizeTradeDate($("mloSyncDate").value);
    if (!day) {
      $("mloSyncErr").hidden = false;
      $("mloSyncErr").textContent = "Choose a trade date (YYYY-MM-DD or DD/MM/YYYY)";
      return;
    }
    var broker = ($("mloSyncBroker") && $("mloSyncBroker").value) || "upstox";
    syncFromBroker(day, broker);
  });

  $("mloActive").addEventListener("input", function (ev) {
    var input = ev.target.closest(".mlo-orphan-assign input");
    if (input) showAssignList(input);
  });
  $("mloActive").addEventListener("focusin", function (ev) {
    var input = ev.target.closest && ev.target.closest(".mlo-orphan-assign input");
    if (input) showAssignList(input);
  });

  function narrowScreen() {
    return window.matchMedia("(max-width: 767px)").matches;
  }

  function setChevron(btn, open) {
    if (!btn) return;
    var icon = btn.querySelector("i");
    if (icon) icon.className = open ? "fas fa-chevron-up" : "fas fa-chevron-down";
    btn.setAttribute("aria-expanded", open ? "true" : "false");
    btn.setAttribute("aria-label", open ? "Collapse" : "Expand");
  }

  function toggleTradeCard(card) {
    if (!card) return;
    var trade = tradeById(card.getAttribute("data-id"));
    if (!trade) return;
    var body = card.querySelector(".mlo-row-body");
    var willOpen = !!(body && body.hidden);
    if (body) body.hidden = !willOpen;
    card.classList.toggle("is-open", willOpen);
    if (willOpen) {
      expandedTrades[trade.id] = true;
      paintTradePayoff(trade, false);
    } else delete expandedTrades[trade.id];
    setChevron(card.querySelector("[data-act='toggle']"), willOpen);
  }

  function toggleOrphanCard(card) {
    if (!card) return;
    var id = card.getAttribute("data-leg");
    var willOpen = !card.classList.contains("is-open");
    card.classList.toggle("is-open", willOpen);
    if (id) {
      if (willOpen) expandedOrphans[id] = true;
      else delete expandedOrphans[id];
    }
    setChevron(card.querySelector(".mlo-orphan-summary [data-act='toggle']"), willOpen);
  }

  async function onTradeListClick(ev) {
    var pick = ev.target.closest("button[data-trade]");
    if (pick) {
      var legId = pick.getAttribute("data-leg");
      var tradeId = pick.getAttribute("data-trade");
      if (legId && tradeId) await assignOrphan(legId, tradeId);
      return;
    }
    var btn = ev.target.closest("button[data-act]");
    if (!btn && narrowScreen()) {
      if (ev.target.closest("a, input, select, textarea")) return;
      var orphanHit = ev.target.closest(".mlo-orphan-summary");
      if (orphanHit) {
        toggleOrphanCard(orphanHit.closest(".mlo-orphan"));
        return;
      }
      var rowHit = ev.target.closest(".mlo-row-summary, .mlo-ladder-row");
      if (rowHit) toggleTradeCard(rowHit.closest(".mlo-trade"));
      return;
    }
    if (!btn) return;
    if (btn.closest(".mlo-orphan") && btn.getAttribute("data-act") === "as-main") {
      var mainId = btn.closest(".mlo-orphan").getAttribute("data-leg");
      if (mainId) await orphanAsLadderMain(mainId);
      return;
    }
    if (btn.closest(".mlo-orphan") && btn.getAttribute("data-act") === "delete") {
      var orphanId = btn.closest(".mlo-orphan").getAttribute("data-leg");
      if (orphanId) await deleteOrphan(orphanId);
      return;
    }
    if (btn.closest(".mlo-orphan") && btn.getAttribute("data-act") === "toggle") {
      toggleOrphanCard(btn.closest(".mlo-orphan"));
      return;
    }
    var card = btn.closest(".mlo-trade");
    if (!card) return;
    var trade = tradeById(card.getAttribute("data-id"));
    if (!trade) return;
    var act = btn.getAttribute("data-act");
    if (act === "toggle") {
      toggleTradeCard(card);
      return;
    }
    if (act === "edit") openModal("edit", trade);
    if (act === "exit") openModal("exit", trade);
    if (act === "delete") {
      if (!window.confirm("Delete this " + trade.instrument + " trade?")) return;
      try {
        await api("/trades/" + trade.id, { method: "DELETE" });
        await reloadCurrent();
      } catch (e) {
        setBanner(e.message || "Delete failed");
      }
    }
  }

  document.querySelectorAll(".bf-tab").forEach(function (btn) {
    btn.addEventListener("click", function () { showTab(btn.dataset.tab); });
  });
  $("mloApplyFilters").addEventListener("click", loadReport);
  $("mloReportTable").querySelector("thead").addEventListener("click", function (ev) {
    var th = ev.target.closest("th[data-sort]");
    if (!th) return;
    var key = th.getAttribute("data-sort");
    if (reportSort.key === key) reportSort.dir *= -1;
    else { reportSort.key = key; reportSort.dir = 1; }
    renderReport();
  });
  function toggleReportRow(row) {
    if (!row) return;
    var host = row.parentNode;
    var detail = host ? host.querySelector('[data-detail="' + row.getAttribute("data-idx") + '"]') : null;
    if (!detail) return;
    detail.hidden = !detail.hidden;
    var open = !detail.hidden;
    row.classList.toggle("is-open", open);
    row.setAttribute("aria-expanded", open ? "true" : "false");
    var icon = row.querySelector(".mlo-report-chevron");
    if (icon) icon.className = "fas mlo-report-chevron " + (open ? "fa-chevron-up" : "fa-chevron-down");
    var expandBtn = row.querySelector(".mlo-expand");
    if (expandBtn) expandBtn.setAttribute("aria-expanded", open ? "true" : "false");
  }

  function bindLogBody(id) {
    var body = $(id);
    if (!body) return;
    body.addEventListener("click", function (ev) {
      var row = ev.target.closest(".mlo-report-row");
      if (!row) return;
      if (ev.target.closest("a, input, select, textarea")) return;
      toggleReportRow(row);
    });
    body.addEventListener("keydown", function (ev) {
      if (ev.key !== "Enter" && ev.key !== " ") return;
      var row = ev.target.closest(".mlo-report-row");
      if (!row || ev.target !== row) return;
      ev.preventDefault();
      toggleReportRow(row);
    });
  }

  bindLogBody("mloReportBody");
  bindLogBody("mloCalendarBody");

  function playAlert(file) {
    try {
      var audio = new Audio(file);
      var played = audio.play();
      if (played && typeof played.catch === "function") played.catch(function () {});
    } catch (e) { /* autoplay can be blocked until a click */ }
  }

  function isNiftyInstrument(trade) {
    return String((trade && trade.instrument) || "").trim().toUpperCase() === "NIFTY";
  }

  function niftyAdjAudioStorageKey(kind) {
    return "mloNiftyAdjAudio:" + kind;
  }

  function playNiftyAdjAudioIfDue(kind, file) {
    var storageKey = niftyAdjAudioStorageKey(kind);
    var now = Date.now();
    var last = 0;
    try {
      last = Number(localStorage.getItem(storageKey)) || 0;
    } catch (e) {
      last = 0;
    }
    if (!isFinite(last) || last < 0) last = 0;
    if (last && now - last < NIFTY_ADJ_AUDIO_MS) return;
    try {
      localStorage.setItem(storageKey, String(now));
    } catch (e) { /* private mode: still play this pass */ }
    playAlert(file);
  }

  function considerAlert(key, active, message, file, useBanner, skipAudio) {
    if (!active) {
      alertLatch[key] = false;
      return;
    }
    if (alertLatch[key]) return;
    alertLatch[key] = true;
    if (!skipAudio) playAlert(file);
    if (useBanner) return;
    if (message) window.alert(message);
  }

  var SAFE_EXIT_AUDIO_PREFIX = "mloSafeExit:";
  var safeExitPlayed = {};

  /** Audio once per trade, condition, and IST day (alert keys end with the date). Survives reloads. */
  function playSafeExitAudioOnce(key) {
    if (!key || safeExitPlayed[key]) return;
    safeExitPlayed[key] = true;
    var storageKey = SAFE_EXIT_AUDIO_PREFIX + key;
    try {
      if (localStorage.getItem(storageKey)) return;
      var today = todayISO();
      for (var i = localStorage.length - 1; i >= 0; i--) {
        var k = localStorage.key(i);
        if (k && k.indexOf(SAFE_EXIT_AUDIO_PREFIX) === 0 && k.slice(-10) !== today) localStorage.removeItem(k);
      }
      localStorage.setItem(storageKey, String(Date.now()));
    } catch (e) { /* private mode: the in-page latch still dedupes */ }
    playAlert("adjustment_exit.mp3");
  }

  function setSafeExitBanner(messages) {
    var el = $("mloSafeExitBanner");
    if (!el) return;
    el.hidden = !messages.length;
    el.innerHTML = messages.map(function (m) { return "<div>" + esc(m) + "</div>"; }).join("");
  }

  function handleAlerts(trades) {
    var seen = {};
    var straddleAdj = false;
    var niftyAdj = false;
    var niftyExit = false;
    var safeMessages = [];
    (trades || []).forEach(function (t) {
      if (!t || (t.status && t.status !== "ACTIVE")) return;
      if (isSafeCalendar(t)) {
        ((t.safe_calendar && t.safe_calendar.exit_alerts) || []).forEach(function (a) {
          if (a && a.message) safeMessages.push(a.message);
          if (a) playSafeExitAudioOnce(a.key);
        });
      }
      var id = t.id || ((t.trade_type || "") + ":" + (t.instrument || ""));
      var pairKey = (t.ltp_ratio_ce_leg_id || "") + "+" + (t.ltp_ratio_pe_leg_id || "");
      var adjKey = isRatioTrade(t) ? (id + ":adj:" + pairKey) : (id + ":adj");
      var exitKey = id + ":exit";
      seen[adjKey] = true;
      seen[exitKey] = true;
      if (isRatioTrade(t) && t.adjustment_alert) straddleAdj = true;
      var nifty = isNiftyInstrument(t);
      if (nifty && t.adjustment_alert) niftyAdj = true;
      if (nifty && t.exit_adjustment_alert) niftyExit = true;
      considerAlert(
        adjKey,
        !!t.adjustment_alert,
        t.adjustment_message || "Adjustment",
        "adjustment.mp3",
        isRatioTrade(t),
        nifty
      );
      considerAlert(exitKey, !!t.exit_adjustment_alert, "Exit Adjustment", "adjustment_exit.mp3", false, nifty);
    });
    setAdjBanner(straddleAdj);
    setSafeExitBanner(safeMessages);
    if (niftyAdj) playNiftyAdjAudioIfDue("adjustment", "adjustment.mp3");
    if (niftyExit) playNiftyAdjAudioIfDue("adjustment_exit", "adjustment_exit.mp3");
    Object.keys(alertLatch).forEach(function (key) {
      if (!seen[key]) alertLatch[key] = false;
    });
  }

  function pollAlertsOnly() {
    api("/trades/active").then(function (data) {
      handleAlerts(data.trades || []);
    }).catch(function () {});
  }

  $("mloSpot").addEventListener("input", scheduleModalPayoff);

  function payoffSnapshot(key, spot, livePnl, force) {
    var now = Date.now();
    var spotNum = spot != null && spot !== "" && !isNaN(Number(spot)) ? Number(spot) : null;
    var row = payoffClock[key];
    if (!row) {
      payoffClock[key] = { spot: spotNum, livePnl: livePnl, at: now };
      return payoffClock[key];
    }
    if (force || now - row.at >= PAYOFF_REFRESH_MS) {
      if (spotNum != null) row.spot = spotNum;
      row.livePnl = livePnl;
      row.at = now;
    } else if (row.spot == null && spotNum != null) {
      row.spot = spotNum;
      row.at = now;
    }
    if (row.livePnl == null && livePnl != null && !force && now - row.at < PAYOFF_REFRESH_MS) {
      row.livePnl = livePnl;
    }
    return row;
  }

  function tradeCurrentPrice(trade) {
    if (!trade) return null;
    if (trade.spot_ltp != null && !isNaN(Number(trade.spot_ltp)) && Number(trade.spot_ltp) > 0) {
      return Number(trade.spot_ltp);
    }
    if (trade.future_ltp != null && !isNaN(Number(trade.future_ltp)) && Number(trade.future_ltp) > 0) {
      return Number(trade.future_ltp);
    }
    return null;
  }

  function paintTradePayoff(trade, force) {
    if (!trade || !window.MultiLegPayoff) return;
    var host = document.querySelector('[data-payoff="' + trade.id + '"]');
    if (!host) return;
    var body = host.closest(".mlo-row-body");
    if (body && body.hidden) return;
    var spot = tradeCurrentPrice(trade);
    var snap = payoffSnapshot(String(trade.id), spot, trade.total_pnl, force);
    window.MultiLegPayoff.renderPayoff(host, {
      legs: isLadderType(trade.trade_type) ? ladderPayoffLegs(trade.legs || []) : (trade.legs || []),
      spot: snap.spot,
      instrument: trade.instrument,
      livePnl: snap.livePnl,
      asOf: todayISO(),
      multiExpiry: isCalendarType(trade),
    });
  }

  function paintExpandedPayoffs(force) {
    activeTrades.concat(ladderTrades).forEach(function (trade) {
      if (!expandedTrades[trade.id]) return;
      paintTradePayoff(trade, force);
    });
  }

  function modalClockKey() {
    var inst = $("mloInstrument").value.trim().toUpperCase();
    return "modal:" + (editingId || "new") + ":" + inst;
  }

  function modalLivePnl() {
    if ($("mloType") && isLadderType($("mloType").value) && $("mloModal") && !$("mloModal").hidden) {
      var preview = ladderFormLivePnl();
      if (preview != null) return preview;
    }
    if (!editingId) return null;
    var trade = tradeById(editingId);
    return trade ? trade.total_pnl : null;
  }

  function modalSpotCandidate() {
    var inst = $("mloInstrument").value.trim().toUpperCase();
    if (editingId) {
      var trade = tradeById(editingId);
      var fromTrade = tradeCurrentPrice(trade);
      if (fromTrade != null) return fromTrade;
    }
    if (lastInstrumentSpot[inst] != null) return lastInstrumentSpot[inst];
    return null;
  }

  function contractKey(inst, strike, right, expiry) {
    return [inst, strike, right, expiry].join("|");
  }

  function applyContractLotToRow(row, contractLot, inst) {
    if (!(contractLot > 0) || !row) return;
    var lotField = row.querySelector('[data-f="lot_size"]');
    if (isCryptoInstrument(inst)) {
      row.dataset.contractLot = String(cryptoQtyPerLot(inst) || contractLot);
      if (lotField && lotField.value === "" && lotField.dataset.auto !== "") {
        row.dataset.canonicalLot = "1";
        row.dataset.lotSize = "1";
        lotField.value = sizeInputFromCanonical(1, inst, row);
        lotField.dataset.auto = "1";
      }
      refreshLotFieldHint(lotField);
      return;
    }
    var known = Number(row.dataset.contractLot);
    if (lotField && lotField.dataset.auto === "" && lotField.value.trim() !== "" && !(known > 0)) {
      var typedLots = Number(lotField.value);
      row.dataset.contractLot = String(contractLot);
      if (formSizeUnit() === "lots" && typedLots > 0) {
        var canonical = sizeStoredAsLots(inst) ? Math.max(1, Math.round(typedLots)) : typedLots * contractLot;
        row.dataset.canonicalLot = String(canonical);
        row.dataset.lotSize = String(canonical);
        lotField.value = sizeInputFromCanonical(canonical, inst, row);
      }
      refreshLotFieldHint(lotField);
      return;
    }
    row.dataset.contractLot = String(contractLot);
    var canonicalStored = Number(row.dataset.canonicalLot || row.dataset.lotSize);
    if (lotField && lotField.dataset.auto === "1" && canonicalStored > 0) {
      // Re-paint once contractLot is known so units (e.g. 65) never show as lots.
      lotField.value = sizeInputFromCanonical(canonicalStored, inst, row, formSizeUnit());
      refreshLotFieldHint(lotField);
      return;
    }
    if (lotField && lotField.value === "" && lotField.dataset.auto !== "") {
      if (sizeStoredAsLots(inst)) {
        row.dataset.canonicalLot = "1";
        row.dataset.lotSize = "1";
        lotField.value = sizeInputFromCanonical(1, inst, row);
      } else {
        row.dataset.canonicalLot = String(contractLot);
        row.dataset.lotSize = String(contractLot);
        lotField.value = sizeInputFromCanonical(contractLot, inst, row);
      }
      lotField.dataset.auto = "1";
    }
    refreshLotFieldHint(lotField);
  }

  function ensureFormLots() {
    var inst = $("mloInstrument").value.trim().toUpperCase();
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      var strike = row.querySelector('[data-f="strike_price"]').value;
      var right = row.querySelector('[data-f="option_type"]').value;
      var expiryEl = row.querySelector('[data-f="leg_expiry_date"]');
      var expiry = (expiryEl && expiryEl.value) || $("mloExpiry").value;
      if (!inst || !strike || !right || !expiry || !(Number(strike) > 0)) return;
      var key = contractKey(inst, strike, right, expiry);
      var lotField = row.querySelector('[data-f="lot_size"]');
      if (row.dataset.lotKey && row.dataset.lotKey !== key) {
        row.dataset.lotSize = "";
        row.dataset.canonicalLot = "";
        delete row.dataset.lotKey;
        if (lotField && lotField.dataset.auto === "1") lotField.value = "";
      }
      if (lotCache[key]) {
        row.dataset.lotKey = key;
        applyContractLotToRow(row, lotCache[key], inst);
        return;
      }
      if (row.dataset.lotSize && !row.dataset.lotKey) {
        // Never cache total units as the per-lot size.
        if (Number(row.dataset.contractLot) > 0) {
          lotCache[key] = Number(row.dataset.contractLot);
          row.dataset.lotKey = key;
          applyContractLotToRow(row, lotCache[key], inst);
        }
        return;
      }
      if (row.dataset.lotKey === key && Number(row.dataset.lotSize) > 0) return;
      if (lotMiss[key] === true) return;
      if (typeof lotMiss[key] === "number" && Date.now() < lotMiss[key]) return;
      if (lotFlight[key]) return;
      var path = "/quote?instrument=" + encodeURIComponent(inst) +
        "&strike=" + encodeURIComponent(strike) +
        "&option_type=" + encodeURIComponent(right) +
        "&expiry=" + encodeURIComponent(expiry);
      lotFlight[key] = api(path).then(function (data) {
        var lot = data && data.quote && Number(data.quote.lot_size);
        if (lot > 0) {
          lotCache[key] = lot;
          delete lotMiss[key];
          if (row.dataset.lotKey === key || !row.dataset.lotKey) {
            row.dataset.lotKey = key;
            applyContractLotToRow(row, lot, inst);
          }
        } else {
          lotMiss[key] = true;
        }
      }).catch(function () {
        lotMiss[key] = Date.now() + 30000;
      }).then(function () {
        delete lotFlight[key];
        if ($("mloModal").hidden) return;
        renderModalPayoff(false);
      });
    });
  }

  function refreshLotFieldHint(lotInp) {
    if (!lotInp) return;
    var row = lotInp.closest(".mlo-leg");
    var inst = String($("mloInstrument").value || "").trim().toUpperCase();
    var unit = formSizeUnit();
    var per = cryptoQtyPerLot(inst);
    if (unit === "qty") {
      lotInp.placeholder = "Qty";
      lotInp.step = per != null ? String(per) : "1";
      lotInp.min = per != null ? String(per) : "1";
      lotInp.title = per != null
        ? ("Underlying qty · 1 lot = " + per + " " + (inst === "BITCOIN" ? "BTC" : "ETH"))
        : "Contract units (lot size × lots)";
      lotInp.setAttribute("aria-label", "Qty");
    } else {
      lotInp.placeholder = "Lots";
      lotInp.step = "1";
      lotInp.min = "1";
      lotInp.title = per != null
        ? ("1 lot = " + per + " " + (inst === "BITCOIN" ? "BTC" : "ETH") + " qty")
        : (row && Number(row.dataset.contractLot) > 0
          ? ("1 lot = " + row.dataset.contractLot + " units")
          : "Number of lots");
      lotInp.setAttribute("aria-label", "Lots");
    }
  }

  function refreshAllLotHints() {
    $("mloLegs").querySelectorAll('[data-f="lot_size"]').forEach(refreshLotFieldHint);
    refreshMoneyPlaceholders();
  }

  function refreshMoneyPlaceholders() {
    var crypto = isCryptoInstrument($("mloInstrument").value);
    var spot = $("mloSpot");
    var maxP = $("mloMaxProfit");
    if (spot) spot.placeholder = crypto ? "Spot $" : "Spot";
    if (maxP) maxP.placeholder = crypto ? "Max profit $" : "";
    $("mloLegs").querySelectorAll('[data-f="entry_price"]').forEach(function (inp) {
      inp.placeholder = crypto ? "Entry $" : "Entry price";
    });
    $("mloLegs").querySelectorAll('[data-f="exit_price"], [data-panel="exit_price"]').forEach(function (inp) {
      inp.placeholder = crypto ? "Exit $" : "Exit price";
    });
  }

  function onQtyUnitChange(prevUnit, nextUnit) {
    var inst = String($("mloInstrument").value || "").trim().toUpperCase();
    $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
      var lotInp = row.querySelector('[data-f="lot_size"]');
      if (!lotInp || lotInp.value.trim() === "") {
        refreshLotFieldHint(lotInp);
        return;
      }
      var canonical = canonicalFromSizeInput(lotInp.value, inst, row, prevUnit);
      if (canonical != null) {
        row.dataset.canonicalLot = String(canonical);
        row.dataset.lotSize = String(canonical);
        lotInp.value = sizeInputFromCanonical(canonical, inst, row, nextUnit);
      }
      refreshLotFieldHint(lotInp);
    });
    scheduleModalPayoff();
  }

  function formPayoffLegs() {
    var instrument = String($("mloInstrument").value || "").trim().toUpperCase();
    if (isLadderType($("mloType").value)) {
      var anchor = ladderAnchorFromForm();
      if (!anchor) return [];
      var built = [{
        qualifier: "MAIN",
        side: anchor.side,
        option_type: anchor.option_type,
        strike_price: anchor.strike_price,
        entry_price: anchor.entry,
        lot_size: anchor.qty,
        qty: effectiveLegQty(instrument, anchor.qty),
        ltp: anchor.ltp,
      }];
      $("mloLegs").querySelectorAll(".mlo-leg").forEach(function (row) {
        if (ladderRowRole(row) !== "EXIT") return;
        var pxEl = row.querySelector('[data-f="exit_price"]');
        var lotEl = row.querySelector('[data-f="lot_size"]');
        var clockEl = row.querySelector('[data-f="exit_clock"]');
        if (!pxEl || pxEl.value.trim() === "") return;
        var exitCanonical = lotEl && lotEl.value.trim() !== ""
          ? canonicalFromSizeInput(lotEl.value, instrument, row)
          : 0;
        built.push({
          qualifier: "EXIT",
          side: "SELL",
          option_type: anchor.option_type,
          strike_price: anchor.strike_price,
          entry_price: anchor.entry,
          lot_size: exitCanonical,
          qty: effectiveLegQty(instrument, exitCanonical),
          exit_price: Number(pxEl.value),
          exit_time: clockEl && parseClock(clockEl.value) ? "set" : null,
        });
      });
      return ladderPayoffLegs(built);
    }
    return Array.prototype.map.call($("mloLegs").querySelectorAll(".mlo-leg"), function (row) {
      function val(name) {
        var field = row.querySelector('[data-f="' + name + '"]');
        return field ? field.value : "";
      }
      var exitPx = val("exit_price");
      var exitDay = val("exit_date");
      var exitClock = val("exit_clock");
      var exited = exitPx !== "" && !!exitDay && !!parseClock(exitClock);
      var lotField = row.querySelector('[data-f="lot_size"]');
      var typedLot = val("lot_size").trim();
      var cleared = !!(lotField && lotField.dataset.auto === "" && typedLot === "");
      var lot = typedLot !== ""
        ? canonicalFromSizeInput(typedLot, instrument, row)
        : (cleared ? NaN : Number(row.dataset.canonicalLot || row.dataset.lotSize));
      return {
        side: val("side"),
        option_type: val("option_type"),
        strike_price: val("strike_price") === "" ? null : Number(val("strike_price")),
        entry_price: val("entry_price") === "" ? null : Number(val("entry_price")),
        lot_size: lot,
        qty: effectiveLegQty(instrument, lot),
        exit_price: exited ? Number(exitPx) : null,
        exit_time: exited ? "set" : null,
        leg_expiry_date: val("leg_expiry_date") || null,
        ltp: row.dataset.ltp != null && row.dataset.ltp !== "" ? Number(row.dataset.ltp) : null,
      };
    });
  }

  function renderModalPayoff(force) {
    var host = $("mloPayoff");
    if (!host || $("mloModal").hidden || !window.MultiLegPayoff) return;
    ensureFormLots();
    var legs = formPayoffLegs();
    var lotPending = legs.some(function (leg) {
      return leg.strike_price > 0 && leg.entry_price != null && !(leg.lot_size > 0);
    });
    var lotLoading = lotPending && Object.keys(lotFlight).length > 0;
    var liveCandidate = modalSpotCandidate();
    var typed = Number($("mloSpot").value);
    var spot;
    var livePnl;
    if (liveCandidate == null) {
      spot = typed > 0 ? typed : null;
      var fresh = payoffSnapshot(modalClockKey(), null, modalLivePnl(), force);
      livePnl = fresh.livePnl;
    } else {
      var snap = payoffSnapshot(modalClockKey(), liveCandidate, modalLivePnl(), force);
      spot = snap.spot;
      livePnl = snap.livePnl;
    }
    window.MultiLegPayoff.renderPayoff(host, {
      legs: legs,
      spot: spot,
      instrument: $("mloInstrument").value.trim(),
      livePnl: livePnl,
      asOf: todayISO(),
      multiExpiry: isCalendarType($("mloType").value),
      note: lotPending
        ? (lotLoading
          ? "Lot size is still loading for a leg."
          : "Lot size is unavailable for a leg, so it is left off the curve.")
        : "",
    });
  }

  function scheduleModalPayoff() {
    if (!$("mloPayoff") || $("mloModal").hidden) return;
    clearTimeout(modalPayoffTimer);
    modalPayoffTimer = setTimeout(function () { renderModalPayoff(false); }, 200);
  }

  function refreshPayoffClock() {
    var apply = function () {
      paintExpandedPayoffs(true);
      if (!$("mloModal").hidden) renderModalPayoff(true);
    };
    if (!$("mloModal").hidden) {
      api("/trades/active").then(function (data) {
        (data.trades || []).forEach(function (trade) {
          var current = tradeById(trade.id);
          if (current) {
            current.spot_ltp = trade.spot_ltp;
            current.total_pnl = trade.total_pnl;
          }
          if (trade.spot_ltp != null && !isNaN(Number(trade.spot_ltp))) {
            lastInstrumentSpot[String(trade.instrument || "").toUpperCase()] = Number(trade.spot_ltp);
          }
        });
      }).catch(function () {}).then(apply);
      return;
    }
    activeTrades.forEach(function (trade) {
      if (trade.spot_ltp != null && !isNaN(Number(trade.spot_ltp))) {
        lastInstrumentSpot[String(trade.instrument || "").toUpperCase()] = Number(trade.spot_ltp);
      }
    });
    apply();
  }

  Promise.all([loadInstruments(), loadActive(true)]);
  $("mloActive").addEventListener("click", onTradeListClick);
  var ladderHost = $("mloLadder");
  if (ladderHost) ladderHost.addEventListener("click", onTradeListClick);
  pollTimer = setInterval(function () {
    if ($("mloModal").hidden && tab === "active") loadActive(true);
    else if ($("mloModal").hidden && tab === "ladder") loadLadder(true);
    else if ($("mloModal").hidden && tab === "calendar") loadCalendarLog();
    else pollAlertsOnly();
  }, 8000);
  payoffTimer = setInterval(refreshPayoffClock, PAYOFF_REFRESH_MS);
})();
