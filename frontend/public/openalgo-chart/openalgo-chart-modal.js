/**
 * Independent OpenAlgo Charts Modal (powered by openalgo-charts v2.7.5)
 * Self-hosted under /openalgo-chart/vendor/ — does not touch SecurityChartEngine.
 */
import { createWidget } from "./vendor/openalgo-charts.widget.js";
import "./vendor/openalgo-charts.indicators.js";

const CSS_HREF = "openalgo-chart/openalgo-chart-modal.css?v=1";

let _backdrop = null;
let _mount = null;
let _symEl = null;
let _badgeEl = null;
let _statusEl = null;
let _activeWidget = null;

function ensureStylesheet() {
  if (document.querySelector('link[data-oac-css="1"]')) return;
  const link = document.createElement("link");
  link.rel = "stylesheet";
  link.href = CSS_HREF;
  link.setAttribute("data-oac-css", "1");
  document.head.appendChild(link);
}

function apiBase() {
  if (typeof window.trademanthanApiBase === "function") {
    return window.trademanthanApiBase();
  }
  const h = window.location.hostname;
  if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
  return window.location.origin;
}

function authToken() {
  return localStorage.getItem("trademanthan_token") || "";
}

function mapIntervalToApi(interval) {
  const iv = String(interval || "1m").trim().toLowerCase();
  if (iv === "1m" || iv === "1") return "1m";
  if (iv === "5m" || iv === "5") return "5m";
  if (iv === "10m" || iv === "10") return "10m";
  if (iv === "15m" || iv === "15") return "15m";
  if (iv === "30m" || iv === "30") return "30m";
  if (iv === "1h" || iv === "1hr" || iv === "60m" || iv === "60") return "1hr";
  if (iv === "2h" || iv === "2hr" || iv === "120m") return "2h";
  if (iv === "1d" || iv === "d" || iv === "day") return "1d";
  return "1m";
}

function createTradeWithCTOFeed(symbol, exchange, instrumentKey) {
  return {
    async getBars(req) {
      const reqSym = String((req && req.symbol) || symbol || "").toUpperCase();
      const reqExch = String((req && req.exchange) || exchange || "NSE").toUpperCase();
      const tf = mapIntervalToApi(req && req.interval);
      if (_badgeEl) _badgeEl.textContent = tf;
      const qs = new URLSearchParams({
        symbol: reqSym,
        instrument_type: "EQ",
        exchange: reqExch,
        timeframe: tf,
      });
      if (instrumentKey && reqSym === symbol) {
        qs.set("instrument_key", instrumentKey);
      }
      const url = apiBase() + "/api/chart/candles?" + qs.toString();
      const res = await fetch(url, {
        cache: "no-store",
        headers: { Authorization: "Bearer " + authToken() },
      });
      if (!res.ok) {
        throw new Error("Failed to load candles (" + res.status + ")");
      }
      const data = await res.json();
      const raw = (data && data.bars) || [];
      return raw
        .map((b) => ({
          time: Number(b.time),
          open: Number(b.open),
          high: Number(b.high),
          low: Number(b.low),
          close: Number(b.close),
          volume: Number(b.volume || 0),
        }))
        .filter((b) => Number.isFinite(b.time) && Number.isFinite(b.close));
    },
  };
}

function ensureDom() {
  ensureStylesheet();
  if (_backdrop) return;

  const backdrop = document.createElement("div");
  backdrop.className = "oac-backdrop";
  backdrop.hidden = true;
  backdrop.innerHTML =
    '<div class="oac-dialog" role="dialog" aria-modal="true" aria-label="OpenAlgo Chart">' +
    '  <div class="oac-head">' +
    '    <div class="oac-title-wrap">' +
    '      <span class="oac-symbol" data-oac-sym>—</span>' +
    '      <span class="oac-badge" data-oac-badge>1m</span>' +
    '      <span class="oac-powered">OpenAlgo Charts</span>' +
    "    </div>" +
    '    <button type="button" class="oac-close" data-oac-close aria-label="Close">&times;</button>' +
    "  </div>" +
    '  <div class="oac-body">' +
    '    <div class="oac-status" data-oac-status hidden>Loading chart…</div>' +
    '    <div class="oac-mount" data-oac-mount></div>' +
    "  </div>" +
    "</div>";

  document.body.appendChild(backdrop);

  _backdrop = backdrop;
  _mount = backdrop.querySelector("[data-oac-mount]");
  _symEl = backdrop.querySelector("[data-oac-sym]");
  _badgeEl = backdrop.querySelector("[data-oac-badge]");
  _statusEl = backdrop.querySelector("[data-oac-status]");

  backdrop.querySelector("[data-oac-close]").addEventListener("click", closeOpenAlgoChart);
  backdrop.addEventListener("click", (ev) => {
    if (ev.target === backdrop) closeOpenAlgoChart();
  });
  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape" && _backdrop && !_backdrop.hidden) {
      closeOpenAlgoChart();
    }
  });
}

export function closeOpenAlgoChart() {
  if (_activeWidget) {
    try {
      if (typeof _activeWidget.destroy === "function") {
        _activeWidget.destroy();
      }
    } catch (_) {
      // ignore teardown errors
    }
    _activeWidget = null;
  }
  if (_mount) _mount.innerHTML = "";
  if (_backdrop) _backdrop.hidden = true;
}

export async function openOpenAlgoChart(opts) {
  const cfg = opts || {};
  const symbol = String(cfg.symbol || "").toUpperCase();
  const exchange = String(cfg.exchange || "NSE").toUpperCase();
  const instrumentKey = String(cfg.instrumentKey || "").trim();
  const interval = String(cfg.timeframe || "1m").toLowerCase();

  if (!instrumentKey) {
    window.alert("No Upstox instrument key resolved for " + symbol);
    return;
  }

  ensureDom();
  closeOpenAlgoChart();

  _symEl.textContent = symbol + " · " + exchange;
  _badgeEl.textContent = interval;
  _statusEl.hidden = false;
  _statusEl.textContent = "Loading " + symbol + " (" + interval + ")…";
  _backdrop.hidden = false;

  try {
    const feed = createTradeWithCTOFeed(symbol, exchange, instrumentKey);
    const widget = createWidget(_mount, {
      feed,
      symbol,
      exchange,
      interval,
      intervals: ["1m", "5m", "10m", "15m", "30m", "1h", "2h", "1d"],
      theme: "dark",
      timezone: "Asia/Kolkata",
      branding: false,
      mobile: "auto",
      persist: false,
    });
    _activeWidget = widget;

    // Hide loading overlay once widget renders.
    setTimeout(() => {
      if (_statusEl) _statusEl.hidden = true;
    }, 350);
  } catch (err) {
    if (_statusEl) {
      _statusEl.hidden = false;
      _statusEl.textContent = "Chart error: " + (err && err.message ? err.message : String(err));
    }
    if (window.console && window.console.error) {
      window.console.error("OpenAlgoChartModal:", err);
    }
  }
}
