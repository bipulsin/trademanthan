/**
 * Independent OpenAlgo Charts Modal (powered by openalgo-charts v2.7.5)
 * Self-hosted under /openalgo-chart/vendor/ — does not touch SecurityChartEngine.
 *
 * Features:
 * - Blue bullish candles by default (#2962ff)
 * - Full widget terminal: saved layouts (IndexedDB), drawing templates, 113+ indicators,
 *   chart transforms (HA/Renko/P&F/Kagi), volume/market profile, fullscreen
 * - Quick toolbar buttons for Text, Arrow, Measure/Ruler, Custom Indicator, and Buy/Sell Orders
 * - Right-click chart order placement wired to TradeWithCTO Upstox /api/kairos/order
 */
import { darkTheme, registerIndicator } from "./vendor/openalgo-charts.js";
import { createWidget } from "./vendor/openalgo-charts.widget.js";
import "./vendor/openalgo-charts.indicators.js";
import "./vendor/openalgo-charts.transform.js";
import "./vendor/openalgo-charts.profile.js";
import "./vendor/openalgo-charts.trade.js";
import {
  WorkspaceRepository,
  createIndexedDbWorkspaceStorage,
  DrawingTemplateRepository,
  createIndexedDbDrawingTemplateStorage,
} from "./vendor/openalgo-charts.workspace.js";

const CSS_HREF = "openalgo-chart/openalgo-chart-modal.css?v=2";

const TWCTO_DARK_THEME = {
  ...darkTheme,
  upColor: "#2962ff",
  wickUpColor: "#2962ff",
};

let _backdrop = null;
let _mount = null;
let _symEl = null;
let _badgeEl = null;
let _statusEl = null;
let _activeWidget = null;
let _workspaces = null;
let _drawingTemplates = null;
let _customIndCounter = 0;

let _ctx = {
  symbol: "",
  exchange: "NSE",
  instrumentType: "FUT",
  instrumentKey: "",
  displaySymbol: "",
  lotSize: 1,
  lastPrice: null,
};

function ensureStylesheet() {
  if (document.querySelector('link[data-oac-css="2"]')) return;
  const link = document.createElement("link");
  link.rel = "stylesheet";
  link.href = CSS_HREF;
  link.setAttribute("data-oac-css", "2");
  document.head.appendChild(link);
}

function ensureRepositories() {
  if (!_workspaces) {
    try {
      _workspaces = new WorkspaceRepository({
        storage: createIndexedDbWorkspaceStorage("twcto-oac-workspaces"),
      });
    } catch (_) {
      _workspaces = null;
    }
  }
  if (!_drawingTemplates) {
    try {
      _drawingTemplates = new DrawingTemplateRepository({
        storage: createIndexedDbDrawingTemplateStorage("twcto-oac-draw-templates"),
      });
    } catch (_) {
      _drawingTemplates = null;
    }
  }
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

function createTradeWithCTOFeed(initialSymbol, initialExchange, initialType, initialKey) {
  let activeType = initialType || "FUT";
  return {
    async getBars(req) {
      const reqSym = String((req && req.symbol) || initialSymbol || "").toUpperCase();
      const reqExch = String((req && req.exchange) || initialExchange || "NSE").toUpperCase();
      const tf = mapIntervalToApi(req && req.interval);
      const tryFetch = async (itype, ikOverride) => {
        const qs = new URLSearchParams({
          symbol: reqSym,
          instrument_type: itype,
          exchange: reqExch,
          timeframe: tf,
        });
        if (ikOverride) qs.set("instrument_key", ikOverride);
        const url = apiBase() + "/api/chart/candles?" + qs.toString();
        return fetch(url, {
          cache: "no-store",
          headers: { Authorization: "Bearer " + authToken() },
        });
      };

      // Reset to requested type if user typed a new symbol in symbol search.
      const useType = reqSym === initialSymbol ? activeType : initialType || "FUT";
      const passKey = reqSym === initialSymbol && useType === initialType ? initialKey : "";
      let res = await tryFetch(useType, passKey);

      // Non-F&O symbols (e.g. PIDILITIND) have no current-month FUT contract -> fallback to EQ.
      if (res.status === 400 && useType === "FUT") {
        const fallbackRes = await tryFetch("EQ", "");
        if (fallbackRes.ok) {
          res = fallbackRes;
          if (reqSym === initialSymbol) activeType = "EQ";
          _ctx.instrumentType = "EQ";
        }
      }

      if (!res.ok) {
        throw new Error("Failed to load candles (" + res.status + ")");
      }
      const data = await res.json();
      const resolvedType =
        String((data && data.instrument_type) || _ctx.instrumentType || useType).toUpperCase() === "EQUITY"
          ? "EQ"
          : String((data && data.instrument_type) || useType).toUpperCase();
      _ctx.instrumentType = resolvedType;
      if (_badgeEl) _badgeEl.textContent = resolvedType + " · " + tf;
      if (data && data.instrument_key) {
        _ctx.instrumentKey = data.instrument_key;
        _ctx.displaySymbol = data.display_symbol || reqSym;
        _ctx.lotSize = Number(data.lot_size || 1) || 1;
        if (_symEl) _symEl.textContent = _ctx.displaySymbol + " · " + reqExch;
      }
      const raw = (data && data.bars) || [];
      const bars = raw
        .map((b) => ({
          time: Number(b.time),
          open: Number(b.open),
          high: Number(b.high),
          low: Number(b.low),
          close: Number(b.close),
          volume: Number(b.volume || 0),
        }))
        .filter((b) => Number.isFinite(b.time) && Number.isFinite(b.close));
      if (bars.length) {
        _ctx.lastPrice = bars[bars.length - 1].close;
      }
      return bars;
    },
  };
}

function activateDrawTool(toolCandidates) {
  if (!_activeWidget || !_activeWidget.draw) return;
  const draw = _activeWidget.draw;
  const list = Array.isArray(toolCandidates) ? toolCandidates : [toolCandidates];
  for (const t of list) {
    try {
      if (typeof draw.setActiveTool === "function") {
        draw.setActiveTool(t);
        return;
      }
      if (typeof draw.setTool === "function") {
        draw.setTool(t);
        return;
      }
      if (typeof draw.activateTool === "function") {
        draw.activateTool(t);
        return;
      }
    } catch (_) {
      // try next candidate
    }
  }
}

/* ---------- Order Ticket Sub-Modal ---------- */
function openOrderTicket(preset) {
  const p = preset || {};
  const sub = _backdrop.querySelector("[data-oac-order-modal]");
  if (!sub) return;
  const side = String(p.side || "BUY").toUpperCase() === "SELL" ? "SELL" : "BUY";
  const orderType = String(p.type || p.orderType || "MARKET").toUpperCase();
  const mappedType =
    orderType === "LIMIT" || orderType === "SL" || orderType === "SL-M" ? orderType : "MARKET";
  const priceVal = p.price != null ? Number(p.price) : _ctx.lastPrice;

  sub.querySelector("[data-oac-ord-sym]").value = _ctx.displaySymbol || _ctx.symbol;
  sub.querySelector("[data-oac-ord-side]").value = side;
  sub.querySelector("[data-oac-ord-type]").value = mappedType;
  sub.querySelector("[data-oac-ord-qty]").value = String(p.quantity || _ctx.lotSize || 1);
  sub.querySelector("[data-oac-ord-prod]").value = "I";
  sub.querySelector("[data-oac-ord-price]").value =
    priceVal != null && Number.isFinite(priceVal) ? priceVal.toFixed(2) : "";
  sub.querySelector("[data-oac-ord-trig]").value = "";
  const msg = sub.querySelector("[data-oac-ord-msg]");
  msg.hidden = true;
  msg.textContent = "";
  sub.hidden = false;
}

async function submitOrderTicket() {
  const sub = _backdrop.querySelector("[data-oac-order-modal]");
  const msg = sub.querySelector("[data-oac-ord-msg]");
  const btn = sub.querySelector("[data-oac-ord-submit]");
  const side = sub.querySelector("[data-oac-ord-side]").value;
  const order_type = sub.querySelector("[data-oac-ord-type]").value;
  const quantity = parseInt(sub.querySelector("[data-oac-ord-qty]").value, 10) || 0;
  const product = sub.querySelector("[data-oac-ord-prod]").value;
  const priceRaw = sub.querySelector("[data-oac-ord-price]").value.trim();
  const trigRaw = sub.querySelector("[data-oac-ord-trig]").value.trim();

  btn.disabled = true;
  msg.hidden = false;
  msg.className = "oac-submsg ok";
  msg.textContent = "Submitting " + side + " " + quantity + " " + (_ctx.displaySymbol || _ctx.symbol) + "…";

  try {
    const res = await fetch(apiBase() + "/api/kairos/order", {
      method: "POST",
      headers: {
        Authorization: "Bearer " + authToken(),
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        symbol: _ctx.symbol,
        instrument_type: _ctx.instrumentType || "FUT",
        instrument_key: _ctx.instrumentKey || null,
        exchange: _ctx.exchange || "NSE",
        side,
        order_type,
        quantity,
        product,
        price: priceRaw ? Number(priceRaw) : null,
        trigger_price: trigRaw ? Number(trigRaw) : null,
      }),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.detail || data.error || "Order failed (" + res.status + ")");
    }
    msg.className = "oac-submsg ok";
    msg.textContent = "Order placed: " + side + " " + quantity + " " + (data.symbol || _ctx.symbol);
  } catch (err) {
    msg.className = "oac-submsg err";
    msg.textContent = err && err.message ? err.message : String(err);
  } finally {
    btn.disabled = false;
  }
}

/* ---------- Custom Indicator Sub-Modal ---------- */
function openCustomIndicatorModal() {
  const sub = _backdrop.querySelector("[data-oac-ind-modal]");
  if (!sub) return;
  const msg = sub.querySelector("[data-oac-ind-msg]");
  msg.hidden = true;
  msg.textContent = "";
  sub.hidden = false;
}

function addCustomIndicatorFromForm() {
  const sub = _backdrop.querySelector("[data-oac-ind-modal]");
  const msg = sub.querySelector("[data-oac-ind-msg]");
  const name = (sub.querySelector("[data-oac-ind-name]").value || "Custom Line").trim();
  const kind = sub.querySelector("[data-oac-ind-kind]").value;
  const period = Math.max(1, parseInt(sub.querySelector("[data-oac-ind-period]").value, 10) || 20);
  const color = sub.querySelector("[data-oac-ind-color]").value || "#f59e0b";
  const expr = (sub.querySelector("[data-oac-ind-expr]").value || "(h + l + c) / 3").trim();

  if (!_activeWidget || !_activeWidget.chart) return;

  try {
    const id = "twcto_custom_" + (++_customIndCounter) + "_" + Date.now();
    let evalFn = null;
    if (kind === "expr") {
      // Safe per-bar math expression using (o, h, l, c, v, i, bars)
      // eslint-disable-next-line no-new-func
      evalFn = new Function("o", "h", "l", "c", "v", "i", "bars", "return (" + expr + ");");
    }

    registerIndicator({
      id,
      name,
      shortName: name,
      overlay: true,
      plots: [{ id: "line", title: name, color, lineWidth: 2 }],
      calc(bars) {
        const out = new Array(bars.length).fill(null);
        if (kind === "sma") {
          let sum = 0;
          for (let i = 0; i < bars.length; i++) {
            sum += bars[i].close;
            if (i >= period) sum -= bars[i - period].close;
            if (i >= period - 1) out[i] = sum / period;
          }
        } else if (kind === "ema") {
          const k = 2 / (period + 1);
          let ema = null;
          for (let i = 0; i < bars.length; i++) {
            ema = ema == null ? bars[i].close : bars[i].close * k + ema * (1 - k);
            if (i >= period - 1) out[i] = ema;
          }
        } else if (kind === "hl2") {
          for (let i = 0; i < bars.length; i++) {
            out[i] = (bars[i].high + bars[i].low) / 2;
          }
        } else {
          for (let i = 0; i < bars.length; i++) {
            const b = bars[i];
            const val = Number(evalFn(b.open, b.high, b.low, b.close, b.volume || 0, i, bars));
            if (Number.isFinite(val)) out[i] = val;
          }
        }
        return { line: out };
      },
    });

    _activeWidget.chart.addIndicator(id);
    sub.hidden = true;
  } catch (err) {
    msg.hidden = false;
    msg.className = "oac-submsg err";
    msg.textContent = "Indicator error: " + (err && err.message ? err.message : String(err));
  }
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
    '      <span class="oac-badge" data-oac-badge>FUT · 1m</span>' +
    "    </div>" +
    '    <div class="oac-tools">' +
    '      <button type="button" class="oac-tool-btn" data-oac-tool="text" title="Add Text annotation"><i class="fas fa-font"></i><span>Text</span></button>' +
    '      <button type="button" class="oac-tool-btn" data-oac-tool="arrow" title="Add Arrow"><i class="fas fa-location-arrow"></i><span>Arrow</span></button>' +
    '      <button type="button" class="oac-tool-btn" data-oac-tool="arrow-up" title="Arrow Up"><i class="fas fa-arrow-up"></i><span>Up</span></button>' +
    '      <button type="button" class="oac-tool-btn" data-oac-tool="arrow-down" title="Arrow Down"><i class="fas fa-arrow-down"></i><span>Down</span></button>' +
    '      <button type="button" class="oac-tool-btn" data-oac-tool="measure" title="Measure price &amp; bars"><i class="fas fa-ruler"></i><span>Measure</span></button>' +
    '      <button type="button" class="oac-tool-btn" data-oac-custom-ind title="Add Custom Indicator"><i class="fas fa-sliders-h"></i><span>Custom Ind</span></button>' +
    '      <button type="button" class="oac-tool-btn is-buy" data-oac-buy title="Place Buy Order"><i class="fas fa-plus-circle"></i><span>Buy</span></button>' +
    '      <button type="button" class="oac-tool-btn is-sell" data-oac-sell title="Place Sell Order"><i class="fas fa-minus-circle"></i><span>Sell</span></button>' +
    '      <button type="button" class="oac-close" data-oac-close aria-label="Close">&times;</button>' +
    "    </div>" +
    "  </div>" +
    '  <div class="oac-body">' +
    '    <div class="oac-status" data-oac-status hidden>Loading chart…</div>' +
    '    <div class="oac-mount" data-oac-mount></div>' +
    "  </div>" +
    /* Order Ticket Sub-Modal */
    '  <div class="oac-submodal" data-oac-order-modal hidden>' +
    '    <div class="oac-subcard">' +
    '      <h3><span>Place Order (Upstox)</span><button type="button" class="oac-close" data-oac-ord-close>&times;</button></h3>' +
    '      <div class="oac-form-grid">' +
    '        <div class="oac-field full"><label>Contract</label><input type="text" data-oac-ord-sym readonly /></div>' +
    '        <div class="oac-field"><label>Side</label><select data-oac-ord-side><option value="BUY">BUY</option><option value="SELL">SELL</option></select></div>' +
    '        <div class="oac-field"><label>Order Type</label><select data-oac-ord-type><option value="MARKET">MARKET</option><option value="LIMIT">LIMIT</option><option value="SL">SL</option><option value="SL-M">SL-M</option></select></div>' +
    '        <div class="oac-field"><label>Quantity</label><input type="number" min="1" step="1" data-oac-ord-qty /></div>' +
    '        <div class="oac-field"><label>Product</label><select data-oac-ord-prod><option value="I">Intraday (I)</option><option value="D">Delivery (D)</option></select></div>' +
    '        <div class="oac-field"><label>Price (Limit/SL)</label><input type="number" step="0.05" data-oac-ord-price /></div>' +
    '        <div class="oac-field"><label>Trigger Price (SL)</label><input type="number" step="0.05" data-oac-ord-trig /></div>' +
    "      </div>" +
    '      <div class="oac-submsg" data-oac-ord-msg hidden></div>' +
    '      <div class="oac-subactions">' +
    '        <button type="button" class="oac-tool-btn" data-oac-ord-close>Cancel</button>' +
    '        <button type="button" class="oac-tool-btn is-buy" data-oac-ord-submit>Confirm Order</button>' +
    "      </div>" +
    "    </div>" +
    "  </div>" +
    /* Custom Indicator Sub-Modal */
    '  <div class="oac-submodal" data-oac-ind-modal hidden>' +
    '    <div class="oac-subcard">' +
    '      <h3><span>Add Custom Indicator</span><button type="button" class="oac-close" data-oac-ind-close>&times;</button></h3>' +
    '      <div class="oac-form-grid">' +
    '        <div class="oac-field full"><label>Indicator Name</label><input type="text" data-oac-ind-name value="Custom EMA 9" /></div>' +
    '        <div class="oac-field"><label>Type</label><select data-oac-ind-kind><option value="ema">Custom EMA</option><option value="sma">Custom SMA</option><option value="hl2">Midpoint (H+L)/2</option><option value="expr">JS Formula</option></select></div>' +
    '        <div class="oac-field"><label>Period</label><input type="number" min="1" value="9" data-oac-ind-period /></div>' +
    '        <div class="oac-field"><label>Line Color</label><input type="color" value="#f59e0b" data-oac-ind-color /></div>' +
    '        <div class="oac-field full"><label>JS Formula (when JS Formula selected — vars: o, h, l, c, v)</label><input type="text" data-oac-ind-expr value="(h + l + c) / 3" /></div>' +
    "      </div>" +
    '      <div class="oac-submsg" data-oac-ind-msg hidden></div>' +
    '      <div class="oac-subactions">' +
    '        <button type="button" class="oac-tool-btn" data-oac-ind-close>Cancel</button>' +
    '        <button type="button" class="oac-tool-btn is-buy" data-oac-ind-submit>Add to Chart</button>' +
    "      </div>" +
    "    </div>" +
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

  // Quick Drawing Tools: Text, Arrow, Arrow Up/Down, Measure
  backdrop.querySelectorAll("[data-oac-tool]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const t = btn.getAttribute("data-oac-tool");
      if (t === "measure") activateDrawTool(["measure", "ruler"]);
      else if (t === "text") activateDrawTool(["text", "callout"]);
      else activateDrawTool([t]);
    });
  });

  // Custom Indicator modal
  backdrop.querySelector("[data-oac-custom-ind]").addEventListener("click", openCustomIndicatorModal);
  backdrop.querySelectorAll("[data-oac-ind-close]").forEach((b) =>
    b.addEventListener("click", () => {
      backdrop.querySelector("[data-oac-ind-modal]").hidden = true;
    })
  );
  backdrop.querySelector("[data-oac-ind-submit]").addEventListener("click", addCustomIndicatorFromForm);

  // Order Ticket modal
  backdrop.querySelector("[data-oac-buy]").addEventListener("click", () => openOrderTicket({ side: "BUY" }));
  backdrop.querySelector("[data-oac-sell]").addEventListener("click", () => openOrderTicket({ side: "SELL" }));
  backdrop.querySelectorAll("[data-oac-ord-close]").forEach((b) =>
    b.addEventListener("click", () => {
      backdrop.querySelector("[data-oac-order-modal]").hidden = true;
    })
  );
  backdrop.querySelector("[data-oac-ord-submit]").addEventListener("click", submitOrderTicket);

  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape" && _backdrop && !_backdrop.hidden) {
      const ord = _backdrop.querySelector("[data-oac-order-modal]");
      const ind = _backdrop.querySelector("[data-oac-ind-modal]");
      if (ord && !ord.hidden) {
        ord.hidden = true;
        return;
      }
      if (ind && !ind.hidden) {
        ind.hidden = true;
        return;
      }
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
  if (_backdrop) {
    const ord = _backdrop.querySelector("[data-oac-order-modal]");
    const ind = _backdrop.querySelector("[data-oac-ind-modal]");
    if (ord) ord.hidden = true;
    if (ind) ind.hidden = true;
    _backdrop.hidden = true;
  }
}

export async function openOpenAlgoChart(opts) {
  const cfg = opts || {};
  const symbol = String(cfg.symbol || "").toUpperCase();
  const exchange = String(cfg.exchange || "NSE").toUpperCase();
  const instrumentType = String(cfg.instrumentType || "FUT").toUpperCase();
  const instrumentKey = String(cfg.instrumentKey || "").trim();
  const interval = String(cfg.timeframe || "1m").toLowerCase();
  const defaultIndicators = Array.isArray(cfg.defaultIndicators) ? cfg.defaultIndicators : [];
  const priceLines = Array.isArray(cfg.priceLines) ? cfg.priceLines : [];
  const persistKey = cfg.persistKey === false ? false : String(cfg.persistKey || "twcto-openalgo-chart");

  if (!symbol) {
    window.alert("Missing symbol for OpenAlgo Chart");
    return;
  }

  ensureDom();
  ensureRepositories();
  closeOpenAlgoChart();

  _ctx = {
    symbol,
    exchange,
    instrumentType,
    instrumentKey,
    displaySymbol: cfg.displaySymbol || (symbol + (instrumentType === "FUT" ? " FUT" : "")),
    lotSize: Number(cfg.lotSize || 1) || 1,
    lastPrice: null,
  };

  _symEl.textContent = _ctx.displaySymbol + " · " + exchange;
  _badgeEl.textContent = instrumentType + " · " + interval;
  _statusEl.hidden = false;
  _statusEl.textContent = "Loading " + _ctx.displaySymbol + " (" + interval + ")…";
  _backdrop.hidden = false;

  try {
    const feed = createTradeWithCTOFeed(symbol, exchange, instrumentType, instrumentKey);
    const widgetOpts = {
      feed,
      symbol,
      exchange,
      interval,
      intervals: ["1m", "5m", "10m", "15m", "30m", "1h", "2h", "1d"],
      theme: TWCTO_DARK_THEME,
      timezone: "Asia/Kolkata",
      branding: false,
      mobile: "auto",
      drawingScope: "instrument",
      drawingToolbar: true,
      panels: true,
      shortcutsEditor: true,
      fullscreen: _backdrop.querySelector(".oac-dialog") || true,
      onOrder: (order) => {
        openOrderTicket(order || {});
      },
    };
    if (persistKey) widgetOpts.persist = persistKey;
    if (_workspaces) widgetOpts.workspaces = _workspaces;
    if (_drawingTemplates) widgetOpts.drawingTemplates = _drawingTemplates;

    const widget = createWidget(_mount, widgetOpts);
    _activeWidget = widget;

    // Apply requested default indicators (e.g. VWAP, EMA 9, EMA 21) if not already present.
    if (defaultIndicators.length && widget && widget.chart && typeof widget.chart.addIndicator === "function") {
      const existing = typeof widget.chart.indicators === "function" ? widget.chart.indicators() : [];
      const existingIds = new Set(existing.map((ind) => ind && ind.id).filter(Boolean));
      for (const spec of defaultIndicators) {
        if (!spec || !spec.id) continue;
        const instId = spec.instanceId ? String(spec.instanceId) : undefined;
        if (instId && existingIds.has(instId)) continue;
        try {
          const addOpts = instId ? { instanceId: instId } : {};
          widget.chart.addIndicator(spec.id, spec.params || {}, addOpts);
          if (instId) existingIds.add(instId);
        } catch (indErr) {
          if (window.console && window.console.warn) {
            window.console.warn("OpenAlgoChartModal default indicator:", spec.id, indErr);
          }
        }
      }
    }

    // Plot horizontal price lines (e.g. Camarilla R3/R4/R5, S3/S4/S5, Entry/SL/TP).
    if (priceLines.length && widget && widget.chart && typeof widget.chart.addPriceLine === "function") {
      for (let i = 0; i < priceLines.length; i++) {
        const pl = priceLines[i];
        const price = Number(pl && pl.price);
        if (!Number.isFinite(price)) continue;
        try {
          widget.chart.addPriceLine({
            id: pl.id || ("twcto_pl_" + i),
            price,
            color: pl.color || "#94a3b8",
            lineWidth: pl.lineWidth != null ? pl.lineWidth : 1.5,
            lineStyle: pl.lineStyle || (pl.dashed ? "dashed" : "solid"),
            badge: pl.badge || pl.title || undefined,
            leftLabel: pl.leftLabel || undefined,
            label: pl.label || undefined,
          });
        } catch (plErr) {
          if (window.console && window.console.warn) {
            window.console.warn("OpenAlgoChartModal price line:", pl, plErr);
          }
        }
      }
    }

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
