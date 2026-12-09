/**
 * Universal Security Chart — TradingView Lightweight Charts + Upstox REST/WS.
 * Lazy-loaded; no chart instances until openSecurityChart() is called.
 */
(function (global) {
    'use strict';

    const API_BASE =
        global.location.hostname === 'localhost' || global.location.hostname === '127.0.0.1'
            ? 'http://localhost:8000'
            : global.location.origin;

    const TF_OPTIONS = ['1m', '5m', '10m', '15m', '30m', '1hr', '2h', '1d'];
    const LWC_URL =
        'https://unpkg.com/lightweight-charts@4.2.0/dist/lightweight-charts.standalone.production.js';
    const CSS_HREF = 'security-chart/security-chart-modal.css?v=15';
    const INTEL_JS = 'security-chart/trade-intelligence-panel.js?v=2';
    const HM_SCRIPTS = [
        'security-chart/indicators/rsi.js?v=1',
        'security-chart/indicators/williams-r.js?v=1',
        'security-chart/indicators/oscillator-pane.js?v=2',
        'security-chart/indicators/movingAverages.js?v=1',
        'security-chart/indicators/hilega-milega.js?v=2',
        'security-chart/indicators/macd-divergence.js?v=2',
    ];
    const CHART_UTIL_SCRIPTS = [
        'security-chart/chart/crosshair-format.js?v=1',
        'security-chart/chart/volume-visibility.js?v=1',
    ];
    const HM_PANE_DEFAULT_PX = 140;
    const HM_PANE_MIN_PX = 80;
    const HM_PANE_MAX_PX = 320;
    const MD_PANE_DEFAULT_PX = 160;
    const MD_PANE_MIN_PX = 100;
    const MD_PANE_MAX_PX = 360;
    const EMA_PERIOD_MIN = 2;
    const EMA_PERIOD_MAX = 200;
    const EMA_SLOT_DEFAULTS = [9, 30, 100];
    const EMA_COLORS = ['#eab308', '#38bdf8', '#f97316'];
    const RSI_PANE_DEFAULT_PX = 130;
    const RSI_PANE_MIN_PX = 70;
    const RSI_PANE_MAX_PX = 360;
    const WR_PANE_DEFAULT_PX = 130;
    const WR_PANE_MIN_PX = 70;
    const WR_PANE_MAX_PX = 360;
    const RSI_DEFAULTS = { period: 14, upper: 55, lower: 35 };
    const WR_DEFAULTS = { period: 14, upper: -25, lower: -75 };
    const INTEL_PANEL_MAX_PX = 380;
    const INTEL_PANEL_MIN_PX = 200;
    const INTEL_PANEL_DEFAULT_PX = 320;
    const LIVE_POLL_MS = 1000;

    const INITIAL_VISIBLE_BARS = 100;

    function isChartDarkTheme() {
        const t = document.body.getAttribute('data-theme');
        return !t || t === 'dark';
    }

    function chartThemeColors() {
        if (isChartDarkTheme()) {
            return {
                candleUp: '#38bdf8',
                candleDown: '#ef4444',
                vwap: '#ffffff',
                volumeUp: 'rgba(56,189,248,0.45)',
                volumeDown: 'rgba(239,68,68,0.45)',
            };
        }
        return {
            candleUp: '#2563eb',
            candleDown: '#ef4444',
            vwap: '#000000',
            volumeUp: 'rgba(37,99,235,0.55)',
            volumeDown: 'rgba(239,68,68,0.45)',
        };
    }
    const CHART_TZ = 'Asia/Kolkata';

    function istDateParts(utcSec) {
        const parts = new Intl.DateTimeFormat('en-US', {
            timeZone: CHART_TZ,
            year: 'numeric',
            month: '2-digit',
            day: '2-digit',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
            hour12: false,
        }).formatToParts(new Date(utcSec * 1000));
        function part(type) {
            const p = parts.find(function (x) {
                return x.type === type;
            });
            return p ? parseInt(p.value, 10) : 0;
        }
        return {
            year: part('year'),
            month: part('month'),
            day: part('day'),
            hour: part('hour'),
            minute: part('minute'),
            second: part('second'),
        };
    }

    /** LWC reads UTC fields for labels — shift so axis shows IST wall clock (NSE). */
    function utcUnixToChartTime(utcSec, daily) {
        const p = istDateParts(utcSec);
        if (daily) {
            const mm = String(p.month).padStart(2, '0');
            const dd = String(p.day).padStart(2, '0');
            return String(p.year) + '-' + mm + '-' + dd;
        }
        return Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second) / 1000;
    }

    function sessionDayKeyUtc(utcSec) {
        return new Date(utcSec * 1000).toLocaleDateString('en-CA', { timeZone: CHART_TZ });
    }

    /** Logical indices where a new IST trading session starts (after overnight/weekend gap). */
    function sessionBreakLogicalIndexes(bars) {
        const out = [];
        if (!bars || bars.length < 2) return out;
        for (let i = 1; i < bars.length; i++) {
            const prevUtc = bars[i - 1].utcTime != null ? bars[i - 1].utcTime : bars[i - 1].time;
            const curUtc = bars[i].utcTime != null ? bars[i].utcTime : bars[i].time;
            if (!Number.isFinite(prevUtc) || !Number.isFinite(curUtc)) continue;
            if (sessionDayKeyUtc(prevUtc) !== sessionDayKeyUtc(curUtc)) {
                out.push(i);
            }
        }
        return out;
    }

    function isDailyTimeframe(tf) {
        return String(tf || '').toLowerCase() === '1d';
    }

    function normalizeBarFromApi(bar, timeframe) {
        const utcTime = bar.time;
        const daily = isDailyTimeframe(timeframe);
        return {
            utcTime: utcTime,
            time: utcUnixToChartTime(utcTime, daily),
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume || 0,
        };
    }

    /** Format chart time values (IST wall clock stored in UTC fields). */
    function formatChartDisplayTime(time, withSuffix) {
        const LWC = global.LightweightCharts;
        if (LWC && LWC.isBusinessDay && LWC.isBusinessDay(time)) {
            return (
                time.year +
                '-' +
                String(time.month).padStart(2, '0') +
                '-' +
                String(time.day).padStart(2, '0')
            );
        }
        const sec = typeof time === 'number' ? time : time && time.timestamp;
        if (!Number.isFinite(sec)) return '';
        const d = new Date(sec * 1000);
        const hh = String(d.getUTCHours()).padStart(2, '0');
        const mi = String(d.getUTCMinutes()).padStart(2, '0');
        return withSuffix ? hh + ':' + mi + ' IST' : hh + ':' + mi;
    }

    function formatChartTimeIst(time) {
        return formatChartDisplayTime(time, true);
    }

    function clampEmaPeriod(n, fallback) {
        const p = Math.floor(Number(n));
        if (!Number.isFinite(p)) {
            const fb = Math.floor(Number(fallback));
            if (Number.isFinite(fb)) {
                return Math.max(EMA_PERIOD_MIN, Math.min(EMA_PERIOD_MAX, fb));
            }
            return EMA_SLOT_DEFAULTS[0];
        }
        return Math.max(EMA_PERIOD_MIN, Math.min(EMA_PERIOD_MAX, p));
    }

    function defaultEmaSlots() {
        return EMA_SLOT_DEFAULTS.map(function (period, i) {
            return { enabled: i === 0, period: period };
        });
    }

    function normalizeEmaSlots(config) {
        const slots = defaultEmaSlots();
        if (!config) return slots;
        if (Array.isArray(config.emas)) {
            config.emas.forEach(function (row, i) {
                if (i >= slots.length || !row) return;
                if (row.enabled != null) slots[i].enabled = !!row.enabled;
                if (row.period != null) slots[i].period = clampEmaPeriod(row.period, slots[i].period);
            });
            return slots;
        }
        if (config.emaEnabled != null) slots[0].enabled = !!config.emaEnabled;
        if (config.emaPeriod != null) slots[0].period = clampEmaPeriod(config.emaPeriod, slots[0].period);
        if (config.ema2Enabled != null) slots[1].enabled = !!config.ema2Enabled;
        if (config.ema2Period != null) slots[1].period = clampEmaPeriod(config.ema2Period, slots[1].period);
        if (config.ema3Enabled != null) slots[2].enabled = !!config.ema3Enabled;
        if (config.ema3Period != null) slots[2].period = clampEmaPeriod(config.ema3Period, slots[2].period);
        return slots;
    }

    function snapshotIndicators(modal) {
        const slots = modal.emaSlots && modal.emaSlots.length ? modal.emaSlots : defaultEmaSlots();
        return {
            emas: slots.map(function (s) {
                return { enabled: !!s.enabled, period: s.period };
            }),
            vwap: !!modal.vwapEnabled,
            volume: !!modal.volumeEnabled,
            hm: !!modal.hmEnabled,
            md: !!modal.mdEnabled,
            rsi: !!modal.rsiEnabled,
            williams: !!modal.wrEnabled,
            rsiPeriod: modal.rsiPeriod,
            rsiUpper: modal.rsiUpper,
            rsiLower: modal.rsiLower,
            wrPeriod: modal.wrPeriod,
            wrUpper: modal.wrUpper,
            wrLower: modal.wrLower,
        };
    }

    function applyIndicatorPrefs(modal, prefs) {
        if (!prefs || typeof prefs !== 'object') return false;
        if (Array.isArray(prefs.emas) && prefs.emas.length) {
            modal.emaSlots = normalizeEmaSlots({ emas: prefs.emas });
        }
        if (prefs.vwap != null) modal.vwapEnabled = !!prefs.vwap;
        if (prefs.volume != null) modal.volumeEnabled = !!prefs.volume;
        if (prefs.hm != null) modal.hmEnabled = !!prefs.hm;
        if (prefs.md != null) modal.mdEnabled = !!prefs.md;
        else if (prefs.macd != null) modal.mdEnabled = !!prefs.macd;
        if (prefs.rsi != null) modal.rsiEnabled = !!prefs.rsi;
        if (prefs.williams != null) modal.wrEnabled = !!prefs.williams;
        if (prefs.rsiPeriod != null) modal.rsiPeriod = Math.max(2, Math.floor(Number(prefs.rsiPeriod)) || RSI_DEFAULTS.period);
        if (prefs.rsiUpper != null && Number.isFinite(Number(prefs.rsiUpper))) modal.rsiUpper = Number(prefs.rsiUpper);
        if (prefs.rsiLower != null && Number.isFinite(Number(prefs.rsiLower))) modal.rsiLower = Number(prefs.rsiLower);
        if (prefs.wrPeriod != null) modal.wrPeriod = Math.max(2, Math.floor(Number(prefs.wrPeriod)) || WR_DEFAULTS.period);
        if (prefs.wrUpper != null && Number.isFinite(Number(prefs.wrUpper))) modal.wrUpper = Number(prefs.wrUpper);
        if (prefs.wrLower != null && Number.isFinite(Number(prefs.wrLower))) modal.wrLower = Number(prefs.wrLower);
        return true;
    }

    function emaOverlaysHtml() {
        return EMA_SLOT_DEFAULTS.map(function (period, i) {
            const checked = i === 0 ? ' checked' : '';
            return (
                '<div class="uscm-ema-row" data-uscm-ema-row="' +
                i +
                '">' +
                '<label class="uscm-ov-label">' +
                '<input type="checkbox" data-uscm-ema-on data-ema-idx="' +
                i +
                '"' +
                checked +
                '> EMA' +
                '</label>' +
                '<input type="number" class="uscm-ema-period" data-uscm-ema-period data-ema-idx="' +
                i +
                '" min="' +
                EMA_PERIOD_MIN +
                '" max="' +
                EMA_PERIOD_MAX +
                '" value="' +
                period +
                '" title="EMA period" aria-label="EMA ' +
                (i + 1) +
                ' period">' +
                '</div>'
            );
        }).join('');
    }

    function computeEma(bars, period) {
        const p = clampEmaPeriod(period);
        if (!bars || bars.length < p) return [];
        const k = 2 / (p + 1);
        let sum = 0;
        for (let i = 0; i < p; i++) sum += bars[i].close;
        let ema = sum / p;
        const out = [{ time: bars[p - 1].time, value: ema }];
        for (let i = p; i < bars.length; i++) {
            ema = (bars[i].close - ema) * k + ema;
            out.push({ time: bars[i].time, value: ema });
        }
        return out;
    }

    function computeSessionVwap(bars) {
        if (!bars || !bars.length) return [];
        const out = [];
        let day = null;
        let cumTpV = 0;
        let cumV = 0;
        bars.forEach(function (b) {
            const d = sessionDayKeyUtc(b.utcTime != null ? b.utcTime : b.time);
            if (d !== day) {
                day = d;
                cumTpV = 0;
                cumV = 0;
            }
            const tp = (b.high + b.low + b.close) / 3;
            const vol = b.volume || 0;
            cumTpV += tp * vol;
            cumV += vol;
            out.push({ time: b.time, value: cumV > 0 ? cumTpV / cumV : tp });
        });
        return out;
    }

    /** Show only the trailing N bars in the viewport (user can scroll/zoom to see more). */
    function setInitialVisibleBars(chart, barCount) {
        if (!chart || barCount < 1) return;
        const visible = Math.min(INITIAL_VISIBLE_BARS, barCount);
        if (visible >= barCount) {
            chart.timeScale().fitContent();
            return;
        }
        chart.timeScale().setVisibleLogicalRange({
            from: barCount - visible,
            to: barCount - 1,
        });
    }

    let lwcPromise = null;
    let intelPromise = null;
    let hmScriptsPromise = null;
    let cssLoaded = false;
    let modalRoot = null;

    function loadScriptOnce(src) {
        return new Promise(function (resolve, reject) {
            const s = document.createElement('script');
            s.src = src;
            s.async = true;
            s.onload = function () {
                resolve();
            };
            s.onerror = function () {
                reject(new Error('Failed to load ' + src));
            };
            document.head.appendChild(s);
        });
    }

    function loadChartUtils() {
        if (global.ChartCrosshairFormat && global.ChartVolumeVisibility) return Promise.resolve();
        let chain = Promise.resolve();
        CHART_UTIL_SCRIPTS.forEach(function (src) {
            chain = chain.then(function () {
                return loadScriptOnce(src);
            });
        });
        return chain;
    }

    function loadHmIndicators() {
        if (global.HilegaMilegaIndicator && global.MacdDivergenceIndicator) {
            return Promise.resolve();
        }
        if (hmScriptsPromise) return hmScriptsPromise;
        hmScriptsPromise = loadLwc().then(function () {
            let chain = loadChartUtils();
            HM_SCRIPTS.forEach(function (src) {
                chain = chain.then(function () {
                    return loadScriptOnce(src);
                });
            });
            return chain;
        });
        return hmScriptsPromise;
    }

    function authHeaders() {
        const t = global.localStorage.getItem('trademanthan_token') || '';
        return {
            Authorization: 'Bearer ' + t,
            Accept: 'application/json',
            'Content-Type': 'application/json',
        };
    }

    function loadCss() {
        if (cssLoaded) return Promise.resolve();
        return new Promise(function (resolve, reject) {
            const link = document.createElement('link');
            link.rel = 'stylesheet';
            link.href = CSS_HREF;
            link.onload = function () {
                cssLoaded = true;
                resolve();
            };
            link.onerror = reject;
            document.head.appendChild(link);
        });
    }

    function loadLwc() {
        if (global.LightweightCharts) return Promise.resolve(global.LightweightCharts);
        if (lwcPromise) return lwcPromise;
        lwcPromise = new Promise(function (resolve, reject) {
            const s = document.createElement('script');
            s.src = LWC_URL;
            s.async = true;
            s.onload = function () {
                resolve(global.LightweightCharts);
            };
            s.onerror = function () {
                reject(new Error('Failed to load Lightweight Charts'));
            };
            document.head.appendChild(s);
        });
        return lwcPromise;
    }

    function loadIntelPanel() {
        if (global.TradeIntelligencePanel) return Promise.resolve(global.TradeIntelligencePanel);
        if (intelPromise) return intelPromise;
        intelPromise = new Promise(function (resolve, reject) {
            const s = document.createElement('script');
            s.src = INTEL_JS;
            s.async = true;
            s.onload = function () {
                resolve(global.TradeIntelligencePanel);
            };
            s.onerror = function () {
                reject(new Error('Failed to load Trade Intelligence Panel'));
            };
            document.head.appendChild(s);
        });
        return intelPromise;
    }

    function ensureAssets() {
        return Promise.all([loadCss(), loadLwc(), loadIntelPanel(), loadChartUtils(), loadHmIndicators()]);
    }

    function crosshairLabelForTime(time, timeframe) {
        if (global.ChartCrosshairFormat) {
            return global.ChartCrosshairFormat.formatCrosshair(time, timeframe);
        }
        return formatChartDisplayTime(time, true);
    }

    function axisTickForTime(time, timeframe) {
        if (global.ChartCrosshairFormat) {
            return global.ChartCrosshairFormat.formatAxisTick(time, timeframe);
        }
        return formatChartDisplayTime(time, false);
    }

    function dirBadgeHtml(direction) {
        const d = String(direction || '').toUpperCase();
        if (d.indexOf('S') === 0) {
            return '<span class="uscm-dir uscm-dir--short">SHORT</span>';
        }
        if (d.indexOf('L') === 0) {
            return '<span class="uscm-dir uscm-dir--long">LONG</span>';
        }
        return '';
    }

    function extractLtp(data) {
        if (!data || typeof data !== 'object') return null;
        const raw =
            data.ltp != null
                ? data.ltp
                : data.last_price != null
                  ? data.last_price
                  : data.close;
        const n = Number(raw);
        return Number.isFinite(n) ? n : null;
    }

    function isFutureInstrument(instrumentType) {
        const t = String(instrumentType || '').toUpperCase();
        return t === 'FUT' || t === 'FUTURE' || t === 'FUTURES';
    }

    function futureLotNumber(raw) {
        if (raw == null || raw === '') return null;
        const n = Number(raw);
        if (!Number.isInteger(n) || n <= 0) return null;
        return n;
    }

    function headerPnlHtml(screenerData) {
        const sd = screenerData || {};
        const pct = sd.livePnlPct != null ? sd.livePnlPct : sd.pnlPct;
        if (pct == null || pct === '') return '';
        const n = parseFloat(pct);
        if (!Number.isFinite(n)) return '';
        const cls = n >= 0 ? 'uscm-header-pnl--pos' : 'uscm-header-pnl--neg';
        const txt = (n >= 0 ? '+' : '') + n.toFixed(2) + '%';
        return '<span class="uscm-header-pnl ' + cls + '">' + txt + '</span>';
    }

    /** Centralized live quote polling (one timer per subscribed symbol). */
    const ChartWebSocketManager = (function () {
        const subs = new Map();
        let timer = null;

        function apiPost(path, params) {
            const q = new URLSearchParams(params).toString();
            return fetch(API_BASE + path + '?' + q, {
                method: 'POST',
                headers: authHeaders(),
                credentials: 'same-origin',
            }).then(function (r) {
                return r.json();
            });
        }

        function apiGet(path, params) {
            const q = new URLSearchParams(params).toString();
            return fetch(API_BASE + path + '?' + q, {
                headers: authHeaders(),
                credentials: 'same-origin',
                cache: 'no-store',
            }).then(function (r) {
                return r.json();
            });
        }

        function notifyListeners(ik, data) {
            const entry = subs.get(ik);
            if (!entry || !data || !data.success) return;
            entry.listeners.forEach(function (fn) {
                try {
                    fn(data);
                } catch (e) {
                    /* ignore */
                }
            });
        }

        function fetchLiveNow(ik) {
            apiGet('/api/chart/live', { instrument_key: ik })
                .then(function (data) {
                    notifyListeners(ik, data);
                })
                .catch(function () {});
        }

        function tick() {
            subs.forEach(function (entry, ik) {
                if (!entry.listeners.size) return;
                fetchLiveNow(ik);
            });
        }

        function ensureTimer() {
            if (timer) return;
            timer = global.setInterval(tick, LIVE_POLL_MS);
        }

        function clearTimerIfEmpty() {
            if (subs.size) return;
            if (timer) {
                global.clearInterval(timer);
                timer = null;
            }
        }

        return {
            subscribe: function (instrumentKey, listener) {
                const ik = (instrumentKey || '').trim();
                if (!ik) return function () {};
                let entry = subs.get(ik);
                if (!entry) {
                    entry = { listeners: new Set(), refcount: 0 };
                    subs.set(ik, entry);
                    apiPost('/api/chart/subscribe', { instrument_key: ik }).catch(function () {});
                }
                entry.refcount += 1;
                entry.listeners.add(listener);
                ensureTimer();
                fetchLiveNow(ik);
                return function unsubscribe() {
                    const e = subs.get(ik);
                    if (!e) return;
                    e.listeners.delete(listener);
                    e.refcount = Math.max(0, e.refcount - 1);
                    if (e.refcount <= 0 && !e.listeners.size) {
                        subs.delete(ik);
                        apiPost('/api/chart/unsubscribe', { instrument_key: ik }).catch(function () {});
                    }
                    clearTimerIfEmpty();
                };
            },
        };
    })();

    function fetchCandles(config) {
        const params = {
            symbol: config.symbol,
            instrument_type: config.instrumentType || 'FUT',
            timeframe: config.timeframe || '5m',
        };
        if (config.instrumentKey) params.instrument_key = config.instrumentKey;
        if (config.exchange) params.exchange = config.exchange;
        const q = new URLSearchParams(params).toString();
        return fetch(API_BASE + '/api/chart/candles?' + q, {
            headers: authHeaders(),
            credentials: 'same-origin',
            cache: 'no-store',
        }).then(function (r) {
            return r.json();
        });
    }

    function fetchCandlesForOpenChart(config, attemptsLeft) {
        const left = attemptsLeft == null ? 1 : attemptsLeft;
        return fetchCandles(config).then(function (res) {
            const emptySuccess = res && res.success && (!res.bars || !res.bars.length);
            if (!emptySuccess || left <= 0) return res;
            return new Promise(function (resolve) {
                global.setTimeout(function () {
                    resolve(fetchCandlesForOpenChart(config, left - 1));
                }, 350);
            });
        });
    }

    function SecurityChartModal() {
        this.config = null;
        this.timeframe = '5m';
        this.instrumentKey = null;
        this.displaySymbol = '';
        this.chart = null;
        this.candleSeries = null;
        this.volumeSeries = null;
        this.emaSeriesList = [null, null, null];
        this.vwapSeries = null;
        this._barsCache = [];
        this.resizeObs = null;
        this.unsubLive = null;
        this.abortLoad = null;
        this._open = false;
        this._lastBarTime = null;
        this._lastOhlc = null;
        this._screenerData = null;
        this._direction = '';
        this.emaSlots = defaultEmaSlots();
        this.vwapEnabled = true;
        this.hmEnabled = false;
        this.hmPaneHeight = HM_PANE_DEFAULT_PX;
        this.hmIndicator = null;
        this.mdEnabled = false;
        this.mdPaneHeight = MD_PANE_DEFAULT_PX;
        this.mdIndicator = null;
        this.rsiEnabled = false;
        this.wrEnabled = false;
        this.rsiPaneHeight = RSI_PANE_DEFAULT_PX;
        this.wrPaneHeight = WR_PANE_DEFAULT_PX;
        this.rsiIndicator = null;
        this.wrIndicator = null;
        this.rsiPeriod = RSI_DEFAULTS.period;
        this.rsiUpper = RSI_DEFAULTS.upper;
        this.rsiLower = RSI_DEFAULTS.lower;
        this.wrPeriod = WR_DEFAULTS.period;
        this.wrUpper = WR_DEFAULTS.upper;
        this.wrLower = WR_DEFAULTS.lower;
        this._skipSavedPrefs = false;
        this._fullscreen = false;
        this.volumeEnabled = true;
        this._crosshairUnsubs = [];
    }

    SecurityChartModal.prototype._renderHeader = function () {
        const root = modalRoot;
        if (!root || !this.config) return;
        root.querySelector('[data-uscm-symbol]').textContent = this.displaySymbol;
        root.querySelector('[data-uscm-meta]').textContent =
            this.config.exchange +
            ' · ' +
            this.config.instrumentType +
            (this.instrumentKey ? ' · ' + this.instrumentKey : '');
        const dirHost = root.querySelector('[data-uscm-dir]');
        if (dirHost) dirHost.innerHTML = dirBadgeHtml(this._direction);
        const pnlHost = root.querySelector('[data-uscm-header-pnl]');
        if (pnlHost) pnlHost.innerHTML = headerPnlHtml(this._screenerData);
        this._setQtyLot(null);
        const qual =
            this.config.metadata && this.config.metadata.qualification
                ? 'Qual: ' + this.config.metadata.qualification
                : '';
        root.querySelector('[data-uscm-footer-meta]').textContent = qual;
        this._syncInstrumentToggleUi();
    };

    SecurityChartModal.prototype._syncInstrumentToggleUi = function () {
        const root = modalRoot;
        if (!root) return;
        const host = root.querySelector('[data-uscm-inst]');
        if (!host) return;
        const tog = this._instrumentToggle;
        const hasBoth =
            tog &&
            tog.future &&
            tog.future.instrumentKey &&
            tog.equity &&
            tog.equity.instrumentKey;
        if (!hasBoth) {
            host.innerHTML = '';
            host.hidden = true;
            host._uscmInstBound = false;
            return;
        }
        host.hidden = false;
        const cur = String(this.config.instrumentType || '').toUpperCase();
        const isFut = isFutureInstrument(cur);
        if (!host._uscmInstBound) {
            host.innerHTML =
                '<button type="button" class="uscm-tf-btn" data-uscm-inst-kind="future">Future</button>' +
                '<button type="button" class="uscm-tf-btn" data-uscm-inst-kind="equity">Equity</button>';
            const self = this;
            host.querySelectorAll('[data-uscm-inst-kind]').forEach(function (btn) {
                btn.addEventListener('click', function () {
                    self.switchInstrumentKind(btn.getAttribute('data-uscm-inst-kind'));
                });
            });
            host._uscmInstBound = true;
        }
        host.querySelectorAll('[data-uscm-inst-kind]').forEach(function (btn) {
            const kind = btn.getAttribute('data-uscm-inst-kind');
            const on = (kind === 'future' && isFut) || (kind === 'equity' && !isFut);
            btn.classList.toggle('active', on);
        });
    };

    SecurityChartModal.prototype.switchInstrumentKind = function (kind) {
        const tog = this._instrumentToggle;
        if (!tog) return;
        const key = String(kind || '').toLowerCase() === 'equity' ? 'equity' : 'future';
        const spec = tog[key];
        if (!spec || !spec.instrumentKey) return;
        const nextType = String(spec.instrumentType || (key === 'equity' ? 'EQ' : 'FUT')).toUpperCase();
        if (
            String(this.config.instrumentType || '').toUpperCase() === nextType &&
            String(this.instrumentKey || '') === String(spec.instrumentKey)
        ) {
            return;
        }
        this.config.instrumentType = nextType;
        this.config.instrumentKey = spec.instrumentKey;
        this.instrumentKey = spec.instrumentKey;
        this.displaySymbol = spec.displaySymbol || this.config.symbol;
        this.config.displaySymbol = this.displaySymbol;
        // Price lines (Entry/SL/T1/T2) are future-scale — hide on equity.
        this._priceLinesActive =
            isFutureInstrument(nextType) && Array.isArray(this._priceLinesConfig)
                ? this._priceLinesConfig
                : [];
        this._renderHeader();
        this._loadFutureLotSize();
        this._loadHistorical();
    };

    SecurityChartModal.prototype._setQtyLot = function (lot) {
        const root = modalRoot;
        if (!root) return;
        const el = root.querySelector('[data-uscm-qty-lot]');
        if (!el) return;
        const n =
            this.config && isFutureInstrument(this.config.instrumentType)
                ? futureLotNumber(lot)
                : null;
        if (n == null) {
            el.textContent = '';
            el.classList.add('uscm-hidden');
            return;
        }
        el.textContent = 'Qty/Lot: ' + n;
        el.classList.remove('uscm-hidden');
    };

    SecurityChartModal.prototype._loadFutureLotSize = function () {
        const self = this;
        const cfg = this.config;
        if (!cfg || !isFutureInstrument(cfg.instrumentType)) {
            this._setQtyLot(null);
            return;
        }
        const reqId = this._lotReqId;
        const params = {
            symbol: cfg.symbol || cfg.displaySymbol || cfg.instrumentKey || 'FUT',
            instrument_type: cfg.instrumentType || 'FUT',
        };
        if (cfg.instrumentKey) params.instrument_key = cfg.instrumentKey;
        if (cfg.exchange) params.exchange = cfg.exchange;
        fetch(API_BASE + '/api/chart/resolve?' + new URLSearchParams(params).toString(), {
            headers: authHeaders(),
            credentials: 'same-origin',
            cache: 'no-store',
        })
            .then(function (r) {
                return r.json();
            })
            .then(function (res) {
                if (self._lotReqId !== reqId || !self._open) return;
                if (!res || !res.success) return;
                if (Object.prototype.hasOwnProperty.call(res, 'lot_size')) {
                    self._setQtyLot(res.lot_size);
                }
            })
            .catch(function () {});
    };

    SecurityChartModal.prototype._renderIntelligence = function () {
        const root = modalRoot;
        if (!root) return;
        const host = root.querySelector('[data-uscm-intel]');
        const panel = global.TradeIntelligencePanel;
        if (!host || !panel) return;
        const data = this._screenerData;
        const hasData =
            data &&
            typeof data === 'object' &&
            (Object.keys(data).length > 0 || Array.isArray(data.sections));
        if (!hasData) {
            panel.clear(host);
            root.classList.remove('uscm-panel--with-intel');
            root.classList.add('uscm-intel-empty');
            return;
        }
        root.classList.add('uscm-panel--with-intel');
        root.classList.remove('uscm-intel-empty');
        panel.render(host, {
            screenerData: data,
            insight: data.insight || data.insightBanner || '',
        });
        this._resetIntelPanelWidth();
    };

    SecurityChartModal.prototype._resetIntelPanelWidth = function () {
        const root = modalRoot;
        if (!root) return;
        const split = root.querySelector('[data-uscm-split]');
        if (!split) return;
        const w = Math.min(INTEL_PANEL_MAX_PX, INTEL_PANEL_DEFAULT_PX);
        split.style.setProperty('--uscm-intel-w', w + 'px');
    };

    SecurityChartModal.prototype._notifyChartResize = function () {
        const root = modalRoot;
        if (!root) return;
        const chartEl = root.querySelector('[data-uscm-chart]');
        const hmEl = root.querySelector('[data-uscm-hm-chart]');
        const mdEl = root.querySelector('[data-uscm-md-chart]');
        if (this.chart && chartEl && chartEl.clientWidth && chartEl.clientHeight) {
            try {
                this.chart.applyOptions({
                    width: chartEl.clientWidth,
                    height: chartEl.clientHeight,
                });
            } catch (e) {
                /* ignore */
            }
        }
        if (this.hmIndicator && hmEl && hmEl.clientWidth && hmEl.clientHeight) {
            this.hmIndicator.resize(hmEl.clientWidth, hmEl.clientHeight);
            if (this.chart && this.hmIndicator.chart) {
                try {
                    const range = this.chart.timeScale().getVisibleLogicalRange();
                    if (range) this.hmIndicator.chart.timeScale().setVisibleLogicalRange(range);
                } catch (e2) {
                    /* ignore */
                }
            }
        }
        if (this.mdIndicator && mdEl && mdEl.clientWidth && mdEl.clientHeight) {
            this.mdIndicator.resize(mdEl.clientWidth, mdEl.clientHeight);
            if (this.chart && this.mdIndicator.chart) {
                try {
                    const range2 = this.chart.timeScale().getVisibleLogicalRange();
                    if (range2) this.mdIndicator.chart.timeScale().setVisibleLogicalRange(range2);
                } catch (e3) {
                    /* ignore */
                }
            }
        }
        const selfResize = this;
        const rsiEl = root.querySelector('[data-uscm-rsi-chart]');
        const wrEl = root.querySelector('[data-uscm-wr-chart]');
        function resizeOsc(ind, el) {
            if (!ind || !el || !el.clientWidth || !el.clientHeight) return;
            try {
                if (typeof ind.resize === 'function') {
                    ind.resize(el.clientWidth, el.clientHeight);
                } else if (ind.chart) {
                    ind.chart.applyOptions({ width: el.clientWidth, height: el.clientHeight });
                }
                if (ind.chart && selfResize.chart) {
                    const r = selfResize.chart.timeScale().getVisibleLogicalRange();
                    if (r) ind.chart.timeScale().setVisibleLogicalRange(r);
                }
            } catch (e4) {
                /* ignore */
            }
        }
        resizeOsc(this.rsiIndicator, rsiEl);
        resizeOsc(this.wrIndicator, wrEl);
    };

    SecurityChartModal.prototype._ensureDom = function () {
        if (modalRoot) return modalRoot;
        const backdrop = document.createElement('div');
        backdrop.className = 'uscm-backdrop uscm-hidden';
        backdrop.setAttribute('role', 'dialog');
        backdrop.setAttribute('aria-modal', 'true');
        backdrop.innerHTML =
            '<div class="uscm-panel">' +
            '<header class="uscm-header">' +
            '<div class="uscm-title-block">' +
            '<div class="uscm-title-row">' +
            '<div class="uscm-symbol" data-uscm-symbol>—</div>' +
            '<span data-uscm-dir></span>' +
            '</div>' +
            '<div class="uscm-meta" data-uscm-meta>—</div>' +
            '</div>' +
            '<div class="uscm-header-prices">' +
            '<span class="uscm-qty-lot uscm-hidden" data-uscm-qty-lot></span>' +
            '<div class="uscm-indicator-wrap" data-uscm-indicator-wrap>' +
            '<button type="button" class="uscm-indicator-btn" data-uscm-indicator-toggle aria-haspopup="true" aria-expanded="false" aria-label="Indicators">fx</button>' +
            '<div class="uscm-indicator-menu uscm-hidden" data-uscm-indicator-menu role="menu">' +
            '<div class="uscm-indicator-menu-inner" data-uscm-overlays>' +
            emaOverlaysHtml() +
            '<label class="uscm-ov-label">' +
            '<input type="checkbox" data-uscm-vwap-on checked> VWAP' +
            '</label>' +
            '<label class="uscm-ov-label">' +
            '<input type="checkbox" data-uscm-vol-on checked> Volume' +
            '</label>' +
            '<label class="uscm-ov-label uscm-ov-label--hm">' +
            '<input type="checkbox" data-uscm-hm-on> Hilega-Milega' +
            '</label>' +
            '<label class="uscm-ov-label">' +
            '<input type="checkbox" data-uscm-md-on> MACD Divergence' +
            '</label>' +
            '<div class="uscm-ov-row uscm-ov-row--setup">' +
            '<label class="uscm-ov-label">' +
            '<input type="checkbox" data-uscm-rsi-on> RSI' +
            '</label>' +
            '<button type="button" class="uscm-setup-btn" data-uscm-setup="rsi" title="RSI setup" aria-label="RSI setup">⚙</button>' +
            '</div>' +
            '<div class="uscm-ov-row uscm-ov-row--setup">' +
            '<label class="uscm-ov-label">' +
            '<input type="checkbox" data-uscm-wr-on> Williams %R' +
            '</label>' +
            '<button type="button" class="uscm-setup-btn" data-uscm-setup="williams" title="Williams %R setup" aria-label="Williams setup">⚙</button>' +
            '</div>' +
            '</div></div></div>' +
            '<div class="uscm-ltp-block">' +
            '<div class="uscm-ltp-row">' +
            '<div class="uscm-ltp" data-uscm-ltp>—</div>' +
            '<span data-uscm-header-pnl></span>' +
            '</div>' +
            '<div class="uscm-chg" data-uscm-chg></div>' +
            '</div></div>' +
            '<div class="uscm-tf-group" data-uscm-inst hidden></div>' +
            '<div class="uscm-tf-group" data-uscm-tf></div>' +
            '<button type="button" class="uscm-fs-btn" data-uscm-fullscreen aria-label="Full screen" title="Full screen">⛶</button>' +
            '<button type="button" class="uscm-close" data-uscm-close aria-label="Close">&times;</button>' +
            '</header>' +
            '<div class="uscm-body uscm-body--split" data-uscm-split>' +
            '<div class="uscm-chart-wrap">' +
            '<div class="uscm-skeleton" data-uscm-skeleton>Loading chart…</div>' +
            '<div class="uscm-chart-stack" data-uscm-chart-stack>' +
            '<div class="uscm-main-pane" data-uscm-main-pane>' +
            '<div class="uscm-crosshair-time uscm-hidden" data-uscm-crosshair-time aria-live="polite"></div>' +
            '<div class="uscm-chart-root" data-uscm-chart></div>' +
            '</div>' +
            '<div class="uscm-hm-splitter uscm-hidden" data-uscm-hm-splitter role="separator" aria-orientation="horizontal" aria-label="Resize Hilega-Milega panel" tabindex="0"></div>' +
            '<div class="uscm-hm-pane uscm-hidden" data-uscm-hm-pane>' +
            '<div class="uscm-hm-label">Hilega-Milega</div>' +
            '<div class="uscm-hm-chart-root" data-uscm-hm-chart></div>' +
            '</div>' +
            '<div class="uscm-md-splitter uscm-hidden" data-uscm-md-splitter role="separator" aria-orientation="horizontal" aria-label="Resize MACD Divergence panel" tabindex="0"></div>' +
            '<div class="uscm-md-pane uscm-hidden" data-uscm-md-pane>' +
            '<div class="uscm-md-label">MACD Divergence</div>' +
            '<div class="uscm-md-chart-root" data-uscm-md-chart></div>' +
            '</div>' +
'<div class="uscm-rsi-splitter uscm-hidden" data-uscm-rsi-splitter role="separator" aria-orientation="horizontal" aria-label="Resize RSI panel" tabindex="0"></div>' +
            '<div class="uscm-rsi-pane uscm-hidden" data-uscm-rsi-pane>' +
            '<div class="uscm-rsi-label">RSI</div>' +
            '<div class="uscm-rsi-chart-root" data-uscm-rsi-chart></div>' +
            '</div>' +
            '<div class="uscm-wr-splitter uscm-hidden" data-uscm-wr-splitter role="separator" aria-orientation="horizontal" aria-label="Resize Williams %R panel" tabindex="0"></div>' +
            '<div class="uscm-wr-pane uscm-hidden" data-uscm-wr-pane>' +
            '<div class="uscm-wr-label">Williams %R</div>' +
            '<div class="uscm-wr-chart-root" data-uscm-wr-chart></div>' +
            '</div>' +
            '</div>' +
            '</div>' +
            '<div class="uscm-splitter" data-uscm-splitter role="separator" aria-orientation="vertical" aria-label="Resize statistics panel" tabindex="0"></div>' +
            '<aside class="uscm-intel-wrap tip-panel--empty" data-uscm-intel aria-label="Trade intelligence"></aside>' +
            '</div>' +
            '<footer class="uscm-footer">' +
            '<span class="uscm-footer-slot" data-uscm-footer-meta></span>' +
            '</footer>' +
            '</div>';
        document.body.appendChild(backdrop);
        const self = this;
        backdrop.querySelector('[data-uscm-close]').addEventListener('click', function () {
            self.close();
        });
        const fsBtn = backdrop.querySelector('[data-uscm-fullscreen]');
        if (fsBtn) {
            fsBtn.addEventListener('click', function (e) {
                e.preventDefault();
                e.stopPropagation();
                self.toggleFullscreen();
            });
        }
        backdrop.addEventListener('click', function (e) {
            if (e.target === backdrop) self.close();
        });
        global.addEventListener('keydown', function (e) {
            if (e.key !== 'Escape' || !self._open) return;
            if (self._fullscreen) {
                self.setFullscreen(false);
                return;
            }
            self.close();
        });
        const tfHost = backdrop.querySelector('[data-uscm-tf]');
        TF_OPTIONS.forEach(function (tf) {
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'uscm-tf-btn' + (tf === '5m' ? ' active' : '');
            btn.textContent = tf;
            btn.dataset.tf = tf;
            btn.addEventListener('click', function () {
                self.setTimeframe(tf);
            });
            tfHost.appendChild(btn);
        });
        bindIntelSplitter(backdrop, self);
        bindHmSplitter(backdrop, self);
        bindMdSplitter(backdrop, self);
        bindRsiSplitter(backdrop, self);
        bindWrSplitter(backdrop, self);
        bindOverlayControls(backdrop, self);
        bindIndicatorDropdown(backdrop);
        bindOscillatorControlsIfNeeded(backdrop, self);
        modalRoot = backdrop;
        return backdrop;
    };

    SecurityChartModal.prototype._upgradeChartDom = function () {
        const root = modalRoot;
        if (!root) return;

        if (!root.querySelector('[data-uscm-fullscreen]')) {
            const closeBtn = root.querySelector('[data-uscm-close]');
            if (closeBtn) {
                const fs = document.createElement('button');
                fs.type = 'button';
                fs.className = 'uscm-fs-btn';
                fs.setAttribute('data-uscm-fullscreen', '');
                fs.setAttribute('aria-label', 'Full screen');
                fs.setAttribute('title', 'Full screen');
                fs.textContent = '⛶';
                const selfFs = this;
                fs.addEventListener('click', function (e) {
                    e.preventDefault();
                    e.stopPropagation();
                    selfFs.toggleFullscreen();
                });
                closeBtn.parentNode.insertBefore(fs, closeBtn);
            }
        }

        const indBtn = root.querySelector('[data-uscm-indicator-toggle]');
        if (indBtn) {
            indBtn.textContent = 'fx';
            if (!indBtn.getAttribute('aria-label')) {
                indBtn.setAttribute('aria-label', 'Indicators');
            }
        }
        const overlays = root.querySelector('[data-uscm-overlays]');
        if (overlays && overlays.querySelectorAll('[data-uscm-ema-row]').length < EMA_SLOT_DEFAULTS.length) {
            const legacyEmaOn = overlays.querySelector('[data-uscm-ema-on]');
            const legacyEmaIn = overlays.querySelector('[data-uscm-ema-period]');
            if (legacyEmaOn) legacyEmaOn.parentElement && legacyEmaOn.parentElement.remove();
            if (legacyEmaIn) legacyEmaIn.remove();
            overlays.querySelectorAll('[data-uscm-ema-row]').forEach(function (el) {
                el.remove();
            });
            overlays.insertAdjacentHTML('afterbegin', emaOverlaysHtml());
            overlays._uscmOverlayBound = false;
            bindOverlayControls(root, this);
        }
        if (overlays && !overlays.querySelector('[data-uscm-vol-on]')) {
            const hmLabel = overlays.querySelector('.uscm-ov-label--hm');
            const volHtml =
                '<label class="uscm-ov-label">' +
                '<input type="checkbox" data-uscm-vol-on checked> Volume' +
                '</label>';
            if (hmLabel) hmLabel.insertAdjacentHTML('beforebegin', volHtml);
            else overlays.insertAdjacentHTML('beforeend', volHtml);
        }
        if (overlays && !overlays.querySelector('[data-uscm-hm-on]')) {
            overlays.insertAdjacentHTML(
                'beforeend',
                '<label class="uscm-ov-label uscm-ov-label--hm">' +
                    '<input type="checkbox" data-uscm-hm-on> Hilega-Milega' +
                    '</label>'
            );
        }
        if (overlays && !overlays.querySelector('[data-uscm-md-on]')) {
            overlays.insertAdjacentHTML(
                'beforeend',
                '<label class="uscm-ov-label">' +
                    '<input type="checkbox" data-uscm-md-on> MACD Divergence' +
                    '</label>'
            );
            overlays._uscmOverlayBound = false;
            bindOverlayControls(root, this);
        }
        let instHost = root.querySelector('[data-uscm-inst]');
        if (!instHost) {
            const tfExisting = root.querySelector('[data-uscm-tf]');
            if (tfExisting && tfExisting.parentNode) {
                instHost = document.createElement('div');
                instHost.className = 'uscm-tf-group';
                instHost.setAttribute('data-uscm-inst', '');
                instHost.hidden = true;
                tfExisting.parentNode.insertBefore(instHost, tfExisting);
            }
        }
        const tfHost = root.querySelector('[data-uscm-tf]');
        if (tfHost) {
            const existing = {};
            tfHost.querySelectorAll('.uscm-tf-btn').forEach(function (b) {
                existing[b.dataset.tf] = true;
            });
            const self = this;
            TF_OPTIONS.forEach(function (tf) {
                if (existing[tf]) return;
                const btn = document.createElement('button');
                btn.type = 'button';
                btn.className = 'uscm-tf-btn';
                btn.textContent = tf;
                btn.dataset.tf = tf;
                btn.addEventListener('click', function () {
                    self.setTimeframe(tf);
                });
                const orderIdx = TF_OPTIONS.indexOf(tf);
                const buttons = Array.prototype.slice.call(tfHost.querySelectorAll('.uscm-tf-btn'));
                let inserted = false;
                for (let i = 0; i < buttons.length; i++) {
                    const otherIdx = TF_OPTIONS.indexOf(buttons[i].dataset.tf);
                    if (otherIdx > orderIdx) {
                        tfHost.insertBefore(btn, buttons[i]);
                        inserted = true;
                        break;
                    }
                }
                if (!inserted) tfHost.appendChild(btn);
            });
        }
        const wrap = root.querySelector('.uscm-chart-wrap');
        if (wrap) {
            const stack = wrap.querySelector('[data-uscm-chart-stack]');
            if (stack && !stack.querySelector('[data-uscm-md-pane]')) {
                stack.insertAdjacentHTML(
                    'beforeend',
                    '<div class="uscm-md-splitter uscm-hidden" data-uscm-md-splitter role="separator" aria-orientation="horizontal" aria-label="Resize MACD Divergence panel" tabindex="0"></div>' +
                        '<div class="uscm-md-pane uscm-hidden" data-uscm-md-pane>' +
                        '<div class="uscm-md-label">MACD Divergence</div>' +
                        '<div class="uscm-md-chart-root" data-uscm-md-chart></div>' +
                        '</div>'
                );
                bindMdSplitter(root, this);
            }
            if (stack && !stack.querySelector('[data-uscm-rsi-pane]')) {
                stack.insertAdjacentHTML(
                    'beforeend',
                    '<div class="uscm-rsi-splitter uscm-hidden" data-uscm-rsi-splitter role="separator" aria-orientation="horizontal" aria-label="Resize RSI panel" tabindex="0"></div>' +
                        '<div class="uscm-rsi-pane uscm-hidden" data-uscm-rsi-pane>' +
                        '<div class="uscm-rsi-label">RSI</div>' +
                        '<div class="uscm-rsi-chart-root" data-uscm-rsi-chart></div></div>' +
                        '<div class="uscm-wr-splitter uscm-hidden" data-uscm-wr-splitter role="separator" aria-orientation="horizontal" aria-label="Resize Williams %R panel" tabindex="0"></div>' +
                        '<div class="uscm-wr-pane uscm-hidden" data-uscm-wr-pane>' +
                        '<div class="uscm-wr-label">Williams %R</div>' +
                        '<div class="uscm-wr-chart-root" data-uscm-wr-chart></div></div>'
                );
            }
        }
        if (!wrap || wrap.querySelector('[data-uscm-chart-stack]')) {
            bindHmSplitter(root, this);
            bindMdSplitter(root, this);
            bindRsiSplitter(root, this);
            bindWrSplitter(root, this);
            bindHmCheckboxIfNeeded(root, this);
            bindMdCheckboxIfNeeded(root, this);
            bindVolumeCheckboxIfNeeded(root, this);
            bindOscillatorControlsIfNeeded(root, this);
            const mainPane = root.querySelector('[data-uscm-main-pane]');
            if (mainPane && !mainPane.querySelector('[data-uscm-crosshair-time]')) {
                mainPane.insertAdjacentHTML(
                    'afterbegin',
                    '<div class="uscm-crosshair-time uscm-hidden" data-uscm-crosshair-time aria-live="polite"></div>'
                );
            }
            return;
        }
        const skeleton = wrap.querySelector('[data-uscm-skeleton]');
        const skDisplay = skeleton ? skeleton.style.display : '';
        const skText = skeleton ? skeleton.textContent : 'Loading chart…';
        wrap.innerHTML =
            '<div class="uscm-skeleton" data-uscm-skeleton>Loading chart…</div>' +
            '<div class="uscm-chart-stack" data-uscm-chart-stack>' +
            '<div class="uscm-main-pane" data-uscm-main-pane><div class="uscm-crosshair-time uscm-hidden" data-uscm-crosshair-time aria-live="polite"></div><div class="uscm-chart-root" data-uscm-chart></div></div>' +
            '<div class="uscm-hm-splitter uscm-hidden" data-uscm-hm-splitter role="separator" aria-orientation="horizontal" aria-label="Resize Hilega-Milega panel" tabindex="0"></div>' +
            '<div class="uscm-hm-pane uscm-hidden" data-uscm-hm-pane>' +
            '<div class="uscm-hm-label">Hilega-Milega</div>' +
            '<div class="uscm-hm-chart-root" data-uscm-hm-chart></div></div>' +
            '<div class="uscm-md-splitter uscm-hidden" data-uscm-md-splitter role="separator" aria-orientation="horizontal" aria-label="Resize MACD Divergence panel" tabindex="0"></div>' +
            '<div class="uscm-md-pane uscm-hidden" data-uscm-md-pane>' +
            '<div class="uscm-md-label">MACD Divergence</div>' +
            '<div class="uscm-md-chart-root" data-uscm-md-chart></div></div>' +
            '<div class="uscm-rsi-splitter uscm-hidden" data-uscm-rsi-splitter role="separator" aria-orientation="horizontal" aria-label="Resize RSI panel" tabindex="0"></div>' +
            '<div class="uscm-rsi-pane uscm-hidden" data-uscm-rsi-pane>' +
            '<div class="uscm-rsi-label">RSI</div>' +
            '<div class="uscm-rsi-chart-root" data-uscm-rsi-chart></div></div>' +
            '<div class="uscm-wr-splitter uscm-hidden" data-uscm-wr-splitter role="separator" aria-orientation="horizontal" aria-label="Resize Williams %R panel" tabindex="0"></div>' +
            '<div class="uscm-wr-pane uscm-hidden" data-uscm-wr-pane>' +
            '<div class="uscm-wr-label">Williams %R</div>' +
            '<div class="uscm-wr-chart-root" data-uscm-wr-chart></div></div></div>';
        const sk2 = wrap.querySelector('[data-uscm-skeleton]');
        if (sk2) {
            sk2.style.display = skDisplay || '';
            sk2.textContent = skText;
        }
        bindHmSplitter(root, this);
        bindMdSplitter(root, this);
        bindRsiSplitter(root, this);
        bindWrSplitter(root, this);
        bindHmCheckboxIfNeeded(root, this);
        bindMdCheckboxIfNeeded(root, this);
        bindVolumeCheckboxIfNeeded(root, this);
        bindOscillatorControlsIfNeeded(root, this);
        const mainPane = root.querySelector('[data-uscm-main-pane]');
        if (mainPane && !mainPane.querySelector('[data-uscm-crosshair-time]')) {
            mainPane.insertAdjacentHTML(
                'afterbegin',
                '<div class="uscm-crosshair-time uscm-hidden" data-uscm-crosshair-time aria-live="polite"></div>'
            );
        }
    };

    function bindVolumeCheckboxIfNeeded(root, modalInstance) {
        const volCb = root.querySelector('[data-uscm-vol-on]');
        if (!volCb || volCb._uscmVolBound) return;
        volCb._uscmVolBound = true;
        volCb.addEventListener('change', function () {
            modalInstance._readOverlayPrefs();
            modalInstance._prefsGen = (modalInstance._prefsGen || 0) + 1;
            modalInstance._persistIndicatorPrefs();
            modalInstance._applyVolumeVisibility();
        });
    }

    SecurityChartModal.prototype._clearCrosshairHandlers = function () {
        (this._crosshairUnsubs || []).forEach(function (fn) {
            try {
                fn();
            } catch (e) {
                /* ignore */
            }
        });
        this._crosshairUnsubs = [];
        const el = modalRoot && modalRoot.querySelector('[data-uscm-crosshair-time]');
        if (el) {
            el.textContent = '';
            el.classList.add('uscm-hidden');
        }
    };

    SecurityChartModal.prototype._bindCrosshairHandlers = function () {
        this._clearCrosshairHandlers();
        const root = modalRoot;
        const el = root && root.querySelector('[data-uscm-crosshair-time]');
        if (!el) return;
        const self = this;
        const tf = this.timeframe;

        function onCrosshair(param) {
            if (!param || param.time == null || param.point === undefined) {
                el.classList.add('uscm-hidden');
                el.textContent = '';
                return;
            }
            el.textContent = crosshairLabelForTime(param.time, tf);
            el.classList.remove('uscm-hidden');
        }

        if (this.chart) {
            this.chart.subscribeCrosshairMove(onCrosshair);
            this._crosshairUnsubs.push(
                function () {
                    try {
                        self.chart.unsubscribeCrosshairMove(onCrosshair);
                    } catch (e) {
                        /* ignore */
                    }
                }
            );
        }
        if (this.hmIndicator && this.hmIndicator.chart) {
            this.hmIndicator.chart.subscribeCrosshairMove(onCrosshair);
            this._crosshairUnsubs.push(
                function () {
                    try {
                        self.hmIndicator.chart.unsubscribeCrosshairMove(onCrosshair);
                    } catch (e) {
                        /* ignore */
                    }
                }
            );
        }
        if (this.mdIndicator && this.mdIndicator.chart) {
            this.mdIndicator.chart.subscribeCrosshairMove(onCrosshair);
            this._crosshairUnsubs.push(
                function () {
                    try {
                        self.mdIndicator.chart.unsubscribeCrosshairMove(onCrosshair);
                    } catch (e) {
                        /* ignore */
                    }
                }
            );
        }
        if (this.rsiIndicator && this.rsiIndicator.chart) {
            this.rsiIndicator.chart.subscribeCrosshairMove(onCrosshair);
            this._crosshairUnsubs.push(function () {
                try {
                    self.rsiIndicator.chart.unsubscribeCrosshairMove(onCrosshair);
                } catch (e) {
                    /* ignore */
                }
            });
        }
        if (this.wrIndicator && this.wrIndicator.chart) {
            this.wrIndicator.chart.subscribeCrosshairMove(onCrosshair);
            this._crosshairUnsubs.push(function () {
                try {
                    self.wrIndicator.chart.unsubscribeCrosshairMove(onCrosshair);
                } catch (e) {
                    /* ignore */
                }
            });
        }
    };

    SecurityChartModal.prototype._applyVolumeVisibility = function () {
        if (!this.volumeSeries || !this.chart) return;
        if (global.ChartVolumeVisibility) {
            global.ChartVolumeVisibility.apply(this.volumeSeries, this.chart, this.volumeEnabled);
        } else {
            this.volumeSeries.applyOptions({ visible: this.volumeEnabled });
            this.chart.priceScale('').applyOptions({
                scaleMargins: this.volumeEnabled
                    ? { top: 0.82, bottom: 0 }
                    : { top: 0.02, bottom: 0 },
            });
        }
    };


    function bindOscillatorControlsIfNeeded(root, modalInstance) {
        if (!root) return;
        const overlays = root.querySelector('[data-uscm-overlays]');
        if (overlays && !overlays.querySelector('[data-uscm-rsi-on]')) {
            overlays.insertAdjacentHTML(
                'beforeend',
                '<div class="uscm-ov-row uscm-ov-row--setup">' +
                    '<label class="uscm-ov-label"><input type="checkbox" data-uscm-rsi-on> RSI</label>' +
                    '<button type="button" class="uscm-setup-btn" data-uscm-setup="rsi" title="RSI setup" aria-label="RSI setup">⚙</button></div>' +
                    '<div class="uscm-ov-row uscm-ov-row--setup">' +
                    '<label class="uscm-ov-label"><input type="checkbox" data-uscm-wr-on> Williams %R</label>' +
                    '<button type="button" class="uscm-setup-btn" data-uscm-setup="williams" title="Williams %R setup" aria-label="Williams setup">⚙</button></div>'
            );
        }
        function refresh() {
            modalInstance._readOverlayPrefs();
            modalInstance._prefsGen = (modalInstance._prefsGen || 0) + 1;
            if (!modalInstance._skipSavedPrefs) modalInstance._persistIndicatorPrefs();
            modalInstance._rebuildOverlays();
            modalInstance._applyHmIndicator();
            modalInstance._applyMdIndicator();
            modalInstance._applyRsiIndicator();
            modalInstance._applyWrIndicator();
        }
        if (overlays) {
            const rsiCb = overlays.querySelector('[data-uscm-rsi-on]');
            const wrCb = overlays.querySelector('[data-uscm-wr-on]');
            if (rsiCb && !rsiCb._uscmOscBound) {
                rsiCb._uscmOscBound = true;
                rsiCb.addEventListener('change', refresh);
            }
            if (wrCb && !wrCb._uscmOscBound) {
                wrCb._uscmOscBound = true;
                wrCb.addEventListener('change', refresh);
            }
            overlays.querySelectorAll('[data-uscm-setup]').forEach(function (btn) {
                if (btn._uscmSetupBound) return;
                btn._uscmSetupBound = true;
                btn.addEventListener('click', function (e) {
                    e.preventDefault();
                    e.stopPropagation();
                    modalInstance._openIndicatorSetup(btn.getAttribute('data-uscm-setup'));
                });
            });
        }
    }

    function bindHmCheckboxIfNeeded(root, modalInstance) {
        const hmCb = root.querySelector('[data-uscm-hm-on]');
        if (!hmCb || hmCb._uscmHmBound) return;
        hmCb._uscmHmBound = true;
        hmCb.addEventListener('change', function () {
            modalInstance._readOverlayPrefs();
            modalInstance._prefsGen = (modalInstance._prefsGen || 0) + 1;
            modalInstance._persistIndicatorPrefs();
            modalInstance._rebuildOverlays();
            modalInstance._applyHmIndicator();
            modalInstance._applyMdIndicator();
        });
    }

    function bindMdCheckboxIfNeeded(root, modalInstance) {
        const mdCb = root.querySelector('[data-uscm-md-on]');
        if (!mdCb || mdCb._uscmMdBound) return;
        mdCb._uscmMdBound = true;
        mdCb.addEventListener('change', function () {
            modalInstance._readOverlayPrefs();
            modalInstance._prefsGen = (modalInstance._prefsGen || 0) + 1;
            modalInstance._persistIndicatorPrefs();
            modalInstance._rebuildOverlays();
            modalInstance._applyHmIndicator();
            modalInstance._applyMdIndicator();
        });
    }


    function oscPaneBoundaryY(stack, modal, afterKind) {
        const chain = [
            {
                kind: 'md',
                sel: '[data-uscm-md-splitter]',
                on: function () {
                    return !!modal.mdEnabled;
                },
            },
            {
                kind: 'rsi',
                sel: '[data-uscm-rsi-splitter]',
                on: function () {
                    return !!modal.rsiEnabled;
                },
            },
            {
                kind: 'wr',
                sel: '[data-uscm-wr-splitter]',
                on: function () {
                    return !!modal.wrEnabled;
                },
            },
        ];
        const start = { hm: 0, md: 1, rsi: 2, wr: 3 }[afterKind];
        const from = start == null ? 0 : start;
        for (let i = from; i < chain.length; i++) {
            if (!chain[i].on()) continue;
            const el = stack.querySelector(chain[i].sel);
            if (el && !el.classList.contains('uscm-hidden')) {
                return el.getBoundingClientRect().top;
            }
        }
        return stack.getBoundingClientRect().bottom;
    }

    function clampOscPaneHeight(px, minPx, maxPx, stack) {
        const stackH = (stack && stack.clientHeight) || 600;
        const dynamicMax = Math.max(maxPx, Math.floor(stackH * 0.55));
        return Math.max(minPx, Math.min(dynamicMax, px));
    }

    function bindHmSplitter(root, modalInstance) {
        const splitter = root.querySelector('[data-uscm-hm-splitter]');
        const stack = root.querySelector('[data-uscm-chart-stack]');
        if (!splitter || !stack || splitter._uscmHmBound) return;
        splitter._uscmHmBound = true;

        let dragging = false;

        function setHmHeight(px) {
            modalInstance.hmPaneHeight = clampOscPaneHeight(
                px,
                HM_PANE_MIN_PX,
                HM_PANE_MAX_PX,
                stack
            );
            stack.style.setProperty('--uscm-hm-h', modalInstance.hmPaneHeight + 'px');
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerdown', function (e) {
            if (!root.classList.contains('uscm-panel--hm')) return;
            dragging = true;
            splitter.classList.add('uscm-hm-splitter--active');
            try {
                splitter.setPointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            document.body.classList.add('uscm-row-resize');
            e.preventDefault();
        });

        splitter.addEventListener('pointermove', function (e) {
            if (!dragging) return;
            setHmHeight(oscPaneBoundaryY(stack, modalInstance, 'hm') - e.clientY);
        });

        function endDrag(e) {
            if (!dragging) return;
            dragging = false;
            splitter.classList.remove('uscm-hm-splitter--active');
            document.body.classList.remove('uscm-row-resize');
            try {
                splitter.releasePointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerup', endDrag);
        splitter.addEventListener('pointercancel', endDrag);
    }

    function bindMdSplitter(root, modalInstance) {
        const splitter = root.querySelector('[data-uscm-md-splitter]');
        const stack = root.querySelector('[data-uscm-chart-stack]');
        if (!splitter || !stack || splitter._uscmMdBound) return;
        splitter._uscmMdBound = true;

        let dragging = false;

        function setMdHeight(px) {
            modalInstance.mdPaneHeight = clampOscPaneHeight(
                px,
                MD_PANE_MIN_PX,
                MD_PANE_MAX_PX,
                stack
            );
            stack.style.setProperty('--uscm-md-h', modalInstance.mdPaneHeight + 'px');
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerdown', function (e) {
            if (!root.classList.contains('uscm-panel--md')) return;
            dragging = true;
            splitter.classList.add('uscm-md-splitter--active');
            try {
                splitter.setPointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            document.body.classList.add('uscm-row-resize');
            e.preventDefault();
        });

        splitter.addEventListener('pointermove', function (e) {
            if (!dragging) return;
            setMdHeight(oscPaneBoundaryY(stack, modalInstance, 'md') - e.clientY);
        });

        function endDrag(e) {
            if (!dragging) return;
            dragging = false;
            splitter.classList.remove('uscm-md-splitter--active');
            document.body.classList.remove('uscm-row-resize');
            try {
                splitter.releasePointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerup', endDrag);
        splitter.addEventListener('pointercancel', endDrag);
    }

    function bindRsiSplitter(root, modalInstance) {
        const splitter = root.querySelector('[data-uscm-rsi-splitter]');
        const stack = root.querySelector('[data-uscm-chart-stack]');
        if (!splitter || !stack || splitter._uscmRsiBound) return;
        splitter._uscmRsiBound = true;
        let dragging = false;

        function setRsiHeight(px) {
            modalInstance.rsiPaneHeight = clampOscPaneHeight(
                px,
                RSI_PANE_MIN_PX,
                RSI_PANE_MAX_PX,
                stack
            );
            stack.style.setProperty('--uscm-rsi-h', modalInstance.rsiPaneHeight + 'px');
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerdown', function (e) {
            if (!root.classList.contains('uscm-panel--rsi')) return;
            dragging = true;
            splitter.classList.add('uscm-rsi-splitter--active');
            try {
                splitter.setPointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            document.body.classList.add('uscm-row-resize');
            e.preventDefault();
        });

        splitter.addEventListener('pointermove', function (e) {
            if (!dragging) return;
            setRsiHeight(oscPaneBoundaryY(stack, modalInstance, 'rsi') - e.clientY);
        });

        function endDrag(e) {
            if (!dragging) return;
            dragging = false;
            splitter.classList.remove('uscm-rsi-splitter--active');
            document.body.classList.remove('uscm-row-resize');
            try {
                splitter.releasePointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerup', endDrag);
        splitter.addEventListener('pointercancel', endDrag);
    }

    function bindWrSplitter(root, modalInstance) {
        const splitter = root.querySelector('[data-uscm-wr-splitter]');
        const stack = root.querySelector('[data-uscm-chart-stack]');
        if (!splitter || !stack || splitter._uscmWrBound) return;
        splitter._uscmWrBound = true;
        let dragging = false;

        function setWrHeight(px) {
            modalInstance.wrPaneHeight = clampOscPaneHeight(
                px,
                WR_PANE_MIN_PX,
                WR_PANE_MAX_PX,
                stack
            );
            stack.style.setProperty('--uscm-wr-h', modalInstance.wrPaneHeight + 'px');
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerdown', function (e) {
            if (!root.classList.contains('uscm-panel--wr')) return;
            dragging = true;
            splitter.classList.add('uscm-wr-splitter--active');
            try {
                splitter.setPointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            document.body.classList.add('uscm-row-resize');
            e.preventDefault();
        });

        splitter.addEventListener('pointermove', function (e) {
            if (!dragging) return;
            setWrHeight(oscPaneBoundaryY(stack, modalInstance, 'wr') - e.clientY);
        });

        function endDrag(e) {
            if (!dragging) return;
            dragging = false;
            splitter.classList.remove('uscm-wr-splitter--active');
            document.body.classList.remove('uscm-row-resize');
            try {
                splitter.releasePointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerup', endDrag);
        splitter.addEventListener('pointercancel', endDrag);
    }

    function bindIndicatorDropdown(root) {
        const wrap = root.querySelector('[data-uscm-indicator-wrap]');
        const btn = root.querySelector('[data-uscm-indicator-toggle]');
        const menu = root.querySelector('[data-uscm-indicator-menu]');
        if (!wrap || !btn || !menu || wrap._uscmIndicatorBound) return;
        wrap._uscmIndicatorBound = true;

        function setOpen(open) {
            wrap.classList.toggle('uscm-indicator-wrap--open', open);
            menu.classList.toggle('uscm-hidden', !open);
            btn.setAttribute('aria-expanded', open ? 'true' : 'false');
        }

        btn.addEventListener('click', function (e) {
            e.stopPropagation();
            setOpen(menu.classList.contains('uscm-hidden'));
        });

        menu.addEventListener('click', function (e) {
            e.stopPropagation();
        });

        root.addEventListener('click', function () {
            setOpen(false);
        });

        global.addEventListener('keydown', function (e) {
            if (e.key === 'Escape') setOpen(false);
        });
    }

    function bindOverlayControls(root, modalInstance) {
        const host = root.querySelector('[data-uscm-overlays]');
        if (!host || host._uscmOverlayBound) return;
        host._uscmOverlayBound = true;

        const vwapCb = host.querySelector('[data-uscm-vwap-on]');
        const volCb = host.querySelector('[data-uscm-vol-on]');
        const hmCb = host.querySelector('[data-uscm-hm-on]');
        const mdCb = host.querySelector('[data-uscm-md-on]');

        function onOverlayChange() {
            modalInstance._readOverlayPrefs();
            modalInstance._prefsGen = (modalInstance._prefsGen || 0) + 1;
            modalInstance._persistIndicatorPrefs();
            modalInstance._rebuildOverlays();
            modalInstance._applyVolumeVisibility();
            modalInstance._applyHmIndicator();
            modalInstance._applyMdIndicator();
        }

        host.querySelectorAll('[data-uscm-ema-on]').forEach(function (emaCb) {
            emaCb.addEventListener('change', onOverlayChange);
        });
        host.querySelectorAll('[data-uscm-ema-period]').forEach(function (emaIn) {
            emaIn.addEventListener('change', onOverlayChange);
            emaIn.addEventListener('keydown', function (e) {
                if (e.key === 'Enter') {
                    e.preventDefault();
                    emaIn.blur();
                    onOverlayChange();
                }
            });
        });
        if (vwapCb) {
            vwapCb.addEventListener('change', onOverlayChange);
        }
        if (volCb) {
            volCb.addEventListener('change', onOverlayChange);
            volCb._uscmVolBound = true;
        }
        if (hmCb) {
            hmCb.addEventListener('change', onOverlayChange);
            hmCb._uscmHmBound = true;
        }
        if (mdCb) {
            mdCb.addEventListener('change', onOverlayChange);
            mdCb._uscmMdBound = true;
        }
    }

    function bindIntelSplitter(root, modalInstance) {
        const splitter = root.querySelector('[data-uscm-splitter]');
        const splitEl = root.querySelector('[data-uscm-split]');
        const panelEl = root.querySelector('.uscm-panel');
        if (!splitter || !splitEl || !panelEl || splitter._uscmBound) return;
        splitter._uscmBound = true;

        let dragging = false;

        function clampIntelWidth(px) {
            return Math.max(INTEL_PANEL_MIN_PX, Math.min(INTEL_PANEL_MAX_PX, px));
        }

        function setIntelWidth(px) {
            splitEl.style.setProperty('--uscm-intel-w', clampIntelWidth(px) + 'px');
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerdown', function (e) {
            if (!root.classList.contains('uscm-panel--with-intel')) return;
            dragging = true;
            splitter.classList.add('uscm-splitter--active');
            try {
                splitter.setPointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            document.body.classList.add('uscm-col-resize');
            e.preventDefault();
        });

        splitter.addEventListener('pointermove', function (e) {
            if (!dragging) return;
            const pr = panelEl.getBoundingClientRect();
            setIntelWidth(pr.right - e.clientX);
        });

        function endDrag(e) {
            if (!dragging) return;
            dragging = false;
            splitter.classList.remove('uscm-splitter--active');
            document.body.classList.remove('uscm-col-resize');
            try {
                splitter.releasePointerCapture(e.pointerId);
            } catch (err) {
                /* ignore */
            }
            modalInstance._notifyChartResize();
        }

        splitter.addEventListener('pointerup', endDrag);
        splitter.addEventListener('pointercancel', endDrag);

        splitter.addEventListener('keydown', function (e) {
            if (!root.classList.contains('uscm-panel--with-intel')) return;
            const cur = parseInt(
                getComputedStyle(splitEl).getPropertyValue('--uscm-intel-w'),
                10
            );
            const base = Number.isFinite(cur) ? cur : INTEL_PANEL_DEFAULT_PX;
            if (e.key === 'ArrowLeft') {
                setIntelWidth(base + 12);
                e.preventDefault();
            } else if (e.key === 'ArrowRight') {
                setIntelWidth(base - 12);
                e.preventDefault();
            }
        });
    }


    SecurityChartModal.prototype._updateRsiLayout = function () {
        const root = modalRoot;
        if (!root) return;
        const stack = root.querySelector('[data-uscm-chart-stack]');
        const splitter = root.querySelector('[data-uscm-rsi-splitter]');
        const pane = root.querySelector('[data-uscm-rsi-pane]');
        if (!stack) return;
        if (this.rsiEnabled) {
            root.classList.add('uscm-panel--rsi');
            if (splitter) splitter.classList.remove('uscm-hidden');
            if (pane) pane.classList.remove('uscm-hidden');
            stack.style.setProperty('--uscm-rsi-h', this.rsiPaneHeight + 'px');
        } else {
            root.classList.remove('uscm-panel--rsi');
            if (splitter) splitter.classList.add('uscm-hidden');
            if (pane) pane.classList.add('uscm-hidden');
        }
    };

    SecurityChartModal.prototype._updateWrLayout = function () {
        const root = modalRoot;
        if (!root) return;
        const stack = root.querySelector('[data-uscm-chart-stack]');
        const splitter = root.querySelector('[data-uscm-wr-splitter]');
        const pane = root.querySelector('[data-uscm-wr-pane]');
        if (!stack) return;
        if (this.wrEnabled) {
            root.classList.add('uscm-panel--wr');
            if (splitter) splitter.classList.remove('uscm-hidden');
            if (pane) pane.classList.remove('uscm-hidden');
            stack.style.setProperty('--uscm-wr-h', this.wrPaneHeight + 'px');
        } else {
            root.classList.remove('uscm-panel--wr');
            if (splitter) splitter.classList.add('uscm-hidden');
            if (pane) pane.classList.add('uscm-hidden');
        }
    };

    SecurityChartModal.prototype._destroyRsiIndicator = function () {
        const root = modalRoot;
        const el = root && root.querySelector('[data-uscm-rsi-chart]');
        if (this.rsiIndicator) {
            this.rsiIndicator.destroy(el);
            this.rsiIndicator = null;
        } else if (el) el.innerHTML = '';
    };

    SecurityChartModal.prototype._destroyWrIndicator = function () {
        const root = modalRoot;
        const el = root && root.querySelector('[data-uscm-wr-chart]');
        if (this.wrIndicator) {
            this.wrIndicator.destroy(el);
            this.wrIndicator = null;
        } else if (el) el.innerHTML = '';
    };

    SecurityChartModal.prototype._applyRsiIndicator = function () {
        const root = modalRoot;
        if (!root) return;
        this._updateRsiLayout();
        if (!this.rsiEnabled) {
            this._destroyRsiIndicator();
            return;
        }
        if (!this.chart || !this._barsCache.length || !global.OscillatorPaneIndicator) return;
        const el = root.querySelector('[data-uscm-rsi-chart]');
        if (!el) return;
        if (!this.rsiIndicator) this.rsiIndicator = new global.OscillatorPaneIndicator('rsi');
        const self = this;
        this.rsiIndicator.render({
            container: el,
            bars: this._barsCache,
            period: this.rsiPeriod,
            upper: this.rsiUpper,
            lower: this.rsiLower,
            isDark: isChartDarkTheme(),
            mainChart: this.chart,
            timeFormatter: function (time) { return crosshairLabelForTime(time, self.timeframe); },
            tickMarkFormatter: function (time) { return axisTickForTime(time, self.timeframe); },
        });
        requestAnimationFrame(function () {
            self._notifyChartResize();
            if (self.rsiIndicator) self.rsiIndicator.syncFromMain(self.chart);
            self._bindCrosshairHandlers();
        });
    };

    SecurityChartModal.prototype._applyWrIndicator = function () {
        const root = modalRoot;
        if (!root) return;
        this._updateWrLayout();
        if (!this.wrEnabled) {
            this._destroyWrIndicator();
            return;
        }
        if (!this.chart || !this._barsCache.length || !global.OscillatorPaneIndicator) return;
        const el = root.querySelector('[data-uscm-wr-chart]');
        if (!el) return;
        if (!this.wrIndicator) this.wrIndicator = new global.OscillatorPaneIndicator('williams');
        const self = this;
        this.wrIndicator.render({
            container: el,
            bars: this._barsCache,
            period: this.wrPeriod,
            upper: this.wrUpper,
            lower: this.wrLower,
            isDark: isChartDarkTheme(),
            mainChart: this.chart,
            timeFormatter: function (time) { return crosshairLabelForTime(time, self.timeframe); },
            tickMarkFormatter: function (time) { return axisTickForTime(time, self.timeframe); },
        });
        requestAnimationFrame(function () {
            self._notifyChartResize();
            if (self.wrIndicator) self.wrIndicator.syncFromMain(self.chart);
            self._bindCrosshairHandlers();
        });
    };

    SecurityChartModal.prototype._openIndicatorSetup = function (kind) {
        const root = modalRoot;
        if (!root) return;
        let pop = root.querySelector('[data-uscm-setup-pop]');
        if (!pop) {
            root.querySelector('.uscm-panel').insertAdjacentHTML(
                'beforeend',
                '<div class="uscm-setup-pop uscm-hidden" data-uscm-setup-pop role="dialog" aria-modal="true">' +
                    '<div class="uscm-setup-pop-card">' +
                    '<header class="uscm-setup-pop-head"><strong data-uscm-setup-title>Setup</strong>' +
                    '<button type="button" class="uscm-setup-close" data-uscm-setup-close aria-label="Close">&times;</button></header>' +
                    '<div class="uscm-setup-pop-body">' +
                    '<label>Period <input type="number" data-uscm-setup-period min="2" max="200" step="1"></label>' +
                    '<label>Upper band <input type="number" data-uscm-setup-upper step="0.1"></label>' +
                    '<label>Lower band <input type="number" data-uscm-setup-lower step="0.1"></label>' +
                    '</div>' +
                    '<footer class="uscm-setup-pop-foot">' +
                    '<button type="button" class="uscm-setup-save" data-uscm-setup-save>Save</button>' +
                    '</footer></div></div>'
            );
            pop = root.querySelector('[data-uscm-setup-pop]');
            const self = this;
            pop.querySelector('[data-uscm-setup-close]').addEventListener('click', function () {
                pop.classList.add('uscm-hidden');
            });
            pop.addEventListener('click', function (e) {
                if (e.target === pop) pop.classList.add('uscm-hidden');
            });
            pop.querySelector('[data-uscm-setup-save]').addEventListener('click', function () {
                const k = pop.getAttribute('data-kind');
                const period = Math.max(2, Math.floor(Number(pop.querySelector('[data-uscm-setup-period]').value)) || 14);
                const upper = Number(pop.querySelector('[data-uscm-setup-upper]').value);
                const lower = Number(pop.querySelector('[data-uscm-setup-lower]').value);
                if (k === 'williams') {
                    self.wrPeriod = period;
                    if (Number.isFinite(upper)) self.wrUpper = upper;
                    if (Number.isFinite(lower)) self.wrLower = lower;
                    self._applyWrIndicator();
                } else {
                    self.rsiPeriod = period;
                    if (Number.isFinite(upper)) self.rsiUpper = upper;
                    if (Number.isFinite(lower)) self.rsiLower = lower;
                    self._applyRsiIndicator();
                }
                self._prefsGen = (self._prefsGen || 0) + 1;
                if (!self._skipSavedPrefs) self._persistIndicatorPrefs();
                pop.classList.add('uscm-hidden');
            });
        }
        const isWr = kind === 'williams';
        pop.setAttribute('data-kind', isWr ? 'williams' : 'rsi');
        pop.querySelector('[data-uscm-setup-title]').textContent = isWr ? 'Williams %R setup' : 'RSI setup';
        pop.querySelector('[data-uscm-setup-period]').value = String(isWr ? this.wrPeriod : this.rsiPeriod);
        pop.querySelector('[data-uscm-setup-upper]').value = String(isWr ? this.wrUpper : this.rsiUpper);
        pop.querySelector('[data-uscm-setup-lower]').value = String(isWr ? this.wrLower : this.rsiLower);
        pop.classList.remove('uscm-hidden');
    };

    SecurityChartModal.prototype._destroyHmIndicator = function () {
        const root = modalRoot;
        const hmEl = root && root.querySelector('[data-uscm-hm-chart]');
        if (this.hmIndicator) {
            this.hmIndicator.destroy(hmEl);
            this.hmIndicator = null;
        } else if (hmEl) {
            hmEl.innerHTML = '';
        }
    };

    SecurityChartModal.prototype._destroyMdIndicator = function () {
        const root = modalRoot;
        const mdEl = root && root.querySelector('[data-uscm-md-chart]');
        if (this.mdIndicator) {
            this.mdIndicator.destroy(mdEl);
            this.mdIndicator = null;
        } else if (mdEl) {
            mdEl.innerHTML = '';
        }
        if (this.candleSeries && this.candleSeries.setMarkers) {
            try {
                this.candleSeries.setMarkers([]);
            } catch (e) {
                /* ignore */
            }
        }
    };

    SecurityChartModal.prototype._updateHmLayout = function () {
        const root = modalRoot;
        if (!root) return;
        const stack = root.querySelector('[data-uscm-chart-stack]');
        const splitter = root.querySelector('[data-uscm-hm-splitter]');
        const pane = root.querySelector('[data-uscm-hm-pane]');
        if (!stack) return;
        if (this.hmEnabled) {
            root.classList.add('uscm-panel--hm');
            if (splitter) splitter.classList.remove('uscm-hidden');
            if (pane) pane.classList.remove('uscm-hidden');
            stack.style.setProperty('--uscm-hm-h', this.hmPaneHeight + 'px');
        } else {
            root.classList.remove('uscm-panel--hm');
            if (splitter) splitter.classList.add('uscm-hidden');
            if (pane) pane.classList.add('uscm-hidden');
        }
    };

    SecurityChartModal.prototype._updateMdLayout = function () {
        const root = modalRoot;
        if (!root) return;
        const stack = root.querySelector('[data-uscm-chart-stack]');
        const splitter = root.querySelector('[data-uscm-md-splitter]');
        const pane = root.querySelector('[data-uscm-md-pane]');
        if (!stack) return;
        if (this.mdEnabled) {
            root.classList.add('uscm-panel--md');
            if (splitter) splitter.classList.remove('uscm-hidden');
            if (pane) pane.classList.remove('uscm-hidden');
            stack.style.setProperty('--uscm-md-h', this.mdPaneHeight + 'px');
        } else {
            root.classList.remove('uscm-panel--md');
            if (splitter) splitter.classList.add('uscm-hidden');
            if (pane) pane.classList.add('uscm-hidden');
        }
    };

    SecurityChartModal.prototype._applyHmIndicator = function () {
        const root = modalRoot;
        if (!root) return;
        this._updateHmLayout();
        if (!this.hmEnabled) {
            this._destroyHmIndicator();
            return;
        }
        if (!this.chart || !this._barsCache.length || !global.HilegaMilegaIndicator) {
            return;
        }
        const hmEl = root.querySelector('[data-uscm-hm-chart]');
        if (!hmEl) return;
        if (!this.hmIndicator) {
            this.hmIndicator = new global.HilegaMilegaIndicator();
        }
        const self = this;
        this.hmIndicator.render({
            container: hmEl,
            bars: this._barsCache,
            isDark: isChartDarkTheme(),
            mainChart: this.chart,
            timeFormatter: function (time) {
                return crosshairLabelForTime(time, self.timeframe);
            },
            tickMarkFormatter: function (time) {
                return axisTickForTime(time, self.timeframe);
            },
        });
        requestAnimationFrame(function () {
            self._notifyChartResize();
            if (self.chart && self.hmIndicator) {
                self.hmIndicator.syncFromMain(self.chart);
            }
            self._bindCrosshairHandlers();
        });
    };

    SecurityChartModal.prototype._applyMdPriceMarkers = function () {
        if (!this.candleSeries || !this.candleSeries.setMarkers) return;
        if (!this.mdEnabled || !this.mdIndicator || !this._barsCache.length) {
            try {
                this.candleSeries.setMarkers([]);
            } catch (e) {
                /* ignore */
            }
            return;
        }
        const markers = this.mdIndicator.getPriceMarkers(this._barsCache);
        try {
            this.candleSeries.setMarkers(markers || []);
        } catch (e2) {
            /* ignore */
        }
    };

    SecurityChartModal.prototype._applyMdIndicator = function () {
        const root = modalRoot;
        if (!root) return;
        this._updateMdLayout();
        if (!this.mdEnabled) {
            this._destroyMdIndicator();
            return;
        }
        if (!this.chart || !this._barsCache.length || !global.MacdDivergenceIndicator) {
            return;
        }
        const mdEl = root.querySelector('[data-uscm-md-chart]');
        if (!mdEl) return;
        if (!this.mdIndicator) {
            this.mdIndicator = new global.MacdDivergenceIndicator();
        }
        const self = this;
        this.mdIndicator.render({
            container: mdEl,
            bars: this._barsCache,
            isDark: isChartDarkTheme(),
            mainChart: this.chart,
            timeFormatter: function (time) {
                return crosshairLabelForTime(time, self.timeframe);
            },
            tickMarkFormatter: function (time) {
                return axisTickForTime(time, self.timeframe);
            },
        });
        this._applyMdPriceMarkers();
        requestAnimationFrame(function () {
            self._notifyChartResize();
            if (self.chart && self.mdIndicator) {
                self.mdIndicator.syncFromMain(self.chart);
            }
            self._bindCrosshairHandlers();
        });
    };

    SecurityChartModal.prototype._clearPriceLines = function () {
        if (this._priceLineHandles && this.candleSeries) {
            const series = this.candleSeries;
            this._priceLineHandles.forEach(function (h) {
                try {
                    if (h && series.removePriceLine) series.removePriceLine(h);
                } catch (e) {
                    /* ignore */
                }
            });
        }
        this._priceLineHandles = [];
    };

    SecurityChartModal.prototype._clearSessionSeparators = function () {
        if (this._sessionSepUnsub && typeof this._sessionSepUnsub === 'function') {
            try {
                this._sessionSepUnsub();
            } catch (e) {
                /* ignore */
            }
        }
        this._sessionSepUnsub = null;
        this._sessionBreakIndexes = [];
        const root = modalRoot;
        if (!root) return;
        const host = root.querySelector('[data-uscm-session-seps]');
        if (host) host.innerHTML = '';
    };

    SecurityChartModal.prototype._ensureSessionSepHost = function () {
        const root = this._ensureDom();
        const pane = root.querySelector('[data-uscm-main-pane]');
        if (!pane) return null;
        let host = pane.querySelector('[data-uscm-session-seps]');
        if (!host) {
            host = document.createElement('div');
            host.className = 'uscm-session-seps';
            host.setAttribute('data-uscm-session-seps', '');
            host.setAttribute('aria-hidden', 'true');
            pane.appendChild(host);
        }
        return host;
    };

    SecurityChartModal.prototype._positionSessionSeparators = function () {
        if (!this._sessionSeparatorsEnabled || !this.chart) return;
        const host = this._ensureSessionSepHost();
        if (!host) return;
        const indexes = this._sessionBreakIndexes || [];
        if (!indexes.length) {
            host.innerHTML = '';
            return;
        }
        const ts = this.chart.timeScale();
        const parts = [];
        indexes.forEach(function (idx) {
            // Midpoint between last bar of previous session and first of next.
            const x0 = ts.logicalToCoordinate(idx - 1);
            const x1 = ts.logicalToCoordinate(idx);
            if (x0 == null || x1 == null) return;
            const x = (x0 + x1) / 2;
            if (!Number.isFinite(x)) return;
            parts.push(
                '<div class="uscm-session-sep" style="left:' +
                    Math.round(x) +
                    'px" title="Session break"></div>'
            );
        });
        host.innerHTML = parts.join('');
    };

    SecurityChartModal.prototype._applySessionSeparators = function () {
        this._clearSessionSeparators();
        if (!this._sessionSeparatorsEnabled || isDailyTimeframe(this.timeframe)) return;
        if (!this.chart || !this._barsCache || !this._barsCache.length) return;
        this._sessionBreakIndexes = sessionBreakLogicalIndexes(this._barsCache);
        if (!this._sessionBreakIndexes.length) return;
        this._ensureSessionSepHost();
        this._positionSessionSeparators();
        const self = this;
        const handler = function () {
            self._positionSessionSeparators();
        };
        try {
            this.chart.timeScale().subscribeVisibleLogicalRangeChange(handler);
            this._sessionSepUnsub = function () {
                try {
                    self.chart.timeScale().unsubscribeVisibleLogicalRangeChange(handler);
                } catch (e) {
                    /* ignore */
                }
            };
        } catch (e) {
            this._sessionSepUnsub = null;
        }
    };

    /**
     * Draw horizontal levels from config.priceLines / config.levels.
     * Each item: { price|value, title|label, color, lineWidth, lineStyle }.
     * Labels appear on the right price scale (axisLabelVisible).
     */
    SecurityChartModal.prototype._applyPriceLines = function () {
        this._clearPriceLines();
        if (!this.candleSeries || typeof this.candleSeries.createPriceLine !== 'function') return;
        const LWC = global.LightweightCharts;
        const raw =
            this._priceLinesActive != null ? this._priceLinesActive : this._priceLinesConfig;
        if (!raw || !raw.length) return;
        const handles = [];
        const self = this;
        raw.forEach(function (item) {
            if (!item) return;
            const price = Number(item.price != null ? item.price : item.value);
            if (!Number.isFinite(price)) return;
            const title = String(item.title || item.label || '').trim();
            let lineStyle = 0;
            if (item.lineStyle != null && Number.isFinite(Number(item.lineStyle))) {
                lineStyle = Number(item.lineStyle);
            } else if (LWC && LWC.LineStyle && item.dashed) {
                lineStyle = LWC.LineStyle.Dashed;
            }
            try {
                const h = self.candleSeries.createPriceLine({
                    price: price,
                    color: item.color || '#d4a017',
                    lineWidth: item.lineWidth != null ? Number(item.lineWidth) || 1 : 1,
                    lineStyle: lineStyle,
                    axisLabelVisible: item.axisLabelVisible != null ? !!item.axisLabelVisible : true,
                    title: title,
                });
                if (h) handles.push(h);
            } catch (e) {
                /* ignore bad levels */
            }
        });
        this._priceLineHandles = handles;
    };

    SecurityChartModal.prototype._destroyChart = function () {
        this._clearCrosshairHandlers();
        this._clearPriceLines();
        this._clearSessionSeparators();
        this._destroyHmIndicator();
        this._destroyMdIndicator();
        this._destroyRsiIndicator();
        this._destroyWrIndicator();
        if (this.resizeObs) {
            this.resizeObs.disconnect();
            this.resizeObs = null;
        }
        if (this.chart) {
            try {
                this.chart.remove();
            } catch (e) {
                /* ignore */
            }
            this.chart = null;
        }
        this.candleSeries = null;
        this.volumeSeries = null;
        this.emaSeriesList = [null, null, null];
        this.vwapSeries = null;
        this._barsCache = [];
        const el = modalRoot && modalRoot.querySelector('[data-uscm-chart]');
        if (el) el.innerHTML = '';
    };


    SecurityChartModal.prototype.setFullscreen = function (on) {
        const root = modalRoot;
        if (!root) return;
        this._fullscreen = !!on;
        root.classList.toggle('uscm-fullscreen', this._fullscreen);
        const btn = root.querySelector('[data-uscm-fullscreen]');
        if (btn) {
            btn.textContent = this._fullscreen ? '❐' : '⛶';
            btn.setAttribute('aria-label', this._fullscreen ? 'Exit full screen' : 'Full screen');
            btn.setAttribute('title', this._fullscreen ? 'Exit full screen' : 'Full screen');
            btn.setAttribute('aria-pressed', this._fullscreen ? 'true' : 'false');
        }
        const self = this;
        requestAnimationFrame(function () {
            self._notifyChartResize();
            requestAnimationFrame(function () {
                self._notifyChartResize();
            });
        });
    };

    SecurityChartModal.prototype.toggleFullscreen = function () {
        this.setFullscreen(!this._fullscreen);
    };

    SecurityChartModal.prototype.close = function () {
        this._open = false;
        this._openSeq = (this._openSeq || 0) + 1;
        if (this._fullscreen) this.setFullscreen(false);
        if (this.abortLoad) {
            this.abortLoad.aborted = true;
            this.abortLoad = null;
        }
        if (this.unsubLive) {
            this.unsubLive();
            this.unsubLive = null;
        }
        this._destroyChart();
        if (modalRoot) {
            modalRoot.classList.remove('uscm-open');
            modalRoot.classList.remove('uscm-panel--with-intel');
            modalRoot.classList.remove('uscm-panel--rsi');
            modalRoot.classList.remove('uscm-panel--wr');
            const setupPop = modalRoot.querySelector('[data-uscm-setup-pop]');
            if (setupPop) setupPop.classList.add('uscm-hidden');
            modalRoot.classList.add('uscm-intel-empty');
            modalRoot.classList.add('uscm-hidden');
            const intel = modalRoot.querySelector('[data-uscm-intel]');
            if (intel && global.TradeIntelligencePanel) {
                global.TradeIntelligencePanel.clear(intel);
            }
        }
        this.instrumentKey = null;
        this._screenerData = null;
        this._direction = '';
        this._priceLinesConfig = [];
        this._priceLineHandles = [];
    };

    SecurityChartModal.prototype._readOverlayPrefs = function () {
        const root = modalRoot;
        if (!root) return;
        const self = this;
        if (!this.emaSlots || this.emaSlots.length !== EMA_SLOT_DEFAULTS.length) {
            this.emaSlots = defaultEmaSlots();
        }
        root.querySelectorAll('[data-uscm-ema-on]').forEach(function (emaCb) {
            const idx = Number(emaCb.getAttribute('data-ema-idx') || 0);
            if (!self.emaSlots[idx]) return;
            self.emaSlots[idx].enabled = emaCb.checked;
        });
        root.querySelectorAll('[data-uscm-ema-period]').forEach(function (emaIn) {
            const idx = Number(emaIn.getAttribute('data-ema-idx') || 0);
            if (!self.emaSlots[idx]) return;
            const fallback = EMA_SLOT_DEFAULTS[idx] || EMA_SLOT_DEFAULTS[0];
            self.emaSlots[idx].period = clampEmaPeriod(emaIn.value, fallback);
            emaIn.value = String(self.emaSlots[idx].period);
            emaIn.disabled = !self.emaSlots[idx].enabled;
        });
        const vwapCb = root.querySelector('[data-uscm-vwap-on]');
        if (vwapCb) this.vwapEnabled = vwapCb.checked;
        const hmCb = root.querySelector('[data-uscm-hm-on]');
        if (hmCb) this.hmEnabled = hmCb.checked;
        const mdCb = root.querySelector('[data-uscm-md-on]');
        if (mdCb) this.mdEnabled = mdCb.checked;
        const volCb = root.querySelector('[data-uscm-vol-on]');
        if (volCb) this.volumeEnabled = volCb.checked;
        const rsiCb = root.querySelector('[data-uscm-rsi-on]');
        if (rsiCb) this.rsiEnabled = rsiCb.checked;
        const wrCb = root.querySelector('[data-uscm-wr-on]');
        if (wrCb) this.wrEnabled = wrCb.checked;
    };

    SecurityChartModal.prototype._persistIndicatorPrefs = function () {
        if (this._skipSavedPrefs) return;
        const self = this;
        const prefs = snapshotIndicators(this);
        this._savedIndicatorPrefs = prefs;
        this._prefsInflight = (this._prefsInflight || 0) + 1;
        fetch(API_BASE + '/api/chart/indicator-prefs', {
            method: 'PUT',
            headers: authHeaders(),
            credentials: 'same-origin',
            cache: 'no-store',
            body: JSON.stringify(prefs),
        })
            .catch(function () {})
            .then(function () {
                self._prefsInflight = Math.max(0, (self._prefsInflight || 1) - 1);
            });
    };

    SecurityChartModal.prototype._refreshIndicatorPrefs = function () {
        const self = this;
        const gen = this._prefsGen || 0;
        return fetch(API_BASE + '/api/chart/indicator-prefs', {
            headers: authHeaders(),
            credentials: 'same-origin',
            cache: 'no-store',
        })
            .then(function (r) {
                return r.json();
            })
            .then(function (res) {
                if (!res || !res.success || self._prefsGen !== gen || !self._open) return;
                if (self._prefsInflight) return;
                if (!res.prefs) return;
                self._savedIndicatorPrefs = res.prefs;
                applyIndicatorPrefs(self, res.prefs);
                self._syncOverlayUi();
                self._rebuildOverlays();
                self._applyVolumeVisibility();
                self._applyHmIndicator();
                self._applyMdIndicator();
                self._applyRsiIndicator();
                self._applyWrIndicator();
            })
            .catch(function () {});
    };

    SecurityChartModal.prototype._syncOverlayUi = function () {
        const root = modalRoot;
        if (!root) return;
        const self = this;
        if (!this.emaSlots || this.emaSlots.length !== EMA_SLOT_DEFAULTS.length) {
            this.emaSlots = defaultEmaSlots();
        }
        root.querySelectorAll('[data-uscm-ema-on]').forEach(function (emaCb) {
            const idx = Number(emaCb.getAttribute('data-ema-idx') || 0);
            if (!self.emaSlots[idx]) return;
            emaCb.checked = !!self.emaSlots[idx].enabled;
        });
        root.querySelectorAll('[data-uscm-ema-period]').forEach(function (emaIn) {
            const idx = Number(emaIn.getAttribute('data-ema-idx') || 0);
            if (!self.emaSlots[idx]) return;
            emaIn.value = String(self.emaSlots[idx].period);
            emaIn.disabled = !self.emaSlots[idx].enabled;
        });
        const vwapCb = root.querySelector('[data-uscm-vwap-on]');
        const hmCb = root.querySelector('[data-uscm-hm-on]');
        const mdCb = root.querySelector('[data-uscm-md-on]');
        const volCb = root.querySelector('[data-uscm-vol-on]');
        if (vwapCb) vwapCb.checked = this.vwapEnabled;
        if (volCb) volCb.checked = this.volumeEnabled;
        if (hmCb) hmCb.checked = this.hmEnabled;
        if (mdCb) mdCb.checked = this.mdEnabled;
        const rsiCb = root.querySelector('[data-uscm-rsi-on]');
        const wrCb = root.querySelector('[data-uscm-wr-on]');
        if (rsiCb) rsiCb.checked = this.rsiEnabled;
        if (wrCb) wrCb.checked = this.wrEnabled;
    };

    SecurityChartModal.prototype._rebuildOverlays = function () {
        if (!this.chart || !this._barsCache.length) return;
        const self = this;
        const vwapData = computeSessionVwap(this._barsCache);
        (this.emaSeriesList || []).forEach(function (series, i) {
            if (!series || !self.emaSlots[i]) return;
            const slot = self.emaSlots[i];
            const emaData = computeEma(self._barsCache, slot.period);
            series.applyOptions({
                visible: !!slot.enabled,
                title: 'EMA(' + slot.period + ')',
                color: EMA_COLORS[i] || EMA_COLORS[0],
            });
            series.setData(slot.enabled && emaData.length ? emaData : []);
        });
        if (this.vwapSeries) {
            this.vwapSeries.applyOptions({ visible: this.vwapEnabled });
            this.vwapSeries.setData(this.vwapEnabled && vwapData.length ? vwapData : []);
        }
    };

    SecurityChartModal.prototype.setTimeframe = function (tf) {
        if (!this.config || tf === this.timeframe) return;
        this.timeframe = tf;
        const root = this._ensureDom();
        root.querySelectorAll('.uscm-tf-btn').forEach(function (b) {
            b.classList.toggle('active', b.dataset.tf === tf);
        });
        this._loadHistorical();
    };

    SecurityChartModal.prototype._resetLtpDisplay = function () {
        const root = modalRoot;
        if (!root) return;
        const ltpEl = root.querySelector('[data-uscm-ltp]');
        const chgEl = root.querySelector('[data-uscm-chg]');
        if (ltpEl) {
            ltpEl.textContent = '—';
            ltpEl.classList.remove('up', 'down');
        }
        if (chgEl) chgEl.textContent = '';
    };

    SecurityChartModal.prototype._seedLtpFromBars = function () {
        if (!this._barsCache.length) return;
        const last = this._barsCache[this._barsCache.length - 1];
        const close = last && Number(last.close);
        if (!Number.isFinite(close)) return;
        this._updateLtp({ ltp: close, change: null, change_pct: null });
    };

    SecurityChartModal.prototype._updateLtp = function (data) {
        const root = modalRoot;
        if (!root) return;
        const ltpEl = root.querySelector('[data-uscm-ltp]');
        const chgEl = root.querySelector('[data-uscm-chg]');
        if (!ltpEl) return;
        const ltp = extractLtp(data);
        if (ltp == null) return;
        ltpEl.textContent = ltp.toLocaleString('en-IN', {
            maximumFractionDigits: 2,
        });
        const chg = data.change;
        const pct = data.change_pct;
        if (chg == null || pct == null) return;
        ltpEl.classList.remove('up', 'down');
        const chgText =
            (chg >= 0 ? '+' : '') +
            Number(chg).toFixed(2) +
            ' (' +
            (pct >= 0 ? '+' : '') +
            Number(pct).toFixed(2) +
            '%)';
        ltpEl.classList.add(chg >= 0 ? 'up' : 'down');
        if (chgEl) chgEl.textContent = chgText;
    };

    SecurityChartModal.prototype._applyBars = function (bars) {
        const LWC = global.LightweightCharts;
        const root = this._ensureDom();
        const chartEl = root.querySelector('[data-uscm-chart]');
        const sk = root.querySelector('[data-uscm-skeleton]');
        if (!bars || !bars.length) {
            sk.textContent = 'No candle data';
            sk.style.display = 'flex';
            return;
        }
        sk.style.display = 'none';
        this._destroyChart();
        const isDark = isChartDarkTheme();
        const colors = chartThemeColors();
        const grid = isDark ? 'rgba(180, 210, 190, 0.14)' : 'rgba(40, 70, 55, 0.16)';
        const text = isDark ? '#8fa398' : '#3d5248';
        const tf = this.timeframe;
        this.chart = LWC.createChart(chartEl, {
            layout: {
                background: { color: isDark ? '#0c1210' : '#f4f7f5' },
                textColor: text,
            },
            grid: { vertLines: { color: grid }, horzLines: { color: grid } },
            crosshair: { mode: LWC.CrosshairMode.Normal },
            rightPriceScale: { borderColor: grid },
            localization: {
                locale: 'en-IN',
                timeFormatter: function (time) {
                    return crosshairLabelForTime(time, tf);
                },
            },
            timeScale: {
                borderColor: grid,
                timeVisible: true,
                secondsVisible: false,
                tickMarkFormatter: function (time) {
                    return axisTickForTime(time, tf);
                },
            },
        });
        this.candleSeries = this.chart.addCandlestickSeries({
            upColor: colors.candleUp,
            downColor: colors.candleDown,
            borderVisible: false,
            wickUpColor: colors.candleUp,
            wickDownColor: colors.candleDown,
        });
        this.volumeSeries = this.chart.addHistogramSeries({
            color: '#64748b',
            priceFormat: { type: 'volume' },
            priceScaleId: '',
        });
        this._readOverlayPrefs();
        this.emaSeriesList = [];
        const selfEma = this;
        (this.emaSlots || defaultEmaSlots()).forEach(function (slot, i) {
            selfEma.emaSeriesList[i] = selfEma.chart.addLineSeries({
                color: EMA_COLORS[i] || EMA_COLORS[0],
                lineWidth: 2,
                title: 'EMA(' + slot.period + ')',
                priceLineVisible: false,
                lastValueVisible: true,
                visible: !!slot.enabled,
            });
        });
        this.vwapSeries = this.chart.addLineSeries({
            color: this._vwapColor || colors.vwap,
            lineWidth: this._vwapLineWidth != null ? this._vwapLineWidth : 2,
            title: 'VWAP',
            priceLineVisible: false,
            lastValueVisible: true,
            visible: this.vwapEnabled,
        });
        this.chart.priceScale('').applyOptions({
            scaleMargins: { top: 0.82, bottom: 0 },
        });
        this._barsCache = bars.map(function (b) {
            return normalizeBarFromApi(b, tf);
        });
        const candles = this._barsCache.map(function (b) {
            return { time: b.time, open: b.open, high: b.high, low: b.low, close: b.close };
        });
        const vols = this._barsCache.map(function (b) {
            const up = b.close >= b.open;
            return {
                time: b.time,
                value: b.volume,
                color: up ? colors.volumeUp : colors.volumeDown,
            };
        });
        this.candleSeries.setData(candles);
        this.volumeSeries.setData(vols);
        this._applyVolumeVisibility();
        this._rebuildOverlays();
        this._applyPriceLines();
        const last = candles[candles.length - 1];
        this._lastBarTime = last ? last.time : null;
        this._lastOhlc = last
            ? { open: last.open, high: last.high, low: last.low, close: last.close }
            : null;
        setInitialVisibleBars(this.chart, candles.length);
        this._applySessionSeparators();
        this._seedLtpFromBars();
        this._applyHmIndicator();
        this._applyMdIndicator();
        this._applyRsiIndicator();
        this._applyWrIndicator();
        this._bindCrosshairHandlers();
        const self = this;
        if (typeof ResizeObserver !== 'undefined') {
            this.resizeObs = new ResizeObserver(function () {
                if (!self.chart || !chartEl.clientWidth) return;
                self.chart.applyOptions({
                    width: chartEl.clientWidth,
                    height: chartEl.clientHeight,
                });
                self._positionSessionSeparators();
            });
            this.resizeObs.observe(chartEl);
        }
        self.chart.applyOptions({
            width: chartEl.clientWidth,
            height: chartEl.clientHeight,
        });
        self._positionSessionSeparators();
    };

    SecurityChartModal.prototype._loadHistorical = function () {
        const self = this;
        const token = { aborted: false };
        const lotReqId = this._lotReqId;
        this.abortLoad = token;
        const root = this._ensureDom();
        this._resetLtpDisplay();
        root.querySelector('[data-uscm-skeleton]').style.display = 'flex';
        root.querySelector('[data-uscm-skeleton]').textContent = 'Loading ' + self.timeframe + '…';
        fetchCandlesForOpenChart({
            symbol: self.config.symbol,
            instrumentType: self.config.instrumentType,
            instrumentKey: self.instrumentKey,
            exchange: self.config.exchange,
            timeframe: self.timeframe,
        })
            .then(function (res) {
                if (token.aborted || !res.success) {
                    if (!token.aborted && res.error) {
                        root.querySelector('[data-uscm-skeleton]').textContent = res.error;
                    }
                    return;
                }
                self.instrumentKey = res.instrument_key || self.instrumentKey;
                if (
                    self._lotReqId === lotReqId &&
                    res &&
                    Object.prototype.hasOwnProperty.call(res, 'lot_size')
                ) {
                    self._setQtyLot(res.lot_size);
                }
                self._applyBars(res.bars || []);
                if (self.unsubLive) {
                    self.unsubLive();
                    self.unsubLive = null;
                }
                self.unsubLive = ChartWebSocketManager.subscribe(self.instrumentKey, function (q) {
                    self._updateLtp(q);
                    self._tickBar(q);
                });
            })
            .catch(function (err) {
                if (!token.aborted) {
                    root.querySelector('[data-uscm-skeleton]').textContent =
                        err.message || 'Chart load failed';
                }
            });
    };

    SecurityChartModal.prototype._refreshOverlays = function () {
        if (!this._barsCache.length) return;
        const self = this;
        (this.emaSeriesList || []).forEach(function (series, i) {
            const slot = self.emaSlots && self.emaSlots[i];
            if (!series || !slot || !slot.enabled) return;
            const emaData = computeEma(self._barsCache, slot.period);
            if (emaData.length) {
                series.update(emaData[emaData.length - 1]);
            }
        });
        if (this.vwapEnabled && this.vwapSeries) {
            const vwapData = computeSessionVwap(this._barsCache);
            if (vwapData.length) {
                this.vwapSeries.update(vwapData[vwapData.length - 1]);
            }
        }
    };

    SecurityChartModal.prototype._tickBar = function (quote) {
        const ltpVal = extractLtp(quote);
        if (!this.candleSeries || ltpVal == null || this._lastBarTime == null || !this._lastOhlc)
            return;
        const ltp = ltpVal;
        const o = this._lastOhlc;
        o.close = ltp;
        o.high = Math.max(o.high, ltp);
        o.low = Math.min(o.low, ltp);
        const lastBar = this._barsCache[this._barsCache.length - 1];
        if (lastBar && lastBar.time === this._lastBarTime) {
            lastBar.close = o.close;
            lastBar.high = o.high;
            lastBar.low = o.low;
        }
        try {
            this.candleSeries.update({
                time: this._lastBarTime,
                open: o.open,
                high: o.high,
                low: o.low,
                close: o.close,
            });
            this._refreshOverlays();
            if (this.hmIndicator && this.hmEnabled) {
                this.hmIndicator.updateLastBar(this._barsCache);
            }
            if (this.mdIndicator && this.mdEnabled) {
                this.mdIndicator.updateLastBar(this._barsCache);
                this._applyMdPriceMarkers();
            }
            if (this.rsiIndicator && this.rsiEnabled) {
                this.rsiIndicator.updateLast(this._barsCache, {
                    period: this.rsiPeriod,
                    upper: this.rsiUpper,
                    lower: this.rsiLower,
                });
            }
            if (this.wrIndicator && this.wrEnabled) {
                this.wrIndicator.updateLast(this._barsCache, {
                    period: this.wrPeriod,
                    upper: this.wrUpper,
                    lower: this.wrLower,
                });
            }
        } catch (e) {
            /* ignore occasional time mismatch */
        }
    };

    SecurityChartModal.prototype.open = function (config) {
        const self = this;
        config = config || {};
        this.config = {
            symbol: (config.symbol || '').trim(),
            instrumentType: (config.instrumentType || 'FUT').toUpperCase(),
            exchange: config.exchange || 'NSE',
            instrumentKey: config.instrumentKey || config.instrument_key || '',
            displaySymbol: config.displaySymbol || config.symbol,
            metadata: config.metadata || {},
        };
        this.timeframe = config.timeframe || '5m';
        this.instrumentKey = this.config.instrumentKey;
        this.displaySymbol = this.config.displaySymbol || this.config.symbol;
        this._lotReqId = (this._lotReqId || 0) + 1;
        this._screenerData = config.screenerData || config.screener || null;
        this._direction =
            config.direction ||
            (this._screenerData && this._screenerData.direction) ||
            '';
        this._priceLinesConfig = Array.isArray(config.priceLines)
            ? config.priceLines
            : Array.isArray(config.levels)
              ? config.levels
              : [];
        this._priceLinesActive = this._priceLinesConfig;
        // Session separators on by default for intraday (Equity + Future).
        this._sessionSeparatorsEnabled =
            config.sessionSeparators != null ? !!config.sessionSeparators : true;
        this._instrumentToggle = config.instrumentToggle || null;
        this._vwapColor = config.vwapColor || null;
        this._vwapLineWidth =
            config.vwapLineWidth != null && Number.isFinite(Number(config.vwapLineWidth))
                ? Math.max(1, Math.floor(Number(config.vwapLineWidth)))
                : null;
        this._skipSavedPrefs = !!config.skipSavedPrefs;
        this.emaSlots = normalizeEmaSlots(config);
        this.vwapEnabled = config.vwapEnabled != null ? !!config.vwapEnabled : true;
        this.hmEnabled = config.hmEnabled != null ? !!config.hmEnabled : false;
        this.mdEnabled =
            config.macdDivergenceEnabled != null
                ? !!config.macdDivergenceEnabled
                : config.mdEnabled != null
                  ? !!config.mdEnabled
                  : false;
        this.volumeEnabled = config.volumeEnabled != null ? !!config.volumeEnabled : true;
        this.rsiEnabled =
            config.rsiEnabled != null
                ? !!config.rsiEnabled
                : false;
        this.wrEnabled =
            config.williamsEnabled != null
                ? !!config.williamsEnabled
                : config.wrEnabled != null
                  ? !!config.wrEnabled
                  : false;
        this.rsiPeriod =
            config.rsiPeriod != null
                ? Math.max(2, Math.floor(Number(config.rsiPeriod)) || RSI_DEFAULTS.period)
                : RSI_DEFAULTS.period;
        this.rsiUpper =
            config.rsiUpper != null && Number.isFinite(Number(config.rsiUpper))
                ? Number(config.rsiUpper)
                : RSI_DEFAULTS.upper;
        this.rsiLower =
            config.rsiLower != null && Number.isFinite(Number(config.rsiLower))
                ? Number(config.rsiLower)
                : RSI_DEFAULTS.lower;
        this.wrPeriod =
            config.wrPeriod != null
                ? Math.max(2, Math.floor(Number(config.wrPeriod)) || WR_DEFAULTS.period)
                : config.williamsPeriod != null
                  ? Math.max(2, Math.floor(Number(config.williamsPeriod)) || WR_DEFAULTS.period)
                  : WR_DEFAULTS.period;
        this.wrUpper =
            config.wrUpper != null && Number.isFinite(Number(config.wrUpper))
                ? Number(config.wrUpper)
                : config.williamsUpper != null && Number.isFinite(Number(config.williamsUpper))
                  ? Number(config.williamsUpper)
                  : WR_DEFAULTS.upper;
        this.wrLower =
            config.wrLower != null && Number.isFinite(Number(config.wrLower))
                ? Number(config.wrLower)
                : config.williamsLower != null && Number.isFinite(Number(config.williamsLower))
                  ? Number(config.williamsLower)
                  : WR_DEFAULTS.lower;
        if (config.indicatorsEnabled === false || config.noIndicators === true) {
            this.emaSlots = this.emaSlots.map(function (s) {
                return { enabled: false, period: s.period };
            });
            this.vwapEnabled = false;
            this.hmEnabled = false;
            this.volumeEnabled = false;
            if (config.rsiEnabled == null) this.rsiEnabled = false;
            if (config.williamsEnabled == null && config.wrEnabled == null) this.wrEnabled = false;
            // macdDivergenceEnabled is independent of noIndicators — set after/alongside
            if (config.macdDivergenceEnabled == null && config.mdEnabled == null) {
                this.mdEnabled = false;
            }
        }
        if (!this._skipSavedPrefs && this._savedIndicatorPrefs) {
            applyIndicatorPrefs(this, this._savedIndicatorPrefs);
        }
        this._openSeq = (this._openSeq || 0) + 1;
        const openSeq = this._openSeq;
        this._prefsGen = (this._prefsGen || 0) + 1;

        return ensureAssets().then(function () {
            const root = self._ensureDom();
            self._upgradeChartDom();
            self._syncOverlayUi();
            self._renderHeader();
            self._loadFutureLotSize();
            self._renderIntelligence();
            root.querySelectorAll('.uscm-tf-btn').forEach(function (b) {
                b.classList.toggle('active', b.dataset.tf === self.timeframe);
            });
            root.classList.remove('uscm-hidden');
            requestAnimationFrame(function () {
                root.classList.add('uscm-open');
            });
            self._open = true;
            // Candle request starts immediately. Indicator prefs must not queue ahead of it.
            self._loadHistorical();
            if (self._skipSavedPrefs) {
                return Promise.resolve();
            }
            return self._refreshIndicatorPrefs().then(function () {
                if (!self._open || self._openSeq !== openSeq) return;
            });
        });
    };

    const singletonModal = new SecurityChartModal();

    function openSecurityChart(config) {
        return singletonModal.open(config || {});
    }

    function closeSecurityChart() {
        singletonModal.close();
    }

    global.SecurityChartEngine = {
        openSecurityChart: openSecurityChart,
        closeSecurityChart: closeSecurityChart,
        ChartWebSocketManager: ChartWebSocketManager,
        ensureAssets: ensureAssets,
    };

    /** Alias for scanner modules expecting openChartModal(config). */
    global.openChartModal = openSecurityChart;
})(typeof window !== 'undefined' ? window : globalThis);
