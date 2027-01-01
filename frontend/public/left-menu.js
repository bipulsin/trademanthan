/**
 * Tradentical Left Menu - Unified panel for all post-login pages
 * Loads left-menu.html, handles collapse/expand, navigation, auth
 */
/** API base: same origin as www.tradewithcto.com (legacy domains redirect here). */
function trademanthanApiBase() {
    const h = window.location.hostname;
    if (h === 'localhost' || h === '127.0.0.1') return 'http://localhost:8000';
    return window.location.origin;
}

let isAuthenticating = false;
let hasRedirected = false;
let isAuthenticated = false;

const MENU_HTML_PATH = 'left-menu.html?v=3.61';
const DISCLAIMER_SCRIPT_PATH = 'disclaimer.js?v=1.1';
const NOTIFY_TRADE_CHANNEL_SCRIPT = 'notify-trade-channel.js?v=3';
const SITE_FOOTER_SCRIPT_PATH = 'site-footer.js?v=1';
const LEFT_MENU_VISIBILITY_STORAGE_KEY = 'tradentical_left_menu_visibility';
const LEFT_MENU_ORDER_STORAGE_KEY = 'tradentical_left_menu_order';

class LeftMenu {
    constructor() {
        this.currentPage = this.getCurrentPage();
        this.isAuthenticated = false;
        this.collapsed = localStorage.getItem('leftMenuCollapsed') === 'true';
        this.applyThemeImmediate();
        this.init();
    }

    applyThemeImmediate() {
        const theme = localStorage.getItem('tradentical_theme') || 'dark';
        document.body.setAttribute('data-theme', theme);
        if (this.isThemePage()) document.body.classList.add('theme-page');
    }

    isThemePage() {
        const path = window.location.pathname;
        return /desktop|dashboard|cargpt|broker|strategy|reports|settings|carsetup|arbitrage|pivot-breakout|intraoption|stockOptions|stockoptions|multiLegOptions|multilegoptions|smartfuture|vajrafutures|dailyfutures|volumemismatchfutures|admintwc|kavachIgnitionDiag|rs-journey|future_screener|future-screener|momentx|mxback|tradelog|kavach-bt-checkpoint|commDiv|commdiv|havwap|divtest|analysis|iron-condor|dailyRSchecklist|tarang|mtf-swing|mtfswing|open-low-high|openlowhigh|camarilla-edge|camarillaedge|kairos|activeFutures|LunchEdge|lunchedge/.test(path);
    }

    getCurrentPage() {
        const path = window.location.pathname;
        if (path.includes('desktop')) return 'desktop';
        if (path.includes('dashboard')) return 'dashboard';
        if (path.includes('gochart')) return 'gochart';
        if (path.includes('strategy')) return 'strategy';
        if (path.includes('broker')) return 'broker';
        if (path.includes('algo')) return 'algo';
        if (path.includes('scan')) return 'scan';
        if (path.includes('settings')) return 'settings';
        if (path.includes('tradelog')) return 'tradelog';
        if (path.includes('kavach-bt-checkpoint')) return 'kavach-bt-checkpoint';
        if (path.includes('reports')) return 'reports';
        if (path.toLowerCase().includes('stockoptions')) return 'stockoptions';
        if (path.includes('intraoption')) return 'intraoption';
        if (path.includes('smartfuture')) return 'smartfuture';
        if (path.includes('vajrafutures')) return 'vajrafutures';
        if (path.includes('dailyfutures')) return 'dailyfutures';
        if (path.includes('volumemismatchfutures')) return 'volumemismatchfutures';
        if (path.includes('pivot-breakout')) return 'pivot-breakout';
        if (path.includes('arbitrage')) return 'arbitrage';
        if (path.includes('carsetup') || path.includes('cargpt')) return 'cargpt';
        if (path.includes('admintwc')) return 'admin';
        if (path.includes('kavachIgnitionDiag')) return 'kavachIgnitionDiag';
        if (path.includes('rs-journey')) return 'rs-journey';
        if (path.includes('future_screener') || path.includes('future-screener')) return 'future_screener';
        if (path.includes('open-low-high') || path.includes('openlowhigh')) return 'open-low-high';
        if (path.includes('mtf-swing') || path.includes('mtfswing')) return 'mtf-swing';
        if (path.includes('camarilla-edge') || path.includes('camarillaedge')) return 'camarilla-edge';
        if (path.includes('kairos')) return 'kairos';
        if (path.toLowerCase().includes('activefutures')) return 'activefutures';
        if (path.toLowerCase().includes('lunchedge')) return 'lunchedge';
        if (path.includes('momentxlog')) return 'momentx';
        if (path.includes('mxback') || path.includes('mXback')) return 'momentx';
        if (path.includes('momentx')) return 'momentx';
        if (path.toLowerCase().includes('multilegoptions')) return 'multilegoptions';
        if (path.toLowerCase().includes('commdiv')) return 'commdiv';
        if (path.includes('havwap')) return 'havwap';
        if (path.includes('divtest')) return 'divtest';
        if (path.includes('analysis')) return 'analysis';
        if (path.includes('iron-condor')) return 'iron-condor';
        if (path.includes('dailyRSchecklist')) return 'dailyRSchecklist';
        if (path.includes('tarang')) return 'tarang';
        return 'desktop';
    }

    loadSiteFooterScript() {
        if (window.__tmSiteFooterBooted || window.__tmSiteFooterLoading) return;
        window.__tmSiteFooterLoading = true;
        const script = document.createElement('script');
        script.src = SITE_FOOTER_SCRIPT_PATH;
        script.onload = () => { window.__tmSiteFooterLoading = false; };
        script.onerror = () => {
            window.__tmSiteFooterLoading = false;
            console.warn('LeftMenu: failed to load site-footer.js');
        };
        document.head.appendChild(script);
    }

    async init() {
        this.loadSiteFooterScript();
        if (isAuthenticating) return;
        isAuthenticating = true;

        setTimeout(async () => {
            if (this.checkAuthentication()) {
                this.isAuthenticated = true;
                isAuthenticated = true;
                await this.loadMenu();
                // Prefer last-known server state from localStorage; never flash all-on.
                // Server GET remains source of truth when it succeeds.
                this.applyCachedMenuVisibility();
                this.applyAdminNavVisibility();
                await this.refreshUserProfileFromApi();
                this.applyAdminNavVisibility();
                await this.loadAndApplyMenuVisibility();
                this.enforceAdminOnlyPageAccess();
                this.trackCurrentPageVisit();
                this.injectMobileFooter();
                this.injectPanelSheetHandle();
                this.injectWebTopBar();
                // Stock Options mobile VIX (no web topbar ≤1024): still poll dials API.
                if (
                    document.body.classList.contains('stock-options-page') &&
                    !this._vixPollStarted
                ) {
                    this.startIndiaVixPoll();
                }
                this.setupCollapseToggle();
                this.setupMobileMenu();
                this.setupMobileFooterIndices();
                this.syncMobileTitle();
                this.loadUserData();
                this.setupNavigation();
                this.setActiveNavigation();
                this.syncMainContentMargin();
                await this.setupDisclaimer();
                await this.setupTelegramNotifyModal();
                this.setupLogoutToolbarButton();
                this.setupMenuVisibilityListener();
            } else {
                const currentPath = window.location.pathname;
                const isProtectedPage = currentPath.includes('desktop') || currentPath.includes('dashboard') || currentPath.includes('strategy') ||
                    currentPath.includes('broker') || currentPath.includes('algo') || currentPath.includes('scan') ||
                    currentPath.includes('reports') || currentPath.includes('settings') ||
                    currentPath.includes('carsetup') || currentPath.includes('cargpt') ||
                    currentPath.includes('arbitrage') || currentPath.includes('pivot-breakout') ||
                    currentPath.includes('intraoption') || currentPath.includes('smartfuture') ||
                    currentPath.includes('dailyfutures') ||
                    currentPath.includes('volumemismatchfutures') ||
                    currentPath.includes('mtf-swing') ||
                    currentPath.includes('open-low-high') ||
                    currentPath.includes('camarilla-edge') ||
                    currentPath.includes('kairos') ||
                    currentPath.toLowerCase().includes('lunchedge') ||
                    currentPath.includes('admintwc');
                if (!hasRedirected && isProtectedPage) {
                    hasRedirected = true;
                    window.location.replace('index.html');
                }
            }
            isAuthenticating = false;
        }, 100);
    }

    checkAuthentication() {
        if (isAuthenticated) return true;
        try {
            const token = localStorage.getItem('trademanthan_token');
            const userData = localStorage.getItem('trademanthan_user');
            if (!token || !userData) return false;
            // Strict session: must be backend JWT
            if (!token.includes('.')) {
                localStorage.removeItem('trademanthan_token');
                localStorage.removeItem('trademanthan_user');
                return false;
            }
            const user = JSON.parse(userData);
            if (!user.email || !user.name) return false;
            return true;
        } catch (e) {
            return false;
        }
    }

    async loadMenu() {
        const container = document.getElementById('left-menu-container');
        if (!container) return;

        try {
            const res = await fetch(MENU_HTML_PATH);
            const html = await res.text();
            container.innerHTML = html;
        } catch (e) {
            console.warn('LeftMenu: Could not fetch left-menu.html, using inline', e);
            container.innerHTML = this.getInlineMenuHTML();
        }

        this.setupThemeToggle();
        this.updateDateTime();
        setInterval(() => this.updateDateTime(), 1000);
    }

    /**
     * True if user is system admin (DB isAdmin column "Yes"; API exposes camelCase isAdmin).
     * Accepts case/whitespace variants and legacy is_admin key.
     */
    static isUserAdmin(user) {
        if (!user || typeof user !== 'object') return false;
        const raw = user.isAdmin != null ? user.isAdmin : user.is_admin;
        if (raw == null || raw === '') return false;
        return String(raw).trim().toLowerCase() === 'yes';
    }

    /** Merge /auth/me into localStorage so id / isAdmin / page_permitted stay current */
    async refreshUserProfileFromApi() {
        try {
            const token = localStorage.getItem('trademanthan_token');
            // Always try JWT-capable sessions. Legacy google_token_/demo_token_ will 401 — ignored.
            if (!token) return;
            const base = trademanthanApiBase();
            const paths = [base + '/api/auth/me', base + '/auth/me'];
            let me = null;
            for (const path of paths) {
                try {
                    const res = await fetch(path, {
                        headers: { Authorization: `Bearer ${token}` },
                        cache: 'no-store',
                    });
                    if (res.ok) {
                        me = await res.json();
                        break;
                    }
                } catch (err) {
                    console.warn('LeftMenu: auth/me try', path, err);
                }
            }
            if (!me) return;
            const prev = JSON.parse(localStorage.getItem('trademanthan_user') || '{}');
            const merged = { ...prev, ...me };
            localStorage.setItem('trademanthan_user', JSON.stringify(merged));
            this.applyAdminNavVisibility();
            this.loadUserData();
            try {
                window.dispatchEvent(new CustomEvent('tradentical:user-updated', { detail: { user: merged } }));
            } catch (e) { /* ignore */ }
        } catch (e) {
            console.warn('LeftMenu: refreshUserProfileFromApi', e);
        }
    }

    /** Show admin-only nav links (Settings, Admin) when user is admin (isAdmin Yes in DB). */
    applyAdminNavVisibility() {
        let user = {};
        try {
            user = JSON.parse(localStorage.getItem('trademanthan_user') || '{}');
        } catch (e) {}
        const show = LeftMenu.isUserAdmin(user);
        document.querySelectorAll('.nav-item.nav-item-admin[data-page]').forEach((el) => {
            if (el.classList.contains('nav-item-visibility-hidden')) {
                el.style.display = 'none';
                return;
            }
            el.style.display = show ? 'flex' : 'none';
        });
    }

    /** Apply admin enable/disable map; disabled items are removed from the visible sequence. */
    applyMenuVisibility(enabledMap) {
        const map = enabledMap && typeof enabledMap === 'object' ? enabledMap : {};
        document.querySelectorAll('.nav-list .nav-item[data-page]').forEach((el) => {
            const key = el.getAttribute('data-page');
            if (!key) return;
            const enabled = map[key] !== false;
            if (enabled) {
                el.classList.remove('nav-item-visibility-hidden', 'nav-item-menu-hidden');
                el.removeAttribute('aria-hidden');
                if (el.classList.contains('nav-item-admin')) {
                    // Admin-only visibility is handled separately.
                    return;
                }
                el.style.display = '';
            } else {
                el.classList.add('nav-item-visibility-hidden');
                el.classList.remove('nav-item-menu-hidden');
                el.setAttribute('aria-hidden', 'true');
                el.style.display = 'none';
            }
        });
        this.applyAdminNavVisibility();
    }

    /** Reorder .nav-list items to match the shared admin-defined sequence. */
    applyMenuOrder(order) {
        const list = document.querySelector('.nav-list');
        if (!list || !Array.isArray(order) || !order.length) return;
        const byKey = {};
        list.querySelectorAll('.nav-item[data-page]').forEach((el) => {
            const key = el.getAttribute('data-page');
            if (key) byKey[key] = el;
        });
        const originalKeys = Object.keys(byKey);
        order.forEach((key) => {
            if (byKey[key]) list.appendChild(byKey[key]);
        });
        // New items missing from a saved order stay after their authored predecessor
        // (Trading Chart remains immediately after Dashboard until admin reorders).
        originalKeys.forEach((key, idx) => {
            if (order.indexOf(key) !== -1) return;
            const el = byKey[key];
            if (!el) return;
            let inserted = false;
            for (let i = idx - 1; i >= 0; i--) {
                const prev = byKey[originalKeys[i]];
                if (prev && prev.parentNode === list) {
                    prev.after(el);
                    inserted = true;
                    break;
                }
            }
            if (!inserted) {
                const first = list.querySelector('.nav-item[data-page]');
                if (first) list.insertBefore(el, first);
                else list.appendChild(el);
            }
        });
    }

    applyCachedMenuVisibility() {
        try {
            const raw = localStorage.getItem(LEFT_MENU_VISIBILITY_STORAGE_KEY);
            if (!raw) return;
            const parsed = JSON.parse(raw);
            if (parsed && typeof parsed === 'object') {
                this.applyMenuVisibility(parsed);
            }
        } catch (e) { /* ignore */ }
        try {
            const rawOrder = localStorage.getItem(LEFT_MENU_ORDER_STORAGE_KEY);
            if (!rawOrder) return;
            const order = JSON.parse(rawOrder);
            if (Array.isArray(order) && order.length) this.applyMenuOrder(order);
        } catch (e) { /* ignore */ }
    }

    _cacheMenuConfig(enabled, order) {
        try {
            if (enabled && typeof enabled === 'object') {
                localStorage.setItem(LEFT_MENU_VISIBILITY_STORAGE_KEY, JSON.stringify(enabled));
            }
        } catch (e) { /* ignore */ }
        try {
            if (Array.isArray(order) && order.length) {
                localStorage.setItem(LEFT_MENU_ORDER_STORAGE_KEY, JSON.stringify(order));
            }
        } catch (e) { /* ignore */ }
    }

    async loadAndApplyMenuVisibility() {
        const token = localStorage.getItem('trademanthan_token') || '';
        if (!token || !token.includes('.')) {
            this.applyCachedMenuVisibility();
            return;
        }
        const b = trademanthanApiBase();
        const paths = [b + '/api/left-menu/visibility', b + '/left-menu/visibility'];
        for (const path of paths) {
            try {
                const res = await fetch(path, {
                    headers: { Authorization: `Bearer ${token}` },
                    cache: 'no-store',
                });
                if (!res.ok) continue;
                const data = await res.json();
                const enabled = data && data.enabled && typeof data.enabled === 'object'
                    ? data.enabled
                    : null;
                // Empty/missing enabled map: keep last-known cache (do not reset to all-on).
                if (!enabled || !Object.keys(enabled).length) {
                    this.applyCachedMenuVisibility();
                    return;
                }
                const order = Array.isArray(data.order) && data.order.length
                    ? data.order
                    : (Array.isArray(data.items)
                        ? data.items.map((it) => it && it.key).filter(Boolean)
                        : null);
                this._cacheMenuConfig(enabled, order);
                this.applyMenuOrder(order);
                this.applyMenuVisibility(enabled);
                return;
            } catch (err) {
                console.warn('LeftMenu: visibility try', path, err);
            }
        }
        // Transient API failure: keep last-known server state from cache.
        this.applyCachedMenuVisibility();
    }

    setupMenuVisibilityListener() {
        if (this._menuVisibilityListenerBound) return;
        this._menuVisibilityListenerBound = true;
        window.addEventListener('tradentical:left-menu-visibility', (ev) => {
            const detail = ev && ev.detail ? ev.detail : {};
            const enabled = detail.enabled;
            const order = detail.order;
            if (Array.isArray(order) && order.length) {
                this.applyMenuOrder(order);
                this._cacheMenuConfig(null, order);
            }
            if (enabled && typeof enabled === 'object') {
                this.applyMenuVisibility(enabled);
                this._cacheMenuConfig(enabled, null);
            }
        });
        window.addEventListener('storage', (ev) => {
            if (ev.key === LEFT_MENU_VISIBILITY_STORAGE_KEY && ev.newValue) {
                try {
                    const parsed = JSON.parse(ev.newValue);
                    if (parsed && typeof parsed === 'object') {
                        this.applyMenuVisibility(parsed);
                    }
                } catch (e) { /* ignore */ }
            }
            if (ev.key === LEFT_MENU_ORDER_STORAGE_KEY && ev.newValue) {
                try {
                    const order = JSON.parse(ev.newValue);
                    if (Array.isArray(order) && order.length) this.applyMenuOrder(order);
                } catch (e) { /* ignore */ }
            }
        });
    }

    /** Redirect non-admins away from admin-only pages (direct URL access). */
    enforceAdminOnlyPageAccess() {
        const adminOnly = new Set(['settings', 'admin', 'kavachIgnitionDiag', 'rs-journey', 'kavach-bt-checkpoint']);
        if (!adminOnly.has(this.currentPage)) return;
        let user = {};
        try {
            user = JSON.parse(localStorage.getItem('trademanthan_user') || '{}');
        } catch (e) {}
        if (!LeftMenu.isUserAdmin(user)) {
            window.location.replace('desktop.html');
        }
    }

    setupThemeToggle() {
        const theme = localStorage.getItem('tradentical_theme') || 'dark';
        this.updateThemeButtons(theme);

        document.querySelectorAll('.theme-btn').forEach(btn => {
            if (btn.dataset.tmThemeBound === '1') return;
            btn.dataset.tmThemeBound = '1';
            btn.addEventListener('click', () => {
                const t = btn.dataset.theme;
                localStorage.setItem('tradentical_theme', t);
                document.body.setAttribute('data-theme', t);
                this.updateThemeButtons(t);
            });
        });
    }

    updateThemeButtons(theme) {
        document.querySelectorAll('.theme-btn').forEach(btn => {
            btn.classList.toggle('active', btn.dataset.theme === theme);
        });
    }

    updateDateTime() {
        const el = document.getElementById('userDateTime');
        if (!el) return;
        const now = new Date();
        const options = { weekday: 'long', year: 'numeric', month: 'long', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' };
        el.textContent = now.toLocaleDateString('en-IN', options);
    }

    getInlineMenuHTML() {
        return `
<div class="left-menu-wrapper">
    <aside class="left-panel" id="leftPanel">
        <button class="panel-toggle" id="panelToggle" aria-label="Toggle menu">
            <i class="fas fa-angles-left" id="panelToggleIcon"></i>
        </button>
        <div class="panel-header">
            <a href="desktop.html" class="logo-link">
                <img src="tradewithcto-logo.png" alt="TradeWithCTO" class="panel-logo">
            </a>
        </div>
        <nav class="panel-nav">
            <div class="panel-nav-toolbar">
                <div class="theme-toggle" id="themeToggle">
                    <button type="button" class="theme-btn" data-theme="light" data-tooltip="Light Theme" title="Light Theme" aria-label="Light Theme"><i class="fas fa-sun"></i></button>
                    <button type="button" class="theme-btn active" data-theme="dark" data-tooltip="Dark Theme" title="Dark Theme" aria-label="Dark Theme"><i class="fas fa-moon"></i></button>
                </div>
                <button type="button" class="panel-nav-telegram-btn" id="leftMenuTelegramBtn" data-tooltip="Support" title="Support" aria-label="Support">
                    <i class="fab fa-telegram" aria-hidden="true"></i>
                </button>
                <button type="button" class="panel-nav-logout-btn" id="leftMenuLogoutBtn" data-tooltip="Logout" title="Logout" aria-label="Logout">
                    <i class="fas fa-sign-out-alt" aria-hidden="true"></i>
                </button>
            </div>
            <ul class="nav-list">
                <li class="nav-item" data-page="desktop.html">
                    <a class="nav-item-link" href="desktop.html"><i class="fas fa-chart-line"></i>
                    <span>Dashboard</span></a>
                </li>
                <li class="nav-item" data-page="gochart">
                    <a class="nav-item-link" href="/gochart/" target="_blank" rel="noopener"><i class="fas fa-chart-line" style="color:#22d3ee;"></i>
                    <span>Trading Chart</span></a>
                </li>
                <li class="nav-item" data-page="intraoption.html">
                    <a class="nav-item-link" href="intraoption.html"><img src="icons/intraday-option.png?v=1" alt="" class="nav-item-icon-img" width="33" height="33" />
                    <span>Intraday Option</span></a>
                </li>
                <li class="nav-item" data-page="stockOptions.html">
                    <a class="nav-item-link" href="stockOptions.html"><i class="fas fa-chart-line" style="color:#38bdf8;"></i>
                    <span>Stock Options</span></a>
                </li>
                <li class="nav-item" data-page="multiLegOptions.html">
                    <a class="nav-item-link" href="multiLegOptions.html"><i class="fas fa-sitemap" style="color:#c4b5fd;"></i>
                    <span>Multi-Leg Options</span></a>
                </li>
                <li class="nav-item" data-page="commDiv.html">
                    <a class="nav-item-link" href="commDiv.html"><i class="fas fa-oil-can" style="color:#fbbf24;"></i>
                    <span>Commodities Div</span></a>
                </li>
                <li class="nav-item" data-page="dailyfutures.html">
                    <a class="nav-item-link" href="dailyfutures.html"><i class="fas fa-calendar-day"></i>
                    <span>Premium Futures</span></a>
                </li>
                <li class="nav-item" data-page="volumemismatchfutures.html">
                    <a class="nav-item-link" href="volumemismatchfutures.html"><i class="fas fa-chart-bar" style="color:#7c3aed;"></i>
                    <span>Volume Mismatch Futures</span></a>
                </li>
                <li class="nav-item" data-page="iron-condor.html">
                    <a class="nav-item-link" href="iron-condor.html"><i class="fas fa-layer-group"></i>
                    <span>Iron Condor</span></a>
                </li>
                <li class="nav-item" data-page="dailyRSchecklist.html">
                    <a class="nav-item-link" href="https://www.tradewithcto.com/dailyRSchecklist.html"><i class="fas fa-clipboard-check" style="color:#f59e0b;"></i>
                    <span>TWCTO Kavach</span></a>
                </li>
                <li class="nav-item nav-item-admin" data-page="tarang.html" style="display: none;" title="Administrator only through Phase 2">
                    <a class="nav-item-link" href="tarang.html"><i class="fas fa-wave-square" style="color:#3dba7a;"></i>
                    <span>Kosmic Tarang</span></a>
                </li>
                <li class="nav-item" data-page="pivot-breakout.html">
                    <a class="nav-item-link" href="pivot-breakout.html"><i class="fas fa-bullseye"></i>
                    <span>Pivot Breakout</span></a>
                </li>
                <li class="nav-item" data-page="arbitrage.html">
                    <a class="nav-item-link" href="arbitrage.html"><i class="fas fa-shuffle"></i>
                    <span>Arbitrage Selection</span></a>
                </li>
                <li class="nav-item" data-page="cargpt.html">
                    <a class="nav-item-link" href="cargpt.html"><i class="fas fa-chart-area"></i>
                    <span>Composite Avg</span></a>
                </li>
                <li class="nav-item" data-page="broker.html">
                    <a class="nav-item-link" href="broker.html"><i class="fas fa-university"></i>
                    <span>Broker Management</span></a>
                </li>
                <li class="nav-item" data-page="strategy.html">
                    <a class="nav-item-link" href="strategy.html"><i class="fas fa-robot"></i>
                    <span>Strategy Management</span></a>
                </li>
                <li class="nav-item" data-page="reports.html">
                    <a class="nav-item-link" href="reports.html"><i class="fas fa-chart-bar"></i>
                    <span>Reports</span></a>
                </li>
                <li class="nav-item" data-page="tradelog.html">
                    <a class="nav-item-link" href="tradelog.html"><i class="fas fa-book"></i>
                    <span>Trade Log</span></a>
                </li>
                <li class="nav-item" data-page="future_screener.html">
                    <a class="nav-item-link" href="future_screener.html"><i class="fas fa-filter"></i>
                    <span>Future Screener</span></a>
                </li>
                <li class="nav-item" data-page="momentx.html">
                    <a class="nav-item-link" href="momentx.html"><i class="fas fa-bolt" style="color:#3dba7a;"></i>
                    <span>MomentX</span></a>
                </li>
                <li class="nav-item" data-page="open-low-high.html">
                    <a class="nav-item-link" href="open-low-high.html"><i class="fas fa-crosshairs" style="color:#3dba7a;"></i>
                    <span>Open Low High</span></a>
                </li>
                <li class="nav-item" data-page="mtf-swing.html">
                    <a class="nav-item-link" href="mtf-swing.html"><i class="fas fa-layer-group" style="color:#7dd3fc;"></i>
                    <span>MTF Swing</span></a>
                </li>
                <li class="nav-item" data-page="bowarrow.html">
                    <a class="nav-item-link" href="bowarrow.html"><i class="fas fa-bullseye" style="color:#f59e0b;"></i>
                    <span>BowArrow</span></a>
                </li>
                <li class="nav-item" data-page="camarilla-edge.html">
                    <a class="nav-item-link" href="camarilla-edge.html"><i class="fas fa-compass" style="color:#38bdf8;"></i>
                    <span>TWCTO Camarilla Edge</span></a>
                </li>
                <li class="nav-item" data-page="kairos.html">
                    <a class="nav-item-link" href="kairos.html"><i class="fas fa-hourglass-half" style="color:#3dba7a;"></i>
                    <span>TWCTO Kairos</span></a>
                </li>
                <li class="nav-item" data-page="activeFutures.html">
                    <a class="nav-item-link" href="activeFutures.html"><i class="fas fa-arrow-trend-up" style="color:#3dba7a;"></i>
                    <span>TWCTO Dynamis</span></a>
                </li>
                <li class="nav-item" data-page="LunchEdge.html">
                    <a class="nav-item-link" href="LunchEdge.html"><i class="fas fa-utensils" style="color:#f59e0b;"></i>
                    <span>LunchEdge</span></a>
                </li>
                <li class="nav-item" data-page="havwap.html">
                    <a class="nav-item-link" href="havwap.html"><i class="fas fa-chart-area" style="color:#34d399;"></i>
                    <span>HA-VWAP Backtest</span></a>
                </li>
                <li class="nav-item" data-page="analysis.html">
                    <a class="nav-item-link" href="analysis.html"><i class="fas fa-table" style="color:#60a5fa;"></i>
                    <span>Analysis</span></a>
                </li>
                <li class="nav-item nav-item-admin" data-page="settings.html" style="display: none;" title="Administrator only">
                    <a class="nav-item-link" href="settings.html"><i class="fas fa-cog"></i>
                    <span>Settings</span></a>
                </li>
                <li class="nav-item nav-item-admin" data-page="admintwc.html" style="display: none;" title="Administrator only">
                    <a class="nav-item-link" href="admintwc.html"><i class="fas fa-user-shield"></i>
                    <span>Admin</span></a>
                </li>
                <li class="nav-item nav-item-admin" data-page="rs-journey.html" style="display: none;" title="Administrator only">
                    <a class="nav-item-link" href="rs-journey.html"><i class="fas fa-route"></i>
                    <span>RS Journey</span></a>
                </li>
            </ul>
        </nav>
        <div class="panel-footer">
            <div class="user-info">
                <img src="https://via.placeholder.com/40" alt="User" class="user-avatar" id="userAvatar">
                <div class="user-details">
                    <span class="user-name" id="userName">User</span>
                    <span class="user-meta" id="userMetaLine" hidden></span>
                    <span class="user-datetime" id="userDateTime">--</span>
                </div>
            </div>
            <div class="panel-footer-links">
                <a href="#" class="disclaimer-link">Disclaimer</a>
            </div>
        </div>
    </aside>
</div>
<!-- Mobile Hamburger -->
<button class="mobile-menu-toggle" id="leftMenuMobileToggle" aria-label="Open menu">
    <i class="fas fa-bars"></i>
</button>
<div class="mobile-menu-overlay" id="mobileMenuOverlay"></div>`;
    }

    async setupDisclaimer() {
        await this.loadDisclaimerScript();
        if (!window.TradenticalDisclaimer) return;
        window.TradenticalDisclaimer.bindLinks();

        const isDashboard = this.currentPage === 'dashboard';
        const sessionAccepted = window.TradenticalDisclaimer.isSessionAccepted
            ? window.TradenticalDisclaimer.isSessionAccepted()
            : false;
        if (isDashboard && !sessionAccepted) {
            // Enforce acknowledgement once per browser session on dashboard.
            window.TradenticalDisclaimer.open(true);
        }
    }

    loadDisclaimerScript() {
        if (window.TradenticalDisclaimer) return Promise.resolve();
        if (window.__tmDisclaimerLoading) return window.__tmDisclaimerLoading;

        window.__tmDisclaimerLoading = new Promise((resolve, reject) => {
            const script = document.createElement('script');
            script.src = DISCLAIMER_SCRIPT_PATH;
            script.onload = () => resolve();
            script.onerror = () => reject(new Error('Failed to load disclaimer.js'));
            document.head.appendChild(script);
        });

        return window.__tmDisclaimerLoading.catch((error) => {
            console.warn(error);
        });
    }

    loadNotifyTradeChannelScript() {
        if (typeof window.notifyTelegramUserMessage === 'function') return Promise.resolve();
        if (window.__tmNotifyScriptLoading) return window.__tmNotifyScriptLoading;
        window.__tmNotifyScriptLoading = new Promise((resolve, reject) => {
            const script = document.createElement('script');
            script.src = NOTIFY_TRADE_CHANNEL_SCRIPT;
            script.onload = () => resolve();
            script.onerror = () => reject(new Error('Failed to load notify-trade-channel.js'));
            document.head.appendChild(script);
        });
        return window.__tmNotifyScriptLoading.catch((e) => {
            console.warn('LeftMenu:', e);
        });
    }

    injectTelegramNotifyModal() {
        if (document.getElementById('tmTelegramNotifyModal')) return;
        const wrap = document.createElement('div');
        wrap.innerHTML = `
<div id="tmTelegramNotifyModal" class="tm-telegram-modal" role="dialog" aria-modal="true" aria-labelledby="tmTelegramNotifyTitle">
    <div class="tm-telegram-modal__backdrop" aria-hidden="true"></div>
    <div class="tm-telegram-modal__box">
        <h2 id="tmTelegramNotifyTitle" class="tm-telegram-modal__title">Message TradeWithCTO</h2>
        <p class="tm-telegram-modal__hint">Your text is sent to the Telegram channel <strong>@TradeWithCTO</strong>, with your account name appended.</p>
        <label class="tm-telegram-modal__label" for="tmTelegramNotifyText">Message</label>
        <textarea id="tmTelegramNotifyText" class="tm-telegram-modal__textarea" rows="5" maxlength="2000" placeholder="Type your message…"></textarea>
        <div class="tm-telegram-modal__actions">
            <button type="button" class="tm-telegram-modal__btn tm-telegram-modal__btn--primary" id="tmTelegramNotifySend">Notify</button>
            <button type="button" class="tm-telegram-modal__btn tm-telegram-modal__btn--secondary" id="tmTelegramNotifyClose">Close</button>
        </div>
        <p id="tmTelegramNotifyStatus" class="tm-telegram-modal__status" role="status"></p>
    </div>
</div>`;
        document.body.appendChild(wrap.firstElementChild);
    }

    async setupTelegramNotifyModal() {
        try {
            await this.loadNotifyTradeChannelScript();
        } catch (e) {
            console.warn('LeftMenu: notify script', e);
        }
        this.injectTelegramNotifyModal();
        const supportBtns = document.querySelectorAll('.panel-nav-telegram-btn');
        const modal = document.getElementById('tmTelegramNotifyModal');
        const closeBtn = document.getElementById('tmTelegramNotifyClose');
        const notifyBtn = document.getElementById('tmTelegramNotifySend');
        const textarea = document.getElementById('tmTelegramNotifyText');
        const statusEl = document.getElementById('tmTelegramNotifyStatus');
        if (!supportBtns.length || !modal) return;

        const close = () => {
            modal.classList.remove('show');
            document.body.style.overflow = '';
        };

        const open = () => {
            if (statusEl) statusEl.textContent = '';
            if (textarea) textarea.value = '';
            modal.classList.add('show');
            document.body.style.overflow = 'hidden';
            setTimeout(() => textarea?.focus(), 50);
        };

        supportBtns.forEach((btn) => {
            if (btn.dataset.tmSupportBound === '1') return;
            btn.dataset.tmSupportBound = '1';
            btn.addEventListener('click', (e) => {
                e.preventDefault();
                open();
            });
        });

        closeBtn?.addEventListener('click', close);
        modal.addEventListener('click', (e) => {
            if (e.target === modal) close();
        });

        notifyBtn?.addEventListener('click', async () => {
            const msg = (textarea?.value || '').trim();
            if (!msg) {
                if (statusEl) statusEl.textContent = 'Please enter a message.';
                return;
            }
            if (typeof window.notifyTelegramUserMessage !== 'function') {
                if (statusEl) statusEl.textContent = 'Notify unavailable. Refresh the page.';
                return;
            }
            if (statusEl) statusEl.textContent = 'Sending...';
            try {
                await window.notifyTelegramUserMessage(msg);
                if (statusEl) statusEl.textContent = 'Sent. Thank you.';
            } catch (err) {
                if (statusEl) statusEl.textContent = err.message || 'Failed to send.';
            }
        });

        document.addEventListener('keydown', (ev) => {
            if (ev.key !== 'Escape') return;
            if (modal.classList.contains('show')) close();
        });
    }

    setupLogoutToolbarButton() {
        document.querySelectorAll('.panel-nav-logout-btn').forEach((btn) => {
            if (btn.dataset.tmLogoutBound === '1') return;
            btn.dataset.tmLogoutBound = '1';
            btn.addEventListener('click', (e) => {
                e.preventDefault();
                LeftMenu.logout();
            });
        });
    }

    setupCollapseToggle() {
        const panel = document.getElementById('leftPanel');
        const toggle = document.getElementById('panelToggle');
        const toggleIcon = document.getElementById('panelToggleIcon');
        const mainContent = this.getMainContent();

        if (!panel || !toggle) return;

        if (this.collapsed) {
            panel.classList.add('collapsed');
            if (mainContent) mainContent.classList.add('menu-collapsed');
            if (toggleIcon) {
                toggleIcon.className = 'fas fa-angles-right';
            }
        } else if (toggleIcon) {
            toggleIcon.className = 'fas fa-angles-left';
        }

        toggle.addEventListener('click', () => {
            this.collapsed = !this.collapsed;
            localStorage.setItem('leftMenuCollapsed', this.collapsed);
            panel.classList.toggle('collapsed', this.collapsed);
            if (mainContent) mainContent.classList.toggle('menu-collapsed', this.collapsed);
            if (toggleIcon) toggleIcon.className = this.collapsed ? 'fas fa-angles-right' : 'fas fa-angles-left';
        });
    }

    getMainContent() {
        const container = document.getElementById('left-menu-container');
        if (!container) return null;
        const sibling = container.nextElementSibling;
        if (sibling && (sibling.classList.contains('right-panel') || sibling.classList.contains('main-content-area') || sibling.tagName === 'MAIN')) {
            sibling.classList.add('main-content-area');
            return sibling;
        }
        return document.querySelector('.right-panel') || document.querySelector('.main-content-area') || document.querySelector('main');
    }

    syncMainContentMargin() {
        const mainContent = this.getMainContent();
        if (mainContent && this.collapsed) {
            mainContent.classList.add('menu-collapsed');
        }
    }

    setupMobileMenu() {
        const panel = document.getElementById('leftPanel');
        const overlay = document.getElementById('mobileMenuOverlay');
        const toggles = [
            document.getElementById('mobileMenuToggle'),
            document.getElementById('leftMenuMobileToggle'),
            document.getElementById('tmFooterNavToggle'),
            document.getElementById('tmWebHamburger'),
        ].filter(Boolean);

        if (!panel) return;

        const footerBtn = document.getElementById('tmFooterNavToggle');
        const webBtn = document.getElementById('tmWebHamburger');

        const setExpanded = (open) => {
            if (footerBtn) footerBtn.setAttribute('aria-expanded', open ? 'true' : 'false');
            if (webBtn) webBtn.setAttribute('aria-expanded', open ? 'true' : 'false');
        };

        const open = () => {
            panel.classList.add('mobile-open');
            panel.classList.add('desktop-open');
            if (overlay) overlay.classList.add('visible');
            document.body.classList.add('left-menu-mobile-open');
            setExpanded(true);
        };
        const close = () => {
            panel.classList.remove('mobile-open');
            panel.classList.remove('desktop-open');
            if (overlay) overlay.classList.remove('visible');
            document.body.classList.remove('left-menu-mobile-open');
            setExpanded(false);
        };

        this.closeMobileNav = close;
        window.closeMobileNavSheet = close;

        toggles.forEach((toggle) => {
            toggle.addEventListener('click', () => (panel.classList.contains('mobile-open') ? close() : open()));
        });
        if (overlay) overlay.addEventListener('click', close);

        document.querySelectorAll('.nav-item').forEach((item) => {
            item.addEventListener('click', () => setTimeout(close, 150));
        });

        document.addEventListener('keydown', (ev) => {
            if (ev.key === 'Escape' && panel.classList.contains('mobile-open')) close();
        });
    }

    injectWebTopBar() {
        if (!document.body.classList.contains('left-menu-web-hamburger')) return;
        if (document.getElementById('tmWebTopbar')) return;

        const home = 'desktop.html';
        const html = `
<header id="tmWebTopbar" class="tm-web-topbar" role="banner">
    <button type="button" id="tmWebHamburger" class="tm-web-hamburger" aria-label="Open navigation menu" aria-expanded="false" aria-controls="leftPanel">
        <i class="fas fa-bars" aria-hidden="true"></i>
    </button>
    <a class="tm-web-topbar-brand-wrap" href="${home}">
        <img src="tradewithcto-logo.png" alt="TradeWithCTO" class="tm-web-topbar-logo">
        <span class="tm-web-topbar-brand">TradeWithCTO</span>
    </a>
    <div class="tm-web-topbar-right">
        <div class="tm-topbar-vix" id="tmTopbarVix" aria-live="polite" title="India VIX">
            <span class="tm-topbar-vix-label">India Vix:</span>
            <span class="tm-topbar-vix-value" id="tmTopbarVixValue">—</span>
        </div>
        <div class="tm-web-topbar-actions" role="group" aria-label="Theme and account">
            <div class="theme-toggle" id="tmTopbarThemeToggle">
                <button type="button" class="theme-btn" data-theme="light" data-tooltip="Light Theme" title="Light Theme" aria-label="Light Theme"><i class="fas fa-sun"></i></button>
                <button type="button" class="theme-btn active" data-theme="dark" data-tooltip="Dark Theme" title="Dark Theme" aria-label="Dark Theme"><i class="fas fa-moon"></i></button>
            </div>
            <button type="button" class="panel-nav-telegram-btn" id="tmTopbarTelegramBtn" data-tooltip="Support" title="Support" aria-label="Support">
                <i class="fab fa-telegram" aria-hidden="true"></i>
            </button>
            <button type="button" class="panel-nav-logout-btn" id="tmTopbarLogoutBtn" data-tooltip="Logout" title="Logout" aria-label="Logout">
                <i class="fas fa-sign-out-alt" aria-hidden="true"></i>
            </button>
        </div>
    </div>
</header>`;
        document.body.insertAdjacentHTML('afterbegin', html);
        this.setupThemeToggle();
        this.startIndiaVixPoll();
    }

    applyIndiaVixDisplay(vix) {
        const webEl = document.getElementById('tmTopbarVixValue');
        const mobileEls = [
            document.getElementById('soMobileVixValue'),
            document.getElementById('soPageVixValue'),
        ];
        const warnEl = document.getElementById('soVixWarn');
        const paint = (el, decimals) => {
            if (!el) return;
            el.classList.remove('tm-vix-green', 'tm-vix-red', 'tm-vix-blink', 'so-vix-green', 'so-vix-red', 'so-vix-blink');
            if (vix == null || !Number.isFinite(vix)) {
                el.textContent = '—';
                return;
            }
            el.textContent = vix.toFixed(decimals);
            if (vix < 20.01) {
                el.classList.add('tm-vix-green', 'so-vix-green');
            } else {
                el.classList.add('tm-vix-red', 'so-vix-red');
                if (vix > 23) el.classList.add('tm-vix-blink', 'so-vix-blink');
            }
        };
        paint(webEl, 2);
        mobileEls.forEach((el) => paint(el, 1));
        if (warnEl) warnEl.hidden = !(vix != null && Number.isFinite(vix) && vix > 22.7);
    }

    async loadIndiaVix() {
        try {
            const url = '/scan/market-sentiment-dials?basis=today&_=' + Date.now();
            const res = await fetch(url, { cache: 'no-store', credentials: 'same-origin' });
            const data = await res.json();
            let vix = null;
            if (data && data.success && Array.isArray(data.indices)) {
                const row = data.indices.find((r) => String(r.id || '').toLowerCase() === 'indiavix');
                if (row) {
                    const raw = row.vix_value != null ? row.vix_value : row.last;
                    const n = Number(raw);
                    if (Number.isFinite(n)) vix = n;
                }
            }
            this.applyIndiaVixDisplay(vix);
        } catch (e) {
            console.warn('LeftMenu india vix:', e);
            this.applyIndiaVixDisplay(null);
        }
    }

    startIndiaVixPoll() {
        if (this._vixPollStarted) return;
        this._vixPollStarted = true;
        const pollMs = 5 * 60 * 1000;
        this.loadIndiaVix();
        setInterval(() => this.loadIndiaVix(), pollMs);
        document.addEventListener('visibilitychange', () => {
            if (document.visibilityState === 'visible') this.loadIndiaVix();
        });
    }

    injectMobileFooter() {
        if (document.getElementById('tmMobileFooter')) return;

        const liveBadge =
            this.currentPage === 'intraoption'
                ? '<span id="mobileLiveBadge" class="mobile-live-badge" aria-hidden="true">L</span>'
                : '';

        const html = `
<div id="tmMobileFooter" class="tm-mobile-footer" role="navigation" aria-label="Indices and app menu">
    <div class="tm-footer-index tm-footer-index-left" id="tmFooterNiftyWrap" role="button" tabindex="0">
        <div class="footer-index-row">
            <span class="footer-index-name">NIFTY50</span>
            <span class="footer-index-arrow" id="footer-nifty-arrow">↑</span>
        </div>
        <div class="footer-index-price" id="footer-nifty-price">...</div>
    </div>
    <div class="tm-footer-center">
        ${liveBadge}
        <button type="button" id="tmFooterNavToggle" class="tm-footer-nav-btn" aria-label="Open navigation menu" aria-expanded="false">
            <i class="fas fa-bars"></i>
        </button>
    </div>
    <div class="tm-footer-index tm-footer-index-right" id="tmFooterBankWrap" role="button" tabindex="0">
        <div class="footer-index-row">
            <span class="footer-index-name">BANKNIFTY</span>
            <span class="footer-index-arrow" id="footer-banknifty-arrow">↑</span>
        </div>
        <div class="footer-index-price" id="footer-banknifty-price">...</div>
    </div>
</div>`;

        document.body.insertAdjacentHTML('beforeend', html);
        document.body.classList.add('left-menu-footer-mode');

        const refresh = () => {
            if (typeof window.loadIndexPrices === 'function') {
                window.loadIndexPrices();
            } else {
                this.refreshMobileFooterIndices();
            }
        };

        document.getElementById('tmFooterNiftyWrap')?.addEventListener('click', refresh);
        document.getElementById('tmFooterBankWrap')?.addEventListener('click', refresh);
        document.getElementById('tmFooterNiftyWrap')?.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' || e.key === ' ') {
                e.preventDefault();
                refresh();
            }
        });
        document.getElementById('tmFooterBankWrap')?.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' || e.key === ' ') {
                e.preventDefault();
                refresh();
            }
        });
    }

    injectPanelSheetHandle() {
        const panel = document.getElementById('leftPanel');
        if (!panel || panel.querySelector('.left-panel-sheet-handle')) return;
        const handle = document.createElement('div');
        handle.className = 'left-panel-sheet-handle';
        handle.setAttribute('aria-hidden', 'true');
        handle.innerHTML = '<div class="left-panel-sheet-handle-bar"></div>';
        handle.addEventListener('click', () => {
            if (window.innerWidth <= 1024 && typeof this.closeMobileNav === 'function') {
                this.closeMobileNav();
            }
        });
        panel.insertBefore(handle, panel.firstChild);
    }

    setupMobileFooterIndices() {
        const run = () => {
            if (typeof window.loadIndexPrices === 'function') {
                window.loadIndexPrices();
            } else {
                this.refreshMobileFooterIndices();
            }
        };
        run();
        setInterval(run, 60000);
    }

    refreshMobileFooterIndices() {
        const API_BASE =
            window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1'
                ? 'http://localhost:8000'
                : window.location.origin;

        const formatPrice = (price) => {
            if (price === null || price === undefined || Number.isNaN(Number(price))) return '--';
            return Number(price).toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
        };

        fetch(`${API_BASE}/scan/index-prices`, {
            method: 'GET',
            headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-cache' },
        })
            .then((r) => r.json())
            .then((result) => {
                if (result.status === 'success' && result.data) {
                    this.updateFooterIndicesFromData(result.data, formatPrice);
                }
            })
            .catch(() => {});
    }

    updateFooterIndicesFromData(data, formatPrice) {
        const footerNiftyPrice = document.getElementById('footer-nifty-price');
        const footerNiftyArrow = document.getElementById('footer-nifty-arrow');
        const footerBankPrice = document.getElementById('footer-banknifty-price');
        const footerBankArrow = document.getElementById('footer-banknifty-arrow');

        if (footerNiftyPrice && footerNiftyArrow && data.nifty) {
            const price = data.market_status === 'closed' ? data.nifty.close_price : data.nifty.ltp;
            footerNiftyPrice.textContent = '₹' + formatPrice(price);
            footerNiftyArrow.className = 'footer-index-arrow';
            if (data.nifty.trend === 'bullish') {
                footerNiftyArrow.textContent = '↑';
                footerNiftyArrow.classList.add('bullish');
            } else if (data.nifty.trend === 'bearish') {
                footerNiftyArrow.textContent = '↓';
                footerNiftyArrow.classList.add('bearish');
            } else {
                footerNiftyArrow.textContent = '→';
                footerNiftyArrow.classList.add('neutral');
            }
        }

        if (footerBankPrice && footerBankArrow && data.banknifty) {
            const price = data.market_status === 'closed' ? data.banknifty.close_price : data.banknifty.ltp;
            footerBankPrice.textContent = '₹' + formatPrice(price);
            footerBankArrow.className = 'footer-index-arrow';
            if (data.banknifty.trend === 'bullish') {
                footerBankArrow.textContent = '↑';
                footerBankArrow.classList.add('bullish');
            } else if (data.banknifty.trend === 'bearish') {
                footerBankArrow.textContent = '↓';
                footerBankArrow.classList.add('bearish');
            } else {
                footerBankArrow.textContent = '→';
                footerBankArrow.classList.add('neutral');
            }
        }
    }

    syncMobileTitle() {
        const mobileTitle = document.querySelector('.mobile-title');
        if (!mobileTitle) return;

        const pageTitles = {
            dashboard: 'Dashboard',
            intraoption: 'Intraday Stock Options Algo',
            stockoptions: 'Stock Options',
            multilegoptions: 'Multi-Leg Options',
            smartfuture: 'Smart Futures',
            dailyfutures: 'Premium Futures',
            volumemismatchfutures: 'Volume Mismatch Futures',
            'pivot-breakout': 'Pivot Breakout',
            arbitrage: 'Arbitrage Selection',
            cargpt: 'Composite Average Reversal',
            broker: 'Broker Management',
            strategy: 'Strategy Management',
            reports: 'Trading Reports',
            tradelog: 'Trade Log',
            'kavach-bt-checkpoint': 'Kavach BT Checkpoint',
            future_screener: 'Future Screener',
            momentx: 'MomentX',
            'open-low-high': 'Open Low High',
            'mtf-swing': 'MTF Swing',
            'camarilla-edge': 'TWCTO Camarilla Edge',
            kairos: 'TWCTO KAIROS',
            activefutures: 'TWCTO Dynamis',
            lunchedge: 'LunchEdge',
            commdiv: 'Commodities Div',
            dailyRSchecklist: 'TWCTO Kavach',
            settings: 'Settings',
            algo: 'Algo Trading',
            admin: 'Admin',
        };

        const title = pageTitles[this.currentPage] || 'Tradentical';
        // Preserve inline widgets (e.g. Stock Options India VIX) inside .mobile-title
        const keep = mobileTitle.querySelector('#soMobileVix, .so-inline-vix');
        if (keep) {
            mobileTitle.replaceChildren(document.createTextNode(title + ' '), keep);
        } else {
            mobileTitle.textContent = title;
        }
    }

    loadUserData() {
        const userData = localStorage.getItem('trademanthan_user');
        if (!userData) return;
        try {
            const user = JSON.parse(userData);
            const el = document.getElementById('userName');
            const avatar = document.getElementById('userAvatar');
            const meta = document.getElementById('userMetaLine');
            if (el) el.textContent = user.name || user.full_name || 'User';
            if (avatar && user.picture) avatar.src = user.picture;

            let uid = user.id ?? user.user_id;
            if (uid == null || uid === '') {
                try {
                    const token = localStorage.getItem('trademanthan_token');
                    if (token && token.includes('.')) {
                        const parts = String(token).split('.');
                        if (parts.length === 3) {
                            let b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
                            while (b64.length % 4) b64 += '=';
                            const payload = JSON.parse(atob(b64));
                            if (payload && payload.sub != null) uid = payload.sub;
                        }
                    }
                } catch (e) { /* ignore */ }
            }
            if (meta) {
                const parts = [];
                if (uid != null && uid !== '') parts.push(`User ID: ${uid}`);
                if (LeftMenu.isUserAdmin(user)) parts.push('Admin');
                meta.textContent = parts.join(' · ');
                meta.hidden = parts.length === 0;
            }
        } catch (e) {}
    }

    setupNavigation() {
        document.querySelectorAll('.nav-item[data-page]').forEach(item => {
            const page = item.dataset.page;
            if (!page) return;

            // Ensure a real href so links work even if JS handlers fail / overlay races
            let link = item.querySelector('a.nav-item-link');
            if (!link) {
                link = document.createElement('a');
                link.className = 'nav-item-link';
                link.href = page;
                while (item.firstChild) link.appendChild(item.firstChild);
                item.appendChild(link);
            } else {
                const existing = (link.getAttribute('href') || '').trim();
                // Keep authored absolute URLs (e.g. TWCTO Kavach → tradewithcto.com)
                // and root-relative URLs (e.g. Trading Chart → /gochart/).
                if (!/^https?:\/\//i.test(existing) && existing.charAt(0) !== '/' && existing !== page) {
                    link.setAttribute('href', page);
                }
            }

            item.addEventListener('click', (e) => {
                // Allow modified clicks (new tab) via native anchor
                if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button === 1) return;
                const href = (link.getAttribute('href') || page).trim();
                const openInNewTab = (link.getAttribute('target') || '') === '_blank';
                try {
                    this.trackPageVisit(page, document.title);
                } catch (_) { /* ignore */ }
                // Authored target=_blank links (Trading Chart) must always open a new tab,
                // even though other menu items use in-app navigation.
                if (openInNewTab) {
                    e.preventDefault();
                    window.open(href, '_blank', 'noopener');
                    return;
                }
                e.preventDefault();
                window.location.assign(href);
            });
        });
        document.querySelectorAll('.nav-item[data-action="logout"]').forEach(item => {
            item.addEventListener('click', () => LeftMenu.logout());
        });
    }

    setActiveNavigation() {
        const targetPage = this.getTargetPageForSection();
        document.querySelectorAll('.nav-item[data-page]').forEach(item => {
            item.classList.toggle('active', item.dataset.page === targetPage);
        });
    }

    getTargetPageForSection() {
        switch (this.currentPage) {
            case 'desktop': return 'desktop.html';
            case 'dashboard': return 'desktop.html';
            case 'gochart': return 'gochart';
            case 'cargpt': return 'cargpt.html';
            case 'broker': return 'broker.html';
            case 'strategy': return 'strategy.html';
            case 'reports': return 'reports.html';
            case 'tradelog': return 'tradelog.html';
            case 'kavach-bt-checkpoint': return 'kavach-bt-checkpoint.html';
            case 'intraoption': return 'intraoption.html';
            case 'stockoptions': return 'stockOptions.html';
            case 'smartfuture': return 'smartfuture.html';
            case 'vajrafutures': return 'vajrafutures.html';
            case 'dailyfutures': return 'dailyfutures.html';
            case 'volumemismatchfutures': return 'volumemismatchfutures.html';
            case 'pivot-breakout': return 'pivot-breakout.html';
            case 'arbitrage': return 'arbitrage.html';
            case 'settings': return 'settings.html';
            case 'admin': return 'admintwc.html';
            case 'future_screener': return 'future_screener.html';
            case 'momentx': return 'momentx.html';
            case 'open-low-high': return 'open-low-high.html';
            case 'mtf-swing': return 'mtf-swing.html';
            case 'bowarrow': return 'bowarrow.html';
            case 'camarilla-edge': return 'camarilla-edge.html';
            case 'kairos': return 'kairos.html';
            case 'activefutures': return 'activeFutures.html';
            case 'lunchedge': return 'LunchEdge.html';
            case 'commdiv': return 'commDiv.html';
            case 'multilegoptions': return 'multiLegOptions.html';
            case 'havwap': return 'havwap.html';
            case 'divtest': return 'divtest.html';
            case 'iron-condor': return 'iron-condor.html';
            case 'dailyRSchecklist': return 'dailyRSchecklist.html';
            case 'tarang': return 'tarang.html';
            case 'analysis': return 'analysis.html';
            case 'kavachIgnitionDiag': return 'kavachIgnitionDiag.html';
            case 'rs-journey': return 'rs-journey.html';
            default: return 'desktop.html';
        }
    }

    static logout() {
        localStorage.removeItem('trademanthan_user');
        localStorage.removeItem('trademanthan_token');
        try {
            fetch('/gochart/api/session', { method: 'DELETE', credentials: 'include', keepalive: true });
        } catch (e) {}
        window.location.href = 'index.html';
    }

    trackCurrentPageVisit() {
        const current = window.location.pathname.split('/').pop() || 'desktop.html';
        this.trackPageVisit(current, document.title);
    }

    async trackPageVisit(page, title) {
        try {
            const token = localStorage.getItem('trademanthan_token');
            if (!token || !token.includes('.')) return;
            const normalized = String(page || '').slice(0, 255);
            if (!normalized) return;

            const throttleKey = `tm_last_page_track_${normalized}`;
            const lastTs = Number(localStorage.getItem(throttleKey) || '0');
            const nowTs = Date.now();
            if (nowTs - lastTs < 120000) return; // prevent noisy duplicate writes

            const payload = { page: normalized, title: (title || '').slice(0, 255) };
            const b = trademanthanApiBase();
            const tryPaths = [b + '/api/auth/activity/page-view', b + '/auth/activity/page-view'];
            for (const path of tryPaths) {
                try {
                    const res = await fetch(path, {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/json',
                            Authorization: `Bearer ${token}`,
                        },
                        body: JSON.stringify(payload),
                        keepalive: true,
                    });
                    if (res.ok) {
                        localStorage.setItem(throttleKey, String(nowTs));
                        break;
                    }
                } catch (e) {
                    // Ignore and try fallback path
                }
            }
        } catch (e) {
            // Silent; tracking must not break UX
        }
    }
}

function logout() {
    LeftMenu.logout();
}

document.addEventListener('DOMContentLoaded', () => {
    window.LeftMenuInstance = new LeftMenu();
});
