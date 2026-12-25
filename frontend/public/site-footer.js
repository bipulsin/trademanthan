/**
 * Desktop-only global footer band for TradeWithCTO.
 * Left 80%: up to 4 messages scrolling right-to-left.
 * Right 20%: copyright.
 */
(function () {
    "use strict";

    var FOOTER_ID = "tmSiteFooter";
    var CSS_HREF = "site-footer.css?v=1";
    var DEFAULT_MESSAGE =
        "Price identifies the opportunity. Order Flow identifies the participants. Volume confirms conviction. Price confirmation triggers the trade.";
    var COPYRIGHT = "(c) TradeWithCTO & AI Tribe Technologies 2027";
    var DESKTOP_MQ = "(min-width: 1025px)";

    function apiBase() {
        var h = window.location.hostname;
        if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
        return window.location.origin;
    }

    function isEmbed() {
        try {
            if (document.documentElement.classList.contains("help-embed")) return true;
            return new URLSearchParams(window.location.search).get("embed") === "1";
        } catch (e) {
            return false;
        }
    }

    function isDesktop() {
        return window.matchMedia && window.matchMedia(DESKTOP_MQ).matches;
    }

    function ensureCss() {
        if (document.querySelector('link[data-tm-site-footer="1"]')) return;
        var link = document.createElement("link");
        link.rel = "stylesheet";
        link.href = CSS_HREF;
        link.setAttribute("data-tm-site-footer", "1");
        document.head.appendChild(link);
    }

    function visibleMessages(payload) {
        var list = [];
        if (payload && Array.isArray(payload.visible) && payload.visible.length) {
            list = payload.visible;
        } else if (payload && Array.isArray(payload.messages)) {
            list = payload.messages;
        }
        var out = [];
        for (var i = 0; i < list.length && out.length < 4; i++) {
            var text = String(list[i] || "").replace(/\s+/g, " ").trim();
            if (text) out.push(text);
        }
        if (!out.length) out.push(DEFAULT_MESSAGE);
        return out;
    }

    function buildTrackHtml(messages) {
        var parts = [];
        for (var copy = 0; copy < 2; copy++) {
            for (var i = 0; i < messages.length; i++) {
                parts.push('<span class="tm-site-footer-item">' + escapeHtml(messages[i]) + "</span>");
                parts.push('<span class="tm-site-footer-sep" aria-hidden="true">◆</span>');
            }
        }
        return parts.join("");
    }

    function escapeHtml(s) {
        return String(s)
            .replace(/&/g, "&amp;")
            .replace(/</g, "&lt;")
            .replace(/>/g, "&gt;")
            .replace(/"/g, "&quot;");
    }

    function render(messages, copyright) {
        var footer = document.getElementById(FOOTER_ID);
        if (!footer) {
            footer = document.createElement("footer");
            footer.id = FOOTER_ID;
            footer.className = "tm-site-footer";
            footer.setAttribute("role", "contentinfo");
            document.body.appendChild(footer);
        }
        footer.innerHTML =
            '<div class="tm-site-footer-ticker" aria-live="off">' +
            '<div class="tm-site-footer-track">' +
            buildTrackHtml(messages) +
            "</div></div>" +
            '<div class="tm-site-footer-copy">' +
            escapeHtml(copyright || COPYRIGHT) +
            "</div>";
        document.body.classList.add("tm-site-footer-on");
        footer.hidden = false;
    }

    function hide() {
        var footer = document.getElementById(FOOTER_ID);
        if (footer) footer.hidden = true;
        document.body.classList.remove("tm-site-footer-on");
    }

    function fetchMessages() {
        var urls = [apiBase() + "/api/footer-messages", apiBase() + "/footer-messages"];
        function tryNext(i) {
            if (i >= urls.length) {
                return Promise.resolve({
                    visible: [DEFAULT_MESSAGE],
                    copyright: COPYRIGHT,
                });
            }
            return fetch(urls[i], { cache: "no-store" })
                .then(function (res) {
                    if (!res.ok) return tryNext(i + 1);
                    return res.json();
                })
                .catch(function () {
                    return tryNext(i + 1);
                });
        }
        return tryNext(0);
    }

    var lastPayload = null;

    function apply() {
        if (isEmbed() || !isDesktop()) {
            hide();
            return;
        }
        ensureCss();
        var messages = visibleMessages(lastPayload);
        var copyright = (lastPayload && lastPayload.copyright) || COPYRIGHT;
        render(messages, copyright);
    }

    function boot() {
        if (window.__tmSiteFooterBooted) {
            apply();
            return;
        }
        window.__tmSiteFooterBooted = true;
        apply();
        fetchMessages().then(function (payload) {
            lastPayload = payload || {};
            apply();
        });
        if (window.matchMedia) {
            var mq = window.matchMedia(DESKTOP_MQ);
            var onChange = function () {
                apply();
            };
            if (mq.addEventListener) mq.addEventListener("change", onChange);
            else if (mq.addListener) mq.addListener(onChange);
        }
        window.TradeWithCTOFooter = {
            refresh: function () {
                return fetchMessages().then(function (payload) {
                    lastPayload = payload || {};
                    apply();
                    return lastPayload;
                });
            },
        };
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", boot);
    } else {
        boot();
    }
})();
