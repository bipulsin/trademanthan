/**
 * Shared login/session wiring for the GoCharting page.
 * Reuses the existing TradeManthan JWT in localStorage and asks /gochart/api/session
 * to set an HttpOnly cookie so the chart gate can see the same login.
 */
(function (global) {
    'use strict';

    function safeNextPath() {
        try {
            var next = new URLSearchParams(global.location.search).get('next') || '';
            if (
                next.indexOf('/gochart') === 0 &&
                next.indexOf('//') === -1 &&
                next.indexOf('\\') === -1 &&
                next.indexOf('\n') === -1
            ) {
                return next;
            }
        } catch (e) {
            /* ignore */
        }
        return '';
    }

    function postLoginTarget(fallback) {
        return safeNextPath() || fallback || '/dashboard.html';
    }

    function currentToken() {
        try {
            return localStorage.getItem('trademanthan_token') || '';
        } catch (e) {
            return '';
        }
    }

    function establish() {
        var token = currentToken();
        if (!token || token.indexOf('.') === -1) {
            return Promise.resolve(false);
        }
        return fetch('/gochart/api/session', {
            method: 'POST',
            credentials: 'include',
            headers: { Authorization: 'Bearer ' + token },
        })
            .then(function (res) {
                return !!(res && res.ok);
            })
            .catch(function () {
                return false;
            });
    }

    function clear() {
        return fetch('/gochart/api/session', {
            method: 'DELETE',
            credentials: 'include',
            keepalive: true,
        }).catch(function () {});
    }

    global.trademanthanGochartSession = {
        safeNextPath: safeNextPath,
        postLoginTarget: postLoginTarget,
        establish: establish,
        clear: clear,
    };
})(window);
