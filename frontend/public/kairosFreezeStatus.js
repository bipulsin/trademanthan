/* KAIROS freeze banner + live-poll helpers: pure functions shared by kairos.js and node tests (no DOM). */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  root.kairosFreezeStatus = api;
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  var POLL_BASE_MS = 5000;
  var POLL_MAX_MS = 60000;
  var POLL_TIMEOUT_MS = 15000;

  function istTime(iso) {
    if (!iso) return "—";
    var d = iso instanceof Date ? iso : new Date(iso);
    if (isNaN(d.getTime())) return "—";
    return d.toLocaleTimeString("en-GB", {
      timeZone: "Asia/Kolkata",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    });
  }

  // FROZEN is shown ONLY when the persisted session says frozen === true; a server-side
  // freeze_status of FROZEN without frozen === true is treated as still pending.
  function describeFreeze(sess) {
    var s = sess || {};
    var raw = String(s.freeze_status || "").toUpperCase();
    if (s.frozen === true) {
      var onTime = s.freeze_on_time !== false && !s.missed_freeze;
      var parts = ["Frozen at " + istTime(s.frozen_at) + " IST"];
      if (s.freeze_started_at) parts.push("started " + istTime(s.freeze_started_at) + " IST");
      if (s.freeze_trigger) parts.push("trigger " + s.freeze_trigger);
      var sub = parts.join(" · ") + ". Candidate scanning stopped & final statuses locked.";
      if (s.final_eval_partial) sub += " Final evaluation was partial — frozen from persisted state.";
      sub += " Active trade exit monitoring continues.";
      return {
        show: true,
        status: onTime ? "FROZEN" : "FROZEN_LATE",
        tone: onTime ? "frozen" : "late",
        title: onTime
          ? s.banner || "DAILY SCAN COMPLETED – FROZEN AT 09:45 AM"
          : s.banner || "STAGE 2 FROZEN LATE — NO RETROSPECTIVE SIGNALS",
        sub: sub,
      };
    }
    if (raw === "IN_PROGRESS") {
      return {
        show: true,
        status: "IN_PROGRESS",
        tone: "progress",
        title: "FREEZE IN PROGRESS — NOT FROZEN YET",
        sub:
          "Started " + istTime(s.freeze_started_at) +
          " IST. Statuses are not final until the freeze is persisted. Active trade exit monitoring continues.",
      };
    }
    if (raw === "FAILED") {
      var missed = /^MISSED/.test(String(s.freeze_failure_reason || ""));
      return {
        show: true,
        status: "FAILED",
        tone: "failed",
        title: missed ? "FREEZE MISSED — STAGE 2 NEVER FROZEN" : "FREEZE FAILED — STAGE 2 NOT FROZEN",
        sub:
          (s.freeze_failure_reason ? "Reason: " + s.freeze_failure_reason + ". " : "") +
          (missed
            ? "No automatic freeze after the session closes. Statuses are NOT final."
            : "The watchdog freezes from persisted state without retrospective signals. Statuses are NOT final."),
      };
    }
    if (raw === "PENDING" || raw === "FROZEN" || raw === "FROZEN_LATE") {
      return {
        show: true,
        status: "PENDING",
        tone: "pending",
        title: "FREEZE PENDING — 09:45 IST",
        sub: "Stage 2 scan has not been frozen yet. Statuses are not final until the freeze is persisted.",
      };
    }
    return { show: false, status: raw || "NOT_DUE", tone: "none", title: "", sub: "" };
  }

  function nextPollDelayMs(consecutiveFailures) {
    var n = Math.max(0, Number(consecutiveFailures) || 0);
    return Math.min(POLL_MAX_MS, POLL_BASE_MS * Math.pow(2, n));
  }

  function liveUnavailableMessage(lastGoodAt, err) {
    var why = err && err.message ? " (" + err.message + ")" : "";
    return lastGoodAt
      ? "LIVE DATA UNAVAILABLE — last good " + istTime(lastGoodAt) + " IST" + why
      : "LIVE DATA UNAVAILABLE — no successful update yet" + why;
  }

  return {
    POLL_BASE_MS: POLL_BASE_MS,
    POLL_MAX_MS: POLL_MAX_MS,
    POLL_TIMEOUT_MS: POLL_TIMEOUT_MS,
    istTime: istTime,
    describeFreeze: describeFreeze,
    nextPollDelayMs: nextPollDelayMs,
    liveUnavailableMessage: liveUnavailableMessage,
  };
});
