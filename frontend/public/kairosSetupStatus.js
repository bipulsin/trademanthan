/* KAIROS Morning Setup status: pure helpers shared by kairos.js and node tests (no DOM). */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  root.kairosSetupStatus = api;
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  var UPLOAD_TIMEOUT_MS = 60000;

  function detailMessage(detail, fallback) {
    if (!detail) return fallback || "";
    if (typeof detail === "string") return detail;
    if (detail.message) return String(detail.message);
    try {
      return JSON.stringify(detail);
    } catch (e) {
      return fallback || "";
    }
  }

  function wsStatusFromLive(live) {
    var ws = (live && live.ws) || {};
    var st = ws.state || null;
    if (!st) {
      var last = ws.last_arm || {};
      st = {
        status: last.status || (last.ok === true ? "OK" : last.ok === false ? "FAILED" : "NOT_ARMED"),
        thread_alive: !!ws.thread_alive,
        kairos_keys: ws.kairos_keys || 0,
        error: last.error || null,
      };
    }
    var raw = String(st.status || "NOT_ARMED").toUpperCase();
    var ws_ = "NOT_ARMED";
    if (raw === "PENDING") ws_ = "PENDING";
    else if (raw === "IN_PROGRESS" || st.arm_in_progress) ws_ = "ARMING";
    else if (raw === "FAILED") ws_ = "FAILED";
    else if (raw === "OK") ws_ = st.thread_alive ? "ARMED" : "DISCONNECTED";
    return {
      ws: ws_,
      keys: Number(st.kairos_keys || st.last_arm_keys || 0) || 0,
      error: st.error || null,
      lastArmAt: st.last_arm_at || null,
    };
  }

  function deriveSetupStatus(live, lastUpload) {
    var setup = (live && live.setup) || {};
    var upload = (live && live.upload) || null;
    var ops = (live && live.ops) || {};
    var stage1 = !!(setup.stage1_complete || (upload && upload.total_rows));
    var csvUploaded = !!(setup.csv_uploaded || upload);
    var w = wsStatusFromLive(live);
    var mode = String(
      setup.mode || ops.execution_mode || (lastUpload && lastUpload.status && lastUpload.status.mode) || "—"
    ).toUpperCase();
    var out = {
      csv: csvUploaded ? "UPLOADED" : "NONE",
      stage1: stage1 ? "COMPLETE" : "NOT_STARTED",
      session: setup.session_persisted || stage1 ? "PERSISTED" : "NONE",
      ws: w.ws,
      wsKeys: w.keys,
      wsError: w.error,
      mode: mode,
      stage2Started: !!setup.stage2_started,
      offerWsRetry: false,
      headline: "",
      tone: "info",
    };
    if (!stage1) {
      out.headline = "NO STAGE 1 FOR THIS TRADE DATE — UPLOAD THE PRE-OPEN CSV";
      out.tone = "info";
      return out;
    }
    out.offerWsRetry = w.ws === "FAILED" || w.ws === "DISCONNECTED" || w.ws === "NOT_ARMED";
    if (w.ws === "ARMED") {
      out.headline = "STAGE 1 COMPLETE — WS ARMED (" + w.keys + " FUT KEYS)";
      out.tone = "ok";
    } else if (w.ws === "PENDING" || w.ws === "ARMING") {
      out.headline = "STAGE 1 COMPLETE — WS ARMING IN PROGRESS";
      out.tone = "info";
    } else if (w.ws === "FAILED") {
      out.headline = "STAGE 1 COMPLETE — WS ARM FAILED. RETRY WS ARMING.";
      out.tone = "warn";
    } else if (w.ws === "DISCONNECTED") {
      out.headline = "STAGE 1 COMPLETE — WS DISCONNECTED. RETRY WS ARMING.";
      out.tone = "warn";
    } else {
      out.headline = "STAGE 1 COMPLETE — WS NOT ARMED. RETRY WS ARMING.";
      out.tone = "warn";
    }
    return out;
  }

  var CONFLICT_PREFIX = "NOT APPLIED — EXISTING DATA KEPT. ";

  function classifyUploadFailure(info) {
    var i = info || {};
    if (i.aborted) {
      return {
        kind: "TIMEOUT",
        reconcile: true,
        message:
          "No response within " + Math.round(UPLOAD_TIMEOUT_MS / 1000) +
          " s — outcome unknown. Checking the server (the upload is NOT re-sent)…",
      };
    }
    if (i.networkError) {
      return {
        kind: "NETWORK",
        reconcile: true,
        message: "Network error — outcome unknown. Checking the server (the upload is NOT re-sent)…",
      };
    }
    var status = Number(i.httpStatus || 0);
    var detail = i.detail;
    var code = detail && typeof detail === "object" ? detail.code : null;
    if (status === 400) {
      return { kind: "CSV_INVALID", reconcile: false, code: code, message: "CSV rejected: " + detailMessage(detail, "invalid CSV") };
    }
    if (status === 409) {
      return {
        kind: "CONFLICT",
        reconcile: true,
        code: code,
        message: CONFLICT_PREFIX + detailMessage(detail, "A different CSV is already active for this trade date."),
      };
    }
    if (status === 413) {
      return { kind: "TOO_LARGE", reconcile: false, code: code, message: detailMessage(detail, "CSV file too large (max 10 MB).") };
    }
    if (status === 401 || status === 403) {
      return { kind: "AUTH", reconcile: false, code: code, message: "Session expired or not authorised — please log in again." };
    }
    if (status >= 500) {
      return {
        kind: "SERVER",
        reconcile: true,
        code: code,
        message: "Server error (HTTP " + status + ") — checking whether Stage 1 was saved…",
      };
    }
    return { kind: "HTTP", reconcile: false, code: code, message: "Upload failed (HTTP " + status + "): " + detailMessage(detail, "") };
  }

  function reconcileOutcome(live, localSha) {
    var setup = (live && live.setup) || {};
    var upload = (live && live.upload) || {};
    var found = !!(setup.csv_uploaded || (upload && upload.id));
    if (!found) {
      return {
        found: false,
        sameCsv: null,
        message: "Server has no Stage 1 for this trade date. The upload did not complete — you can upload the same CSV again safely.",
      };
    }
    var serverSha = setup.csv_sha256 || upload.csv_sha256 || null;
    var same = localSha && serverSha ? localSha === serverSha : null;
    var msg =
      same === true
        ? "Server confirms THIS CSV was processed — Stage 1 is saved."
        : same === false
        ? "Server already has a DIFFERENT CSV for this trade date — your file was not applied."
        : "Server has Stage 1 for this trade date (could not verify it is this exact file).";
    return { found: true, sameCsv: same, message: msg };
  }

  function uploadSuccessMessage(res) {
    var r = res || {};
    var s1 = r.stage1 || {};
    var base =
      "Stage 1: " + (s1.total_rows == null ? "—" : s1.total_rows) + " rows (" +
      (s1.bullish == null ? "—" : s1.bullish) + " Bullish, " +
      (s1.bearish == null ? "—" : s1.bearish) + " Bearish). Session saved.";
    if (r.idempotent) {
      return "SAME CSV ALREADY PROCESSED — existing Stage 1 / session kept (no changes). " + base;
    }
    if (r.outcome === "REPLACED") return "PRE-MARKET CSV REPLACED. " + base;
    return "STAGE 1 COMPLETE. " + base;
  }

  return {
    UPLOAD_TIMEOUT_MS: UPLOAD_TIMEOUT_MS,
    detailMessage: detailMessage,
    wsStatusFromLive: wsStatusFromLive,
    deriveSetupStatus: deriveSetupStatus,
    classifyUploadFailure: classifyUploadFailure,
    reconcileOutcome: reconcileOutcome,
    uploadSuccessMessage: uploadSuccessMessage,
  };
});
