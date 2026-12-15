const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const s = require("./public/kairosSetupStatus.js");

function live(over) {
  return Object.assign(
    {
      upload: { id: 3, total_rows: 16, csv_sha256: "abc" },
      setup: { csv_uploaded: true, csv_sha256: "abc", stage1_complete: true, session_persisted: true, mode: "OBSERVATION" },
      ws: { state: { status: "OK", thread_alive: true, kairos_keys: 12 } },
      ops: { execution_mode: "OBSERVATION" },
    },
    over || {}
  );
}

test("upload timeout is an unknown outcome that reconciles and never re-sends", () => {
  const f = s.classifyUploadFailure({ aborted: true });
  assert.equal(f.kind, "TIMEOUT");
  assert.equal(f.reconcile, true);
  assert.match(f.message, /NOT re-sent/);
  assert.equal(s.UPLOAD_TIMEOUT_MS, 60000);
});

test("network error and 5xx/gateway errors reconcile via /live", () => {
  assert.equal(s.classifyUploadFailure({ networkError: true }).reconcile, true);
  for (const code of [500, 502, 504]) {
    const f = s.classifyUploadFailure({ httpStatus: code, detail: "Bad Gateway" });
    assert.equal(f.kind, "SERVER");
    assert.equal(f.reconcile, true);
  }
});

test("409 is handled specially: existing data kept, reconcile to show it", () => {
  const f = s.classifyUploadFailure({
    httpStatus: 409,
    detail: { code: "STAGE2_STARTED", message: "Stage 2 has already started for this trade date." },
  });
  assert.equal(f.kind, "CONFLICT");
  assert.equal(f.code, "STAGE2_STARTED");
  assert.equal(f.reconcile, true);
  assert.match(f.message, /^NOT APPLIED — EXISTING DATA KEPT\. Stage 2 has already started/);
});

test("400/413/401 give meaningful non-reconciling messages", () => {
  const bad = s.classifyUploadFailure({ httpStatus: 400, detail: { code: "CSV_INVALID", message: "Missing required CSV column(s): SYMBOL" } });
  assert.equal(bad.kind, "CSV_INVALID");
  assert.equal(bad.reconcile, false);
  assert.match(bad.message, /Missing required CSV column/);
  assert.equal(s.classifyUploadFailure({ httpStatus: 413, detail: { message: "too large" } }).kind, "TOO_LARGE");
  assert.equal(s.classifyUploadFailure({ httpStatus: 401 }).kind, "AUTH");
});

test("partial success: Stage 1 complete but WS disconnected offers Retry WS Arm", () => {
  const d = s.deriveSetupStatus(live({ ws: { state: { status: "OK", thread_alive: false, kairos_keys: 12 } } }));
  assert.equal(d.stage1, "COMPLETE");
  assert.equal(d.session, "PERSISTED");
  assert.equal(d.ws, "DISCONNECTED");
  assert.equal(d.offerWsRetry, true);
  assert.equal(d.headline, "STAGE 1 COMPLETE — WS DISCONNECTED. RETRY WS ARMING.");
});

test("WS failed / not armed offer retry; pending / armed do not", () => {
  assert.equal(s.deriveSetupStatus(live({ ws: { state: { status: "FAILED" } } })).offerWsRetry, true);
  assert.equal(s.deriveSetupStatus(live({ ws: { state: { status: "NOT_ARMED" } } })).offerWsRetry, true);
  assert.equal(s.deriveSetupStatus(live({ ws: { state: { status: "PENDING" } } })).offerWsRetry, false);
  assert.equal(s.deriveSetupStatus(live({ ws: { state: { status: "IN_PROGRESS" } } })).ws, "ARMING");
  const ok = s.deriveSetupStatus(live());
  assert.equal(ok.ws, "ARMED");
  assert.equal(ok.offerWsRetry, false);
  assert.equal(ok.mode, "OBSERVATION");
  assert.equal(ok.headline, "STAGE 1 COMPLETE — WS ARMED (12 FUT KEYS)");
});

test("no Stage 1 → no WS retry, upload prompt", () => {
  const d = s.deriveSetupStatus({ upload: null, setup: { csv_uploaded: false }, ws: {}, ops: {} });
  assert.equal(d.stage1, "NOT_STARTED");
  assert.equal(d.offerWsRetry, false);
  assert.match(d.headline, /UPLOAD THE PRE-OPEN CSV/);
});

test("reconcile compares server CSV hash with the local file hash", () => {
  assert.equal(s.reconcileOutcome(live(), "abc").sameCsv, true);
  assert.equal(s.reconcileOutcome(live(), "zzz").sameCsv, false);
  assert.equal(s.reconcileOutcome(live(), null).sameCsv, null);
  const none = s.reconcileOutcome({ upload: null, setup: { csv_uploaded: false } }, "abc");
  assert.equal(none.found, false);
  assert.match(none.message, /upload the same CSV again safely/);
});

test("legacy /live payload without ws.state still derives WS status", () => {
  const d = s.deriveSetupStatus(live({ ws: { thread_alive: true, kairos_keys: 4, last_arm: { ok: true } } }));
  assert.equal(d.ws, "ARMED");
});

test("idempotent success message says existing session kept", () => {
  const m = s.uploadSuccessMessage({ idempotent: true, stage1: { total_rows: 16, bullish: 8, bearish: 7 } });
  assert.match(m, /^SAME CSV ALREADY PROCESSED — existing Stage 1 \/ session kept/);
});

test("kairos.js posts the upload exactly once, clears loading in finally, and guards double-submit", () => {
  const src = fs.readFileSync(path.join(__dirname, "public", "kairos.js"), "utf8");
  assert.equal(src.split('"/api/kairos/upload"').length - 1, 1);
  const fn = src.slice(src.indexOf("async function uploadSelectedFile"), src.indexOf("async function retryWsArm"));
  assert.match(fn, /if \(!state\.selectedFile \|\| state\.uploading\) return;/);
  assert.match(fn, /finally \{\s*state\.uploading = false;\s*setUploadControlsBusy\(false\);/);
  assert.match(fn, /S\.UPLOAD_TIMEOUT_MS/);
  assert.match(src, /"\/api\/kairos\/arm-ws"/);
});
