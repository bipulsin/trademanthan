const test = require("node:test");
const assert = require("node:assert/strict");
const f = require("./public/kairosFreezeStatus.js");

test("FROZEN only when persisted session says frozen === true", () => {
  const d = f.describeFreeze({ frozen: true, freeze_on_time: true, frozen_at: "2026-12-17T04:15:20Z" });
  assert.equal(d.status, "FROZEN");
  assert.equal(d.show, true);
  assert.match(d.sub, /Frozen at 09:45:20 IST/);

  for (const raw of ["FROZEN", "FROZEN_LATE"]) {
    const p = f.describeFreeze({ frozen: false, freeze_status: raw });
    assert.equal(p.status, "PENDING", raw + " without frozen=true must not render FROZEN");
  }
  assert.equal(f.describeFreeze({ frozen: "true", freeze_status: "FROZEN" }).status, "PENDING");
});

test("late freeze shows FROZEN_LATE with actual frozen time and started time", () => {
  const d = f.describeFreeze({
    frozen: true,
    freeze_on_time: false,
    missed_freeze: true,
    frozen_at: "2026-12-16T12:23:29Z",
    freeze_started_at: "2026-12-16T04:15:02Z",
    freeze_trigger: "watchdog_fallback",
    final_eval_partial: true,
  });
  assert.equal(d.status, "FROZEN_LATE");
  assert.equal(d.tone, "late");
  assert.match(d.title, /FROZEN LATE/);
  assert.match(d.sub, /Frozen at 17:53:29 IST/);
  assert.match(d.sub, /started 09:45:02 IST/);
  assert.match(d.sub, /partial/);
});

test("PENDING, IN_PROGRESS, FAILED and NOT_DUE banners", () => {
  assert.equal(f.describeFreeze({ frozen: false, freeze_status: "PENDING" }).title, "FREEZE PENDING — 09:45 IST");
  const ip = f.describeFreeze({ frozen: false, freeze_status: "IN_PROGRESS", freeze_started_at: "2026-12-17T04:15:02Z" });
  assert.equal(ip.status, "IN_PROGRESS");
  assert.match(ip.title, /NOT FROZEN YET/);
  assert.match(ip.sub, /09:45:02/);
  const failed = f.describeFreeze({ frozen: false, freeze_status: "FAILED", freeze_failure_reason: "freeze STUCK 600s" });
  assert.equal(failed.status, "FAILED");
  assert.equal(failed.tone, "failed");
  assert.match(failed.sub, /freeze STUCK 600s/);
  assert.match(failed.sub, /NOT final/);
  const missed = f.describeFreeze({
    frozen: false,
    freeze_status: "FAILED",
    freeze_failure_reason: "MISSED — session closed without a persisted freeze",
  });
  assert.match(missed.title, /FREEZE MISSED/);
  assert.match(missed.sub, /No automatic freeze after the session closes/);
  const nd = f.describeFreeze({ frozen: false, freeze_status: "NOT_DUE" });
  assert.equal(nd.show, false);
  assert.equal(f.describeFreeze(null).show, false);
});

test("poll backoff doubles from 5s and caps at 60s", () => {
  assert.equal(f.nextPollDelayMs(0), 5000);
  assert.equal(f.nextPollDelayMs(1), 10000);
  assert.equal(f.nextPollDelayMs(3), 40000);
  assert.equal(f.nextPollDelayMs(10), 60000);
  assert.ok(f.POLL_TIMEOUT_MS < f.POLL_MAX_MS);
});

test("live-unavailable message shows last good time", () => {
  assert.equal(
    f.liveUnavailableMessage("2026-12-17T04:20:05Z", new Error("timeout")),
    "LIVE DATA UNAVAILABLE — last good 09:50:05 IST (timeout)"
  );
  assert.match(f.liveUnavailableMessage(null), /no successful update yet/);
});
