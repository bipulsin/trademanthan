const test = require("node:test");
const assert = require("node:assert/strict");
const payoff = require("./public/multiLegPayoff.js");

const AS_OF = "2026-12-23";

function calendarLegs(farLtp) {
  return [
    { side: "SELL", option_type: "CE", strike_price: 26000, entry_price: 120, lot_size: 65,
      leg_expiry_date: "2027-01-25", ltp: 120 },
    { side: "BUY", option_type: "CE", strike_price: 26000, entry_price: 260, lot_size: 65,
      leg_expiry_date: "2027-02-23", ltp: farLtp === undefined ? 260 : farLtp },
  ];
}

function near(actual, expected, tol) {
  assert.ok(Math.abs(actual - expected) <= tol, actual + " not within " + tol + " of " + expected);
}

test("calendar payoff matches the Python mirror at the near expiry", () => {
  const r = payoff.analyze(calendarLegs(), 26000, AS_OF, true);
  assert.equal(r.horizon, "2027-01-25");
  assert.equal(r.unavailable, null);
  assert.equal(r.maxProfitUnlimited, false);
  assert.equal(r.maxLossUnlimited, false);
  // backend/services/multi_leg_payoff.py gives 2458.34 / -9100 / [25918.8, 26082.5] for the same legs.
  near(r.maxProfit, 2458.34, 1);
  near(r.maxLoss, -9100, 1e-6);
  assert.equal(r.breakevens.length, 2);
  near(r.breakevens[0], 25918.8, 0.5);
  near(r.breakevens[1], 26082.5, 0.5);
  near(r.netCredit, (120 - 260) * 65, 1e-9);
  assert.match(payoff.calendarNote(r), /near expiry \(25 Jan 2027\)/);
});

test("calendar without a far-leg LTP or a spot shows a note, not a curve", () => {
  const noLtp = payoff.analyze(calendarLegs(null), 26000, AS_OF, true);
  assert.ok(noLtp.unavailable);
  assert.deepEqual(noLtp.spots, []);
  assert.equal(noLtp.maxProfit, null);
  assert.equal(payoff.calendarNote(noLtp), noLtp.unavailable);
  const noSpot = payoff.analyze(calendarLegs(), null, AS_OF, true);
  assert.ok(noSpot.unavailable);
});

test("other trade types keep the all-intrinsic curve even with mixed expiries", () => {
  const plain = payoff.analyze(calendarLegs(), 26000, AS_OF, false);
  const stripped = payoff.analyze(calendarLegs().map((leg) => ({
    side: leg.side, option_type: leg.option_type, strike_price: leg.strike_price,
    entry_price: leg.entry_price, lot_size: leg.lot_size,
  })), 26000, AS_OF, false);
  assert.equal(plain.horizon, null);
  assert.deepEqual(plain.pnl, stripped.pnl);
  assert.equal(plain.maxProfit, stripped.maxProfit);
  assert.equal(payoff.calendarNote(plain), "");
});

test("short straddle numbers are unchanged", () => {
  const r = payoff.analyze([
    { side: "SELL", option_type: "CE", strike_price: 20000, entry_price: 100, lot_size: 50 },
    { side: "SELL", option_type: "PE", strike_price: 20000, entry_price: 80, lot_size: 50 },
  ], 20050);
  near(r.maxProfit, 9000, 1e-6);
  assert.equal(r.maxLossUnlimited, true);
  near(r.breakevens[0], 19820, 1e-6);
  near(r.breakevens[1], 20180, 1e-6);
});

test("once the near leg has expired the calendar falls back to one live expiry", () => {
  const r = payoff.analyze(calendarLegs(), 26000, "2027-02-01", true);
  assert.equal(r.horizon, null);
  assert.ok(r.spots.length > 0);
});
