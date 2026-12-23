-- Manual multi-leg options journal (Straddle / Iron Fly / Iron Condor / Ladder / Calendar).
-- Record-keeping and live mark-to-market only. No broker orders.
-- Expiry lives on each leg (leg_expiry_date). Calendar legs use two or more
-- expiries; the trade's expiry_date is then the nearest open leg expiry.
-- Existing databases get CALENDAR through ensure_multi_leg_tables, which
-- replaces the trade_type check on startup.

CREATE TABLE IF NOT EXISTS multi_leg_trades (
    id UUID PRIMARY KEY,
    trade_type TEXT NOT NULL
        CHECK (trade_type IN ('STRADDLE', 'SHORT_STRANGLE', 'IRON_FLY', 'IRON_CONDOR', 'LADDER', 'CALENDAR', 'UNCLASSIFIED')),
    instrument TEXT NOT NULL,
    spot_price_entry NUMERIC(18, 4) NOT NULL,
    entry_date DATE NOT NULL,
    expiry_date DATE NOT NULL,
    status TEXT NOT NULL
        CHECK (status IN ('ACTIVE', 'CLOSED')),
    exit_date TIMESTAMPTZ,
    total_pnl NUMERIC(18, 4),
    trade_no INTEGER,
    max_profit NUMERIC(18, 4),
    is_paper BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_multi_leg_trades_status_entry
    ON multi_leg_trades (status, entry_date DESC);

CREATE TABLE IF NOT EXISTS multi_leg_trade_legs (
    id UUID PRIMARY KEY,
    trade_id UUID REFERENCES multi_leg_trades(id) ON DELETE CASCADE,
    side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    option_type TEXT NOT NULL CHECK (option_type IN ('CE', 'PE')),
    strike_price NUMERIC(18, 4) NOT NULL,
    leg_expiry_date DATE NOT NULL,
    entry_price NUMERIC(18, 4) NOT NULL,
    entry_time TIMESTAMPTZ NOT NULL,
    exit_price NUMERIC(18, 4),
    exit_time TIMESTAMPTZ,
    ltp NUMERIC(18, 4),
    delta DOUBLE PRECISION,
    lot_size INTEGER NOT NULL CHECK (lot_size > 0),
    instrument_key TEXT,
    leg_pnl NUMERIC(18, 4),
    upstox_order_id TEXT,
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_multi_leg_trade_legs_trade
    ON multi_leg_trade_legs (trade_id, sort_order);

-- Existing databases created before max_profit: additive and nullable.
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS max_profit NUMERIC(18, 4);

-- Green-zone strikes and leg role. Nullable so rows saved before this stay valid.
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS green_zone_ce NUMERIC(18, 4);
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS green_zone_pe NUMERIC(18, 4);
ALTER TABLE multi_leg_trade_legs ADD COLUMN IF NOT EXISTS qualifier TEXT;

-- First IST calendar day each adjustment alert became true (cleared when condition clears).
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS adj_alert_first_date DATE;
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS exit_adj_alert_first_date DATE;
-- Exact first-trigger time for 24h expiry (web + ticker). Cleared when condition clears.
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS adj_alert_first_triggered_at TIMESTAMPTZ;
ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS exit_adj_alert_first_triggered_at TIMESTAMPTZ;

-- upstox_order_id unique index is created in ensure_multi_leg_tables after the
-- additive column exists on databases created from an older copy of this file.

-- Broker fills the user removed from the orphan list. Sync treats these ids
-- as already imported so the same order is not inserted again.
CREATE TABLE IF NOT EXISTS multi_leg_dismissed_upstox_orders (
    upstox_order_id TEXT PRIMARY KEY,
    dismissed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
