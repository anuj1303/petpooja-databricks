-- Petpooja Lakebase (Postgres) — operational state for the Profit Concierge.
-- The app also creates this on startup; the installer pre-creates it so the
-- Action Agent can write follow-up items immediately.
CREATE TABLE IF NOT EXISTS petpooja_action_items (
    action_id   SERIAL PRIMARY KEY,
    outlet_id   TEXT,
    title       TEXT NOT NULL,
    detail      TEXT,
    source      TEXT DEFAULT 'concierge',
    status      TEXT DEFAULT 'open',
    created_at  TIMESTAMPTZ DEFAULT NOW()
);
