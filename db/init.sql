-- LootStock database schema
-- Runs automatically the FIRST time the postgres container starts (empty volume only).

-- Seller fees per market, kept here instead of hard-coded in Python.
-- Check the current fee on each site before the demo.
CREATE TABLE market_fees (
    market      TEXT PRIMARY KEY,           -- 'steam' or 'skinport'
    seller_fee  NUMERIC(5,4) NOT NULL       -- 0.15 = 15%
);
-- Steam adds 15% on top of what the seller receives (5% Steam + 10% CS2),
-- so the seller keeps 1/1.15 of the listed price: a fee of about 13.04%.
INSERT INTO market_fees (market, seller_fee) VALUES
    ('steam',    0.1304),
    ('skinport', 0.08);

-- Exchange rates for the CSV trades (approximate: update before the demo).
CREATE TABLE fx_rates (
    currency      TEXT PRIMARY KEY,        -- USD, EUR, PKR, GBP
    usd_per_unit  NUMERIC(12,6) NOT NULL   -- 1 EUR = 1.08 USD
);
INSERT INTO fx_rates (currency, usd_per_unit) VALUES
    ('USD', 1),
    ('EUR', 1.08),
    ('GBP', 1.27),
    ('PKR', 0.0036);

-- One row per raw file or chunk the ingestor creates.
CREATE TABLE batches (
    batch_id      TEXT PRIMARY KEY,         -- e.g. skinport_20261126_2205_c03
    source        TEXT NOT NULL,            -- skinport | steam | csv
    file_path     TEXT NOT NULL,            -- where the raw file sits in staging
    status        TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    attempts      INT  NOT NULL DEFAULT 0,
    rows_written  INT,
    error         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per item, shared by both markets.
-- Knives like the Doppler share one name across "phases" (Phase 1-4, Ruby...),
-- so an item is identified by its name AND its version ('' when there is none).
CREATE TABLE items (
    item_id           SERIAL PRIMARY KEY,
    market_hash_name  TEXT NOT NULL,        -- "StatTrak™ AK-47 | Redline (Field-Tested)"
    version           TEXT NOT NULL DEFAULT '',  -- "Phase 2", "Ruby" or ''
    weapon            TEXT,                 -- AK-47 (or Sticker, Charm... for non-weapons)
    skin              TEXT,                 -- Redline
    wear              TEXT,                 -- Field-Tested (NULL for items without wear)
    stattrak          BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (market_hash_name, version)
);

-- Price history. The UNIQUE key is what makes replays safe (idempotency).
CREATE TABLE prices (
    item_id      INT  NOT NULL REFERENCES items(item_id),
    market       TEXT NOT NULL,             -- steam | skinport
    captured_at  TIMESTAMPTZ NOT NULL,      -- the 5-minute slot this price belongs to
    lowest_usd   NUMERIC(12,2),
    median_usd   NUMERIC(12,2),
    net_usd      NUMERIC(12,2),             -- price after the seller fee
    listings     INT,
    volume_24h   INT,
    batch_id     TEXT REFERENCES batches(batch_id),
    PRIMARY KEY (item_id, market, captured_at)
);

-- At most one alert per item, type and hour.
CREATE TABLE alerts (
    item_id       INT  NOT NULL REFERENCES items(item_id),
    type          TEXT NOT NULL CHECK (type IN ('gap', 'spike')),
    value         NUMERIC(8,2) NOT NULL,    -- gap % or change %
    window_start  TIMESTAMPTZ NOT NULL,     -- the hour the alert belongs to
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (item_id, type, window_start)
);

-- My made-up portfolio, loaded from the CSV inbox.
CREATE TABLE trades (
    trade_id   TEXT PRIMARY KEY,            -- T-17
    item_id    INT  NOT NULL REFERENCES items(item_id),
    side       TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    price_usd  NUMERIC(12,2) NOT NULL,
    traded_at  TIMESTAMPTZ NOT NULL,
    batch_id   TEXT REFERENCES batches(batch_id)
);

CREATE INDEX prices_market_time ON prices (market, captured_at DESC);
