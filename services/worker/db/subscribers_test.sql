CREATE TABLE IF NOT EXISTS subscribers (
    id                SERIAL PRIMARY KEY,
    telegram_chat_id  BIGINT UNIQUE NOT NULL,
    address           TEXT NOT NULL,
    location          GEOGRAPHY(Point, 4326) NOT NULL,
    zone              TEXT,
    county_code       TEXT,
    needs             JSONB DEFAULT '{}',
    active            BOOLEAN DEFAULT TRUE,
    created_at        TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_subscribers_county ON subscribers (county_code) WHERE active;