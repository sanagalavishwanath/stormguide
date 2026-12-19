-- Current state of every alert we've seen
CREATE TABLE IF NOT EXISTS alerts (
    id               BIGSERIAL PRIMARY KEY,
    nws_id           TEXT NOT NULL UNIQUE,

    event            TEXT NOT NULL,
    severity         TEXT,
    urgency          TEXT,
    certainty        TEXT,
    status           TEXT NOT NULL,
    message_type     TEXT NOT NULL,

    headline         TEXT,
    description      TEXT,
    instruction      TEXT,
    area_desc        TEXT,
    affected_zones   TEXT[],
    county_codes     TEXT[],
    sender_name      TEXT,

    sent_at          TIMESTAMPTZ NOT NULL,
    effective_at     TIMESTAMPTZ,
    expires_at       TIMESTAMPTZ,

    geom             GEOMETRY(Geometry, 4326),
    raw              JSONB NOT NULL,
    content_hash     TEXT,

    first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_alerts_expires_at   ON alerts (expires_at);
CREATE INDEX IF NOT EXISTS ix_alerts_geom         ON alerts USING GIST (geom);
CREATE INDEX IF NOT EXISTS ix_alerts_county_codes ON alerts USING GIN (county_codes);
CREATE INDEX IF NOT EXISTS ix_alerts_active       ON alerts (nws_id) WHERE ended_at IS NULL;

-- History: one row per meaningful change to an alert
CREATE TABLE IF NOT EXISTS alert_versions (
    id            BIGSERIAL PRIMARY KEY,
    nws_id        TEXT NOT NULL,
    change_type   TEXT NOT NULL,
    content_hash  TEXT,
    raw           JSONB,
    recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_change_type
        CHECK (change_type IN ('new', 'updated', 'cancelled', 'ended'))
);

CREATE INDEX IF NOT EXISTS ix_alert_versions_nws_id ON alert_versions (nws_id, recorded_at);