import hashlib
import json
import os

import psycopg
from dotenv import load_dotenv
from psycopg.types.json import Jsonb

from fetch_alerts import fetch_alerts

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL")

# ---------------------------------------------------------------- SQL

UPSERT_SQL = """
INSERT INTO alerts (
    nws_id, event, severity, urgency, certainty, status, message_type,
    headline, description, instruction, area_desc, affected_zones, county_codes,
    sender_name, sent_at, effective_at, expires_at, geom, raw, content_hash
) VALUES (
    %(nws_id)s, %(event)s, %(severity)s, %(urgency)s, %(certainty)s, %(status)s, %(message_type)s,
    %(headline)s, %(description)s, %(instruction)s, %(area_desc)s,
    %(affected_zones)s::text[], %(county_codes)s::text[],
    %(sender_name)s, %(sent_at)s, %(effective_at)s, %(expires_at)s,
    ST_SetSRID(ST_GeomFromGeoJSON(%(geom)s::text), 4326),
    %(raw)s, %(content_hash)s
)
ON CONFLICT (nws_id) DO UPDATE SET
    event           = EXCLUDED.event,
    severity        = EXCLUDED.severity,
    urgency         = EXCLUDED.urgency,
    certainty       = EXCLUDED.certainty,
    status          = EXCLUDED.status,
    message_type    = EXCLUDED.message_type,
    headline        = EXCLUDED.headline,
    description     = EXCLUDED.description,
    instruction     = EXCLUDED.instruction,
    area_desc       = EXCLUDED.area_desc,
    affected_zones  = EXCLUDED.affected_zones,
    county_codes    = EXCLUDED.county_codes,
    sender_name     = EXCLUDED.sender_name,
    sent_at         = EXCLUDED.sent_at,
    effective_at    = EXCLUDED.effective_at,
    expires_at      = EXCLUDED.expires_at,
    geom            = EXCLUDED.geom,
    raw             = EXCLUDED.raw,
    content_hash    = EXCLUDED.content_hash,
    ended_at        = NULL,
    last_updated_at = now()
WHERE alerts.content_hash IS DISTINCT FROM EXCLUDED.content_hash
   OR alerts.ended_at IS NOT NULL
RETURNING nws_id, (xmax = 0) AS inserted;
"""

INSERT_VERSION_SQL = """
INSERT INTO alert_versions (nws_id, change_type, content_hash, raw)
VALUES (%(nws_id)s, %(change_type)s, %(content_hash)s, %(raw)s);
"""

MARK_ENDED_SQL = """
UPDATE alerts
SET ended_at = now(),
    last_updated_at = now()
WHERE ended_at IS NULL
  AND NOT (nws_id = ANY(%(current_ids)s::text[]))
RETURNING nws_id, content_hash, event, severity, county_codes;
"""

# ---------------------------------------------------------------- Hashing

# Fields that matter to people. If any of these change, it's a real update.
# Deliberately NOT included: sent_at (changes on every reissue), raw.
HASH_FIELDS = [
    "event", "message_type", "severity", "urgency", "certainty",
    "headline", "description", "instruction", "area_desc",
    "effective_at", "expires_at", "county_codes", "geom",
]


def compute_content_hash(row: dict) -> str:
    """Fingerprint of the meaningful fields of an alert row."""
    data = {field: row.get(field) for field in HASH_FIELDS}
    data["county_codes"] = sorted(data["county_codes"] or [])
    text = json.dumps(data, sort_keys=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()

# ---------------------------------------------------------------- Transform

def get_county_codes(props: dict) -> list[str]:
    """Return 5-digit county FIPS codes (e.g. '12057') from an alert's SAME codes."""
    same_codes = (props.get("geocode") or {}).get("SAME") or []
    return [code[1:] for code in same_codes if len(code) == 6]


def to_row(alert: dict) -> dict:
    """Turn one raw NWS alert into a dict matching the alerts table columns."""
    p = alert["properties"]
    geometry = alert.get("geometry")
    row = {
        "nws_id": p["id"],
        "event": p["event"],
        "severity": p.get("severity"),
        "urgency": p.get("urgency"),
        "certainty": p.get("certainty"),
        "status": p["status"],
        "message_type": p["messageType"],
        "headline": p.get("headline"),
        "description": p.get("description"),
        "instruction": p.get("instruction"),
        "area_desc": p.get("areaDesc"),
        "affected_zones": p.get("affectedZones") or [],
        "county_codes": get_county_codes(p),
        "sender_name": p.get("senderName"),
        "sent_at": p["sent"],
        "effective_at": p.get("effective"),
        "expires_at": p.get("expires"),
        "geom": json.dumps(geometry) if geometry else None,
        "raw": Jsonb(alert),
    }
    row["content_hash"] = compute_content_hash(row)
    return row


def classify_change(result: tuple | None, row: dict) -> str | None:
    """Decide what happened to an alert based on what the upsert returned."""
    if result is None:
        return None
    if row["message_type"] == "Cancel":
        return "cancelled"
    _nws_id, inserted = result
    return "new" if inserted else "updated"

# ---------------------------------------------------------------- Load

def save_alerts(alerts: list[dict]) -> list[dict]:
    """Upsert alerts, record history, mark ended ones, and return the real changes."""
    changes = []
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            # 1) New / updated / cancelled
            for alert in alerts:
                row = to_row(alert)
                cur.execute(UPSERT_SQL, row)
                result = cur.fetchone()

                change_type = classify_change(result, row)
                if change_type is None:
                    continue

                cur.execute(INSERT_VERSION_SQL, {
                    "nws_id": row["nws_id"],
                    "change_type": change_type,
                    "content_hash": row["content_hash"],
                    "raw": row["raw"],
                })
                changes.append({
                    "nws_id": row["nws_id"],
                    "change_type": change_type,
                    "event": row["event"],
                    "severity": row["severity"],
                    "county_codes": row["county_codes"],
                })

            # 2) Ended: active alerts that are no longer in the feed
            current_ids = [alert["properties"]["id"] for alert in alerts]
            cur.execute(MARK_ENDED_SQL, {"current_ids": current_ids})
            for nws_id, content_hash, event, severity, county_codes in cur.fetchall():
                cur.execute(INSERT_VERSION_SQL, {
                    "nws_id": nws_id,
                    "change_type": "ended",
                    "content_hash": content_hash,
                    "raw": None,
                })
                changes.append({
                    "nws_id": nws_id,
                    "change_type": "ended",
                    "event": event,
                    "severity": severity,
                    "county_codes": county_codes or [],
                })
    return changes


if __name__ == "__main__":
    alerts = fetch_alerts("FL")
    changes = save_alerts(alerts)
    print(f"Fetched {len(alerts)} alerts, {len(changes)} changed:")
    for c in changes:
        print(f"  {c['change_type']:<9} {c['event']:<25} {c['nws_id']}")