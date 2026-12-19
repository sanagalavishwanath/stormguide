import json
import os
from datetime import datetime, timezone

import redis
from dotenv import load_dotenv

load_dotenv()
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CHANGES_STREAM = os.getenv("CHANGES_STREAM", "alerts:changes")
STREAM_MAX_LEN = 10_000  # keep roughly the last 10k events


def get_redis() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


def publish_changes(client: redis.Redis, changes: list[dict]) -> int:
    """Publish each change as one event on the Redis stream. Returns how many."""
    occurred_at = datetime.now(timezone.utc).isoformat()
    for change in changes:
        client.xadd(
            CHANGES_STREAM,
            {
                "nws_id": change["nws_id"],
                "change_type": change["change_type"],
                "event": change.get("event") or "",
                "severity": change.get("severity") or "",
                "county_codes": json.dumps(change.get("county_codes") or []),
                "occurred_at": occurred_at,
            },
            maxlen=STREAM_MAX_LEN,
            approximate=True,
        )
    return len(changes)