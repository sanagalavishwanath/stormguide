import logging
import os
import time
from collections import Counter

import httpx

from events import get_redis, publish_changes
from fetch_alerts import fetch_alerts
from save_alerts import save_alerts

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)  # quiet per-request logs
logger = logging.getLogger("ingestor")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
ALERT_AREA = os.getenv("ALERT_AREA", "FL")
MAX_RETRIES = 3

redis_client = get_redis()


def fetch_with_retries(area: str) -> list[dict]:
    """Fetch alerts, retrying with exponential backoff if the API fails."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return fetch_alerts(area)
        except httpx.HTTPError as e:
            if attempt == MAX_RETRIES:
                raise
            wait = 2 ** attempt
            logger.warning(
                "Fetch failed (attempt %d/%d): %s. Retrying in %ds",
                attempt, MAX_RETRIES, e, wait,
            )
            time.sleep(wait)
    return []


def run_once() -> None:
    """One round: fetch, save, detect changes, publish events, log a summary."""
    start = time.monotonic()
    alerts = fetch_with_retries(ALERT_AREA)
    changes = save_alerts(alerts)
    published = publish_changes(redis_client, changes)

    counts = Counter(c["change_type"] for c in changes)
    unchanged = len(alerts) - (len(changes) - counts["ended"])
    elapsed = time.monotonic() - start
    logger.info(
        "Round done for %s in %.1fs: %d new, %d updated, %d cancelled, "
        "%d ended, %d unchanged, %d events published",
        ALERT_AREA, elapsed,
        counts["new"], counts["updated"], counts["cancelled"],
        counts["ended"], unchanged, published,
    )


def main() -> None:
    logger.info(
        "Ingestor starting: area=%s, interval=%ds", ALERT_AREA, POLL_INTERVAL_SECONDS
    )
    while True:
        try:
            run_once()
        except Exception:
            logger.exception("Ingestion round failed; will try again next cycle")
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()