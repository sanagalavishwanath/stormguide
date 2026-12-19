import json
import logging
import os
import time
from matching import find_subscribers
import redis
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("worker")

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CHANGES_STREAM = os.getenv("CHANGES_STREAM", "alerts:changes")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "notifier")
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "worker-1")
BATCH_SIZE = 10      # events per read
BLOCK_MS = 5000      # wait up to 5s for new events


def get_redis() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


def ensure_group(client: redis.Redis) -> None:
    """Create the consumer group (and the stream) if they don't exist yet."""
    try:
        client.xgroup_create(CHANGES_STREAM, CONSUMER_GROUP, id="0", mkstream=True)
        logger.info("Created consumer group '%s' on '%s'", CONSUMER_GROUP, CHANGES_STREAM)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):   # BUSYGROUP = group already exists, which is fine
            raise


def parse_event(fields: dict) -> dict:
    """Turn the flat text fields from Redis back into proper Python values."""
    return {
        "nws_id": fields.get("nws_id"),
        "change_type": fields.get("change_type"),
        "event": fields.get("event") or None,
        "severity": fields.get("severity") or None,
        "county_codes": json.loads(fields.get("county_codes") or "[]"),
        "occurred_at": fields.get("occurred_at"),
    }


def handle_event(event_id: str, event: dict) -> None:
    """Find who should hear about this change. (Sending comes in Step 12.)"""
    subscribers = find_subscribers(event["county_codes"])
    chat_ids = [s["chat_id"] for s in subscribers]
    logger.info(
        "Event %s: %s is %s, counties=%s → would notify %d subscriber(s): %s",
        event_id, event["event"], event["change_type"].upper(),
        event["county_codes"], len(chat_ids), chat_ids,
    )


def process_batch(client: redis.Redis, response: list) -> int:
    """Handle every event in a read result. Acknowledge only the ones that succeed."""
    handled = 0
    for _stream_name, messages in response:
        for event_id, fields in messages:
            if not fields:
                # The event was trimmed from the stream; nothing left to handle
                client.xack(CHANGES_STREAM, CONSUMER_GROUP, event_id)
                continue
            try:
                handle_event(event_id, parse_event(fields))
            except Exception:
                logger.exception("Failed to handle event %s; leaving it pending", event_id)
                continue                                   # no XACK → it will be retried
            client.xack(CHANGES_STREAM, CONSUMER_GROUP, event_id)
            handled += 1
    return handled


def read(client: redis.Redis, start_id: str, block: int | None) -> list:
    """Read events for this consumer. start_id '>' = new events, '0' = my pending ones."""
    return client.xreadgroup(
        CONSUMER_GROUP, CONSUMER_NAME, {CHANGES_STREAM: start_id},
        count=BATCH_SIZE, block=block,
    )


def drain_pending(client: redis.Redis) -> None:
    """On startup, re-handle events this worker received before but never acknowledged."""
    while True:
        response = read(client, "0", None)
        if not response or not response[0][1]:
            return                                  # nothing pending
        if process_batch(client, response) == 0:
            logger.warning("Some pending events keep failing; continuing with new events")
            return                                  # avoid looping forever on bad events


def main() -> None:
    logger.info("Worker '%s' starting (group '%s', stream '%s')",
                CONSUMER_NAME, CONSUMER_GROUP, CHANGES_STREAM)
    client = get_redis()

    # Startup: wait for Redis, set up the group, then finish any unfinished work
    while True:
        try:
            ensure_group(client)
            drain_pending(client)
            break
        except redis.ConnectionError:
            logger.warning("Redis not reachable yet; retrying in 5s")
            time.sleep(5)

    # Main loop: wait for new events and handle them
    while True:
        try:
            response = read(client, ">", BLOCK_MS)
            if response:
                process_batch(client, response)
        except redis.ConnectionError:
            logger.warning("Lost connection to Redis; retrying in 5s")
            time.sleep(5)
        except redis.ResponseError as e:
            if "NOGROUP" in str(e):                 # group vanished (e.g. Redis restarted empty)
                ensure_group(client)
            else:
                logger.exception("Redis error")
                time.sleep(1)
        except Exception:
            logger.exception("Unexpected error in worker loop")
            time.sleep(1)


if __name__ == "__main__":
    main()