import os

import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL")

FIND_SUBSCRIBERS_SQL = """
SELECT id, telegram_chat_id
FROM subscribers
WHERE active
  AND county_code = ANY(%(county_codes)s::text[]);
"""


def find_subscribers(county_codes: list[str]) -> list[dict]:
    """Return active subscribers who live in any of the given counties."""
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(FIND_SUBSCRIBERS_SQL, {"county_codes": county_codes})
            rows = cur.fetchall()
    return [{"id": row[0], "chat_id": row[1]} for row in rows]