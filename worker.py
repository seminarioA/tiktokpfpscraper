import os
import time
import json
import re
import logging
from datetime import datetime

import httpx
import psycopg2
from psycopg2 import OperationalError
from apscheduler.schedulers.blocking import BlockingScheduler

# ---------------- CONFIG ----------------

DATABASE_URL = os.environ["DATABASE_URL"]

SCRAPE_INTERVAL_MINUTES = int(os.environ.get("SCRAPE_INTERVAL_MINUTES", "1"))
REQUEST_TIMEOUT = int(os.environ.get("REQUEST_TIMEOUT", "20"))
SLEEP_BETWEEN_ACCOUNTS = float(os.environ.get("SLEEP_BETWEEN_ACCOUNTS", "1.5"))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ---------------- DB ----------------

_conn = None


def get_conn():
    """Return a live psycopg2 connection, reconnecting if needed."""
    global _conn
    if _conn is None or _conn.closed:
        _conn = psycopg2.connect(DATABASE_URL)
        _conn.autocommit = True
        log.info("database connection established")
    else:
        try:
            _conn.cursor().execute("SELECT 1")
        except OperationalError:
            log.warning("database connection lost – reconnecting")
            _conn = psycopg2.connect(DATABASE_URL)
            _conn.autocommit = True
    return _conn


# ---------------- HELPERS ----------------

def _parse_sigi_state(html: str) -> dict | None:
    m = re.search(
        r'<script id="SIGI_STATE" type="application/json">(.*?)</script>',
        html,
        re.DOTALL,
    )
    if not m:
        return None
    try:
        return json.loads(m.group(1))
    except json.JSONDecodeError:
        return None


def _extract_items(data: dict) -> list:
    item_module = data.get("ItemModule")
    if isinstance(item_module, dict) and item_module:
        return list(item_module.values())
    return []


# ---------------- DB OPERATIONS ----------------

def fetch_accounts() -> list[tuple]:
    cur = get_conn().cursor()
    cur.execute("SELECT username, last_video_ts FROM accounts")
    return cur.fetchall()


def upsert_video(username: str, url: str, cover: str, published: datetime) -> None:
    cur = get_conn().cursor()
    cur.execute(
        """
        INSERT INTO videos (username, url, cover, published)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (url) DO NOTHING
        """,
        (username, url, cover, published),
    )


def update_account_checkpoint(username: str, last_video_ts: datetime | None) -> None:
    cur = get_conn().cursor()
    cur.execute(
        """
        UPDATE accounts
        SET last_checked  = NOW(),
            last_video_ts = %s
        WHERE username = %s
        """,
        (last_video_ts, username),
    )


# ---------------- CORE SCRAPER ----------------

def scrape_account(username: str, last_video_ts: datetime | None) -> None:
    profile_url = f"https://www.tiktok.com/@{username}"

    try:
        r = httpx.get(profile_url, headers=HEADERS, timeout=REQUEST_TIMEOUT, follow_redirects=True)
        r.raise_for_status()
    except httpx.HTTPStatusError as e:
        log.error("[%s] HTTP %s from TikTok", username, e.response.status_code)
        return
    except Exception as e:
        log.error("[%s] request failed: %s", username, e)
        return

    data = _parse_sigi_state(r.text)
    if not data:
        log.warning("[%s] SIGI_STATE not found in page", username)
        return

    items = _extract_items(data)
    if not items:
        log.warning("[%s] no video items found", username)
        return

    new_latest_ts: datetime | None = last_video_ts
    new_videos = 0

    for vid in items:
        vid_id = vid.get("id")
        ts = vid.get("createTime")
        if not vid_id or not ts:
            continue

        try:
            published = datetime.utcfromtimestamp(int(ts))
        except (ValueError, OSError):
            continue

        # Early-exit once we've reached already-seen videos (videos are newest-first)
        if last_video_ts and published <= last_video_ts:
            break

        post_url = f"https://www.tiktok.com/@{username}/video/{vid_id}"
        cover = vid.get("video", {}).get("cover") or ""

        upsert_video(username, post_url, cover, published)
        new_videos += 1

        if new_latest_ts is None or published > new_latest_ts:
            new_latest_ts = published

    update_account_checkpoint(username, new_latest_ts)
    log.info("[%s] +%d new video(s)", username, new_videos)


# ---------------- JOB ----------------

def job() -> None:
    try:
        accounts = fetch_accounts()
    except Exception as e:
        log.error("failed to fetch accounts: %s", e)
        return

    log.info("checking %d account(s)", len(accounts))

    for username, last_video_ts in accounts:
        try:
            scrape_account(username, last_video_ts)
        except Exception as e:
            log.error("[%s] unexpected error: %s", username, e)
        time.sleep(SLEEP_BETWEEN_ACCOUNTS)


# ---------------- SCHEDULER ----------------

scheduler = BlockingScheduler(timezone="UTC")
scheduler.add_job(job, "interval", minutes=SCRAPE_INTERVAL_MINUTES, max_instances=1)

if __name__ == "__main__":
    log.info(
        "worker started (interval=%d min, timeout=%ds, sleep=%.1fs)",
        SCRAPE_INTERVAL_MINUTES,
        REQUEST_TIMEOUT,
        SLEEP_BETWEEN_ACCOUNTS,
    )
    # Run once immediately on startup, then follow the schedule
    job()
    scheduler.start()
