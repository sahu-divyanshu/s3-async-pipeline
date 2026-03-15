"""
worker.py — Async Hashtag Worker (Phase 4)
==========================================
Runs as a completely separate process from main.py.

Loop:
  1. BLPOP queue:hashtags  (blocks indefinitely until a job arrives)
  2. Parse JSON payload    {post_id, caption}
  3. Extract all hashtags  regex: #[a-zA-Z0-9_]+
  4. ZINCRBY trending:hashtags 1 <tag>   for each hashtag

Run:
  python worker.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import signal
import sys

from redis.asyncio import Redis

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [worker]  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline.worker")

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────
VALKEY_URL         = "redis://localhost:6380/0"
HASHTAG_QUEUE      = "queue:hashtags"
HASHTAG_SORTED_SET = "trending:hashtags"
BLPOP_TIMEOUT      = 5   # seconds — unblocks periodically so shutdown signals work

HASHTAG_RE = re.compile(r"#([a-zA-Z0-9_]+)")


# ─────────────────────────────────────────────────────────────────────────────
# Core processing logic
# ─────────────────────────────────────────────────────────────────────────────
async def process_message(valkey: Redis, raw: str) -> None:
    """
    Parse one job message and update the trending sorted set.

    raw  — JSON string: {"post_id": "...", "caption": "..."}
    """
    try:
        payload = json.loads(raw)
        post_id = payload["post_id"]
        caption = payload["caption"]
    except (json.JSONDecodeError, KeyError) as exc:
        log.error("Malformed message, skipping | raw=%r error=%s", raw, exc)
        return

    tags = HASHTAG_RE.findall(caption)
    if not tags:
        log.info("No hashtags found | post_id=%s caption=%r", post_id, caption)
        return

    log.info("Processing | post_id=%-20s tags=%s", post_id, tags)

    # Increment each hashtag's score atomically using a pipeline
    async with valkey.pipeline(transaction=False) as pipe:
        for tag in tags:
            pipe.zincrby(HASHTAG_SORTED_SET, 1, tag.lower())
        await pipe.execute()

    # Log the updated top-5 for visibility
    top = await valkey.zrevrange(HASHTAG_SORTED_SET, 0, 4, withscores=True)
    log.info("Top hashtags → %s",
             "  ".join(f"#{t}({int(s)})" for t, s in top))


# ─────────────────────────────────────────────────────────────────────────────
# Main worker loop
# ─────────────────────────────────────────────────────────────────────────────
async def run_worker() -> None:
    log.info("Connecting to Valkey at %s ...", VALKEY_URL)
    valkey = Redis.from_url(VALKEY_URL, decode_responses=True)
    await valkey.ping()
    log.info("Connected. Listening on '%s'  (Ctrl+C to stop)", HASHTAG_QUEUE)

    # Graceful shutdown flag
    running = True

    def _handle_signal(sig_name: str):
        nonlocal running
        log.info("Received signal %s. Shutting down after current job finishes.", sig_name)
        running = False

    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGINT, _handle_signal, "SIGINT")
    loop.add_signal_handler(signal.SIGTERM, _handle_signal, "SIGTERM")

    jobs_processed = 0

    while running:
        # BLPOP blocks until a message arrives or BLPOP_TIMEOUT elapses.
        # Timeout allows the loop to re-check the `running` flag so
        # SIGINT / SIGTERM are handled promptly.
        result = await valkey.blpop(HASHTAG_QUEUE, timeout=BLPOP_TIMEOUT)

        if result is None:
            # Timeout — no message. Loop again (or exit if shutdown requested).
            continue

        _queue_name, raw = result
        jobs_processed += 1
        log.info("─── Job #%d received ───────────────────────────────", jobs_processed)
        await process_message(valkey, raw)

    log.info("Worker stopped cleanly. Jobs processed: %d", jobs_processed)
    await valkey.aclose()


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    asyncio.run(run_worker())
