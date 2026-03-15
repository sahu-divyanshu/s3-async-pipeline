"""
client.py — Demo Client (Phase 3)
==================================
1. Creates a dummy image file locally.
2. Calls POST /upload-request  → receives a presigned PUT URL + object key.
3. HTTP PUT the file DIRECTLY to MinIO using the presigned URL.
   File bytes never touch the FastAPI server.
4. Calls POST /post-complete   → triggers hashtag extraction.
5. Polls GET /health           → shows top trending hashtags.

Run:
  python client.py
"""

from __future__ import annotations

import logging
import os
import time

import requests

# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [client]  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline.client")

API_BASE = "http://localhost:8000"
MINIO_BUCKET = "user-uploads"

# ─────────────────────────────────────────────────────────────────────────────
# 1. Create a dummy local image
# ─────────────────────────────────────────────────────────────────────────────
DUMMY_FILE = "dummy_upload.jpg"

def create_dummy_image() -> None:
    # Minimal valid JPEG header + enough bytes to look like a real file
    jpeg_header = (
        b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00"
        b"\xff\xdb\x00C\x00\x08\x06\x06\x07\x06\x05\x08\x07\x07\x07\t\t"
        b"\x08\n\x0c\x14\r\x0c\x0b\x0b\x0c\x19\x12\x13\x0f\x14\x1d\x1a"
        b"\x1f\x1e\x1d\x1a\x1c\x1c $.' \",#\x1c\x1c(7),01444\x1f'9=82<.342\x1e"
        b"\xff\xd9"
    )
    with open(DUMMY_FILE, "wb") as f:
        f.write(jpeg_header)
        f.write(b"\x00" * 10_000)   # pad to ~10 KB
    size_kb = os.path.getsize(DUMMY_FILE) / 1024
    log.info("Dummy image created: %s  (%.1f KB)", DUMMY_FILE, size_kb)


# ─────────────────────────────────────────────────────────────────────────────
# 2. Request a presigned URL
# ─────────────────────────────────────────────────────────────────────────────
def request_presigned_url(filename: str, content_type: str) -> tuple[str, str]:
    log.info("POST /upload-request | filename=%s content_type=%s",
             filename, content_type)
    resp = requests.post(
        f"{API_BASE}/upload-request",
        json={"filename": filename, "content_type": content_type},
        timeout=10,
    )
    resp.raise_for_status()
    data = resp.json()
    log.info("Presigned URL received | object_key=%s expires_in=%ds",
             data["object_key"], data["expires_in"])
    log.info("URL: %s", data["presigned_url"][:80] + "...")
    return data["presigned_url"], data["object_key"]


# ─────────────────────────────────────────────────────────────────────────────
# 3. PUT the file directly to MinIO (bypasses FastAPI entirely)
# ─────────────────────────────────────────────────────────────────────────────
def upload_to_minio(presigned_url: str, local_path: str, content_type: str) -> None:
    log.info("PUT %s → MinIO (direct, bypassing FastAPI)", local_path)
    with open(local_path, "rb") as fh:
        file_bytes = fh.read()

    # The presigned URL already contains all auth — no Authorization header needed.
    put_resp = requests.put(
        presigned_url,
        data=file_bytes,
        headers={"Content-Type": content_type},
        timeout=30,
    )

    if put_resp.status_code in (200, 204):
        log.info("Upload SUCCESS | status=%d  bytes_sent=%d",
                 put_resp.status_code, len(file_bytes))
    else:
        log.error("Upload FAILED  | status=%d  body=%s",
                  put_resp.status_code, put_resp.text[:200])
        put_resp.raise_for_status()


# ─────────────────────────────────────────────────────────────────────────────
# 4. Notify the API that the post is complete (triggers hashtag job)
# ─────────────────────────────────────────────────────────────────────────────
SAMPLE_POSTS = [
    ("post-001", "Golden hour at the pier #sunset #ocean #photography"),
    ("post-002", "Morning run done! #fitness #running #health #morning"),
    ("post-003", "New recipe attempt #cooking #food #homemade #sunset"),
    ("post-004", "Weekend hike was incredible #hiking #nature #fitness"),
    ("post-005", "Just shipped a new feature! #coding #python #fastapi"),
]

def notify_post_complete(post_id: str, caption: str) -> None:
    log.info("POST /post-complete | post_id=%s", post_id)
    resp = requests.post(
        f"{API_BASE}/post-complete",
        json={"post_id": post_id, "caption": caption},
        timeout=10,
    )
    resp.raise_for_status()
    data = resp.json()
    log.info("Post accepted | status=%s queued_to=%s", data["status"], data["queued_to"])


# ─────────────────────────────────────────────────────────────────────────────
# 5. Poll health endpoint to see trending hashtags
# ─────────────────────────────────────────────────────────────────────────────
def show_trending() -> None:
    log.info("Fetching trending hashtags from GET /health ...")
    resp = requests.get(f"{API_BASE}/health", timeout=5)
    resp.raise_for_status()
    data = resp.json()

    print("\n  ┌─────────────────────────────────────┐")
    print("  │        Trending Hashtags             │")
    print("  ├──────────────────────┬──────────────┤")
    print("  │ Tag                  │ Score        │")
    print("  ├──────────────────────┼──────────────┤")
    for entry in data.get("top_hashtags", []):
        print(f"  │ #{entry['tag']:<19} │ {entry['score']:<12} │")
    print("  └──────────────────────┴──────────────┘\n")

    print(f"  Valkey  : {data.get('valkey')}")
    print(f"  Postgres: {data.get('postgres')}")
    print(f"  Queue depth (pending jobs): {data.get('queue_depth')}")


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    print("\n" + "═" * 55)
    print("  S3 Upload + Async Pipeline — Demo Client")
    print("═" * 55 + "\n")

    # ── Phase 3: upload ───────────────────────────────────────────────────────
    create_dummy_image()
    presigned_url, object_key = request_presigned_url(
        filename="dummy_upload.jpg",
        content_type="image/jpeg",
    )
    upload_to_minio(presigned_url, DUMMY_FILE, "image/jpeg")

    print(f"\n  Object stored at: http://localhost:9000/{MINIO_BUCKET}/{object_key}\n")

    # ── Phase 4: post-complete + hashtag pipeline ─────────────────────────────
    print("─" * 55)
    print("  Enqueuing posts for hashtag processing...\n")
    for post_id, caption in SAMPLE_POSTS:
        notify_post_complete(post_id, caption)
        time.sleep(0.1)

    print("\n  Waiting 3 s for worker to process the queue...")
    time.sleep(3)

    # ── Show results ──────────────────────────────────────────────────────────
    show_trending()


if __name__ == "__main__":
    main()
