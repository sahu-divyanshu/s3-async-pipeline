"""
main.py — FastAPI application
Phases 2 & 4: Presigned URL API + Post-Complete endpoint
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [%(name)s]  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline.api")

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────
POSTGRES_DSN   = "postgresql+asyncpg://pipeline_user:pipeline_pass@localhost:5433/pipeline_db"
VALKEY_URL     = "redis://localhost:6380/0"

MINIO_ENDPOINT        = "http://localhost:9000"
MINIO_ACCESS_KEY      = "minioadmin"
MINIO_SECRET_KEY      = "minioadmin"
MINIO_BUCKET          = "user-uploads"
PRESIGNED_EXPIRY_SECS = 60

HASHTAG_QUEUE     = "queue:hashtags"
HASHTAG_SORTED_SET = "trending:hashtags"

# ─────────────────────────────────────────────────────────────────────────────
# PostgreSQL engine + session factory
# ─────────────────────────────────────────────────────────────────────────────
engine = create_async_engine(
    POSTGRES_DSN,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,
    echo=False,
)
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
)

DDL = """
CREATE TABLE IF NOT EXISTS posts (
    id         TEXT         PRIMARY KEY,
    caption    TEXT         NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
"""

# ─────────────────────────────────────────────────────────────────────────────
# MinIO / S3 client (boto3)
# boto3 is synchronous; we call it from a thread pool via run_in_executor
# to avoid blocking the asyncio event loop.
# ─────────────────────────────────────────────────────────────────────────────
s3_client = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",   # required by boto3, ignored by MinIO
)

# ─────────────────────────────────────────────────────────────────────────────
# Valkey (Redis-compatible) async client
# ─────────────────────────────────────────────────────────────────────────────
valkey: Redis | None = None


# ─────────────────────────────────────────────────────────────────────────────
# Pydantic models
# ─────────────────────────────────────────────────────────────────────────────
class UploadRequest(BaseModel):
    filename:     str = Field(..., min_length=1, max_length=256,
                              examples=["photo.jpg"])
    content_type: str = Field(..., examples=["image/jpeg"])


class UploadResponse(BaseModel):
    presigned_url: str
    object_key:    str
    expires_in:    int   # seconds


class PostCompleteRequest(BaseModel):
    post_id: str = Field(..., min_length=1, examples=["post-abc-123"])
    caption: str = Field(..., examples=["Sunset at the beach #sunset #ocean"])


class PostCompleteResponse(BaseModel):
    status:    str
    post_id:   str
    queued_to: str


# ─────────────────────────────────────────────────────────────────────────────
# App lifespan
# ─────────────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    global valkey

    # PostgreSQL — run DDL
    log.info("Running DDL on PostgreSQL...")
    async with engine.begin() as conn:
        await conn.execute(text(DDL))
    log.info("Table 'posts' ready.")

    # Valkey
    log.info("Connecting to Valkey at %s...", VALKEY_URL)
    valkey = Redis.from_url(VALKEY_URL, decode_responses=True)
    await valkey.ping()
    log.info("Valkey connected.")

    # Verify MinIO bucket exists
    try:
        s3_client.head_bucket(Bucket=MINIO_BUCKET)
        log.info("MinIO bucket '%s' confirmed.", MINIO_BUCKET)
    except ClientError as exc:
        log.warning("MinIO bucket check failed: %s — ensure minio-init has run.", exc)

    log.info("Pipeline API ready.")
    yield

    # Shutdown
    await valkey.aclose()
    await engine.dispose()
    log.info("Connections closed.")


# ─────────────────────────────────────────────────────────────────────────────
# FastAPI app
# ─────────────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="S3 Upload + Async Processing Pipeline",
    version="1.0.0",
    lifespan=lifespan,
)


# ─────────────────────────────────────────────────────────────────────────────
# Phase 2 — POST /upload-request
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/upload-request", response_model=UploadResponse, status_code=201)
async def upload_request(body: UploadRequest):
    """
    Generate a MinIO presigned PutObject URL.

    The client receives a URL it uses to PUT the file directly to MinIO.
    File bytes never pass through this server.
    """
    ext = body.filename.rsplit(".", 1)[-1] if "." in body.filename else "bin"
    object_key = f"uploads/{uuid.uuid4().hex}.{ext}"

    log.info("Generating presigned URL | key=%s content_type=%s",
             object_key, body.content_type)

    loop = asyncio.get_running_loop()
    try:
        presigned_url = await loop.run_in_executor(
            None,
            lambda: s3_client.generate_presigned_url(
                "put_object",
                Params={
                    "Bucket":      MINIO_BUCKET,
                    "Key":         object_key,
                    "ContentType": body.content_type,
                },
                ExpiresIn=PRESIGNED_EXPIRY_SECS,
            ),
        )
    except ClientError as exc:
        log.exception("boto3 presigned URL generation failed: %s", exc)
        raise HTTPException(status_code=502, detail="Could not generate upload URL")

    log.info("Presigned URL generated | key=%s expires_in=%ds",
             object_key, PRESIGNED_EXPIRY_SECS)

    return UploadResponse(
        presigned_url=presigned_url,
        object_key=object_key,
        expires_in=PRESIGNED_EXPIRY_SECS,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Phase 4 — POST /post-complete
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/post-complete", response_model=PostCompleteResponse, status_code=202)
async def post_complete(body: PostCompleteRequest):
    """
    1. Persist the post to PostgreSQL.
    2. Push a job message to Valkey list 'queue:hashtags'.

    Returns immediately (202 Accepted).
    Hashtag extraction happens asynchronously in worker.py.
    """
    now = datetime.now(timezone.utc)

    # ── Write to PostgreSQL ───────────────────────────────────────────────────
    log.info("Writing post to DB | post_id=%s", body.post_id)
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(
                text("INSERT INTO posts (id, caption, created_at) "
                     "VALUES (:id, :caption, :created_at) "
                     "ON CONFLICT (id) DO UPDATE SET caption = EXCLUDED.caption"),
                {"id": body.post_id, "caption": body.caption, "created_at": now},
            )
            await session.commit()
    except Exception as exc:
        log.exception("DB write failed for post_id=%s: %s", body.post_id, exc)
        raise HTTPException(status_code=500, detail="Database error")

    log.info("Post saved to DB | post_id=%s", body.post_id)

    # ── Push to Valkey queue ──────────────────────────────────────────────────
    message = json.dumps({"post_id": body.post_id, "caption": body.caption})
    await valkey.rpush(HASHTAG_QUEUE, message)

    log.info("Job enqueued | post_id=%s queue=%s", body.post_id, HASHTAG_QUEUE)

    return PostCompleteResponse(
        status="accepted",
        post_id=body.post_id,
        queued_to=HASHTAG_QUEUE,
    )


# ─────────────────────────────────────────────────────────────────────────────
# GET /health
# ─────────────────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    checks = {}

    # Valkey
    try:
        await valkey.ping()
        checks["valkey"] = "ok"
    except Exception as exc:
        checks["valkey"] = f"error: {exc}"

    # PostgreSQL
    try:
        async with AsyncSessionLocal() as session:
            count = (await session.execute(text("SELECT COUNT(*) FROM posts"))).scalar()
        checks["postgres"] = f"ok (posts={count})"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"

    # Valkey queue depth
    try:
        depth = await valkey.llen(HASHTAG_QUEUE)
        checks["queue_depth"] = depth
    except Exception:
        checks["queue_depth"] = "unknown"

    # Top trending hashtags
    try:
        top = await valkey.zrevrange(HASHTAG_SORTED_SET, 0, 4, withscores=True)
        checks["top_hashtags"] = [{"tag": t, "score": int(s)} for t, s in top]
    except Exception:
        checks["top_hashtags"] = []

    return checks
