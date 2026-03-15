This system flow logic is designed to optimize performance by offloading heavy binary storage to an external service (MinIO) and expensive data processing to a background worker.

Here is the breakdown for your markdown file.

---

## 🏗️ S3 + Async Pipeline System Flow

### 1. Authorization: The Presigned URL

Instead of receiving file bytes directly, the server generates a cryptographically signed URL. This tells MinIO: "I authorize whoever holds this specific URL to upload one file within the next 60 seconds."

```python
# main.py - Phase 2
@app.post("/upload-request")
async def upload_request(body: UploadRequest):
    # Generates a key: "uploads/<random_uuid>.jpg"
    object_key = f"uploads/{uuid.uuid4().hex}.{ext}"
    
    # Offload to thread pool because boto3 is synchronous
    presigned_url = await loop.run_in_executor(
        None,
        lambda: s3_client.generate_presigned_url(
            "put_object",
            Params={"Bucket": MINIO_BUCKET, "Key": object_key, "ContentType": body.content_type},
            ExpiresIn=60
        )
    )
    return {"presigned_url": presigned_url, "object_key": object_key}

```

### 2. Execution: The Direct Client Upload

The client receives the URL and performs a `PUT` request directly to MinIO. The FastAPI server remains idle during this time, saving CPU and Memory.

```python
# client.py - Phase 3
def upload_to_minio(presigned_url, local_path, content_type):
    with open(local_path, "rb") as fh:
        file_bytes = fh.read()
    
    # The file goes directly to port 9000 (MinIO), NOT port 8000 (FastAPI)
    put_resp = requests.put(
        presigned_url,
        data=file_bytes,
        headers={"Content-Type": content_type}
    )

```

### 3. Handover: The Message Queue

Once the upload is done, the client notifies the API. The API saves metadata to PostgreSQL and hands off the heavy processing task to Valkey (Redis).

```python
# main.py - Phase 4
@app.post("/post-complete")
async def post_complete(body: PostCompleteRequest):
    # 1. Save metadata to DB
    await session.execute(text("INSERT INTO posts..."), {...})
    await session.commit()
    
    # 2. Handover to Worker via Valkey List
    message = json.dumps({"post_id": body.post_id, "caption": body.caption})
    await valkey.rpush("queue:hashtags", message)

```

### 4. Background Processing: The Worker

The worker is a separate process. It "blocks" on the queue, meaning it sleeps until data is available, then processes it without affecting the main API's response time.

```python
# worker.py - Phase 4
async def run_worker():
    while running:
        # BLPOP blocks the process until a message arrives or timeout
        result = await valkey.blpop("queue:hashtags", timeout=5)
        if result:
            _, raw_message = result
            await process_message(valkey, raw_message)

async def process_message(valkey, raw):
    payload = json.loads(raw)
    # Extract hashtags: #coffee #code -> ['coffee', 'code']
    tags = re.findall(r"#([a-zA-Z0-9_]+)", payload["caption"])
    
    # Batch update the leaderboard using a Pipeline
    async with valkey.pipeline(transaction=False) as pipe:
        for tag in tags:
            pipe.zincrby("trending:hashtags", 1, tag.lower())
        await pipe.execute()

```

---

### Summary of Benefits

* **Scalability**: You can run 10 workers on 10 different machines if hashtag volume increases.
* **Resilience**: If the worker crashes, the API remains functional and messages stay safe in Valkey.
* **Efficiency**: Compute resources are not wasted waiting for slow file uploads.

Would you like me to generate a `README.md` structure that incorporates these snippets into a professional project overview?