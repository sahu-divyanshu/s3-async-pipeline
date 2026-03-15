# S3 Direct Upload & Async Processing Pipeline

This project demonstrates a high-performance system design for handling file uploads and background data processing.

## 🏗️ Architecture
- **Direct S3 Upload**: Clients receive a Presigned URL from the API and upload binary data directly to MinIO, bypassing the application server.
- **Asynchronous Handover**: The API persists metadata to PostgreSQL and enqueues a processing job in Valkey (Redis).
- **Background Worker**: A dedicated worker process consumes jobs, extracts hashtags via Regex, and maintains a real-time leaderboard in a Redis Sorted Set.

## 🚀 Getting Started

1. **Start Infrastructure**:
   `docker compose up -d`
   
2. **Setup Python Environment**:
   `python -m venv .venv && source .venv/bin/activate`
   `pip install -r requirements.txt`

3. **Run the Services**:
   - API: `uvicorn main:app --reload`
   - Worker: `python worker.py`
   - Client Demo: `python client.py`
