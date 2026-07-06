# Flight Booking Backend

A flight booking backend with FastAPI, PostgreSQL and Redis, built to try out preventing overselling under concurrent requests.

## Design Notes

### 1. Seat locking
- **Lua lock:** reservations use one Lua script (`HGET` + `HSET`) instead of DB row locks or `WATCH/MULTI`, so there's no gap between check and set.
- **Rollback:** Redis is written first; if the PostgreSQL transaction fails, the seat is set back to available.

### 2. Caching
- **Cache jitter:** flight search is cache-aside with a random ±300s added to the TTL.
- **Empty results:** cached for 60s so repeated lookups for missing routes don't hit the DB.

### 3. Order timeout
- **Timeout:** unpaid orders are cancelled by a FastAPI `BackgroundTasks` job after 60s, using its own `AsyncSession`.
- **Seat release retry:** releasing the seat after a cancel retries with backoff, then logs `CRITICAL` if it still fails.

## Quick Start

```bash
docker compose up -d
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python seed.py
uvicorn main:app --host 0.0.0.0 --port 8080
```

## Load Test

```bash
python stress_test.py
```
Expected: 1 request gets 201, the rest get 409.
