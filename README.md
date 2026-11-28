# Flight Booking Backend

[![CI](https://github.com/DEM-YU/flight_backend_project/actions/workflows/ci.yml/badge.svg)](https://github.com/DEM-YU/flight_backend_project/actions/workflows/ci.yml)

A flight seat reservation backend built with FastAPI, PostgreSQL, and Redis. It models concurrent seat locking, cache-aside queries, and asynchronous order expiration.

## Scope

This project models the seat reservation and locking step of flight booking, where each seat is a mutually exclusive resource. Real airlines usually track inventory per fare class and assign seat numbers at check-in. Here every seat is locked on its own to keep the concurrency problem simple. It's not a full ticketing system.

## Tech Stack

| Technology | Role |
| :--- | :--- |
| **FastAPI** (0.111.0) | Asynchronous web framework |
| **PostgreSQL 15** & **asyncpg** | Relational database with async driver |
| **SQLAlchemy 2.0** (Async) | Object-relational mapping and schema definitions |
| **Redis 7** & **redis-py** | Seat locks (Lua), caching, delay queue |
| **PyJWT** & **Bcrypt** | Token authentication and password hashing |
| **pytest** & **pytest-asyncio** | Tests against real PostgreSQL and Redis |
| **Docker & Docker Compose** | Multi-stage image (python:3.12-slim) and local stack |

## Quick Start

### Prerequisites
* Docker and Docker Compose
* Python 3.12+ (for local host development)

### Option A: Docker Compose

Starts PostgreSQL, Redis and the app (the app waits for both healthchecks):

```bash
# 1. .env; JWT_SECRET_KEY has no default
#    (compose refuses to start without it, the app rejects keys shorter than 32 chars)
cp .env.example .env
echo "JWT_SECRET_KEY=$(openssl rand -hex 32)" >> .env

# 2. start everything
docker compose up -d

# 3. seed a flight, seats and test users
docker compose exec app python seed.py
```

* API docs: `http://localhost:8000/docs`
* Health check: `http://localhost:8000/health`

### Option B: Run locally

App on your machine, only Postgres and Redis in Docker:

#### 1. Start Postgres and Redis
```bash
docker compose up -d postgres redis
```

#### 2. Set up .env
```bash
cp .env.example .env
echo "JWT_SECRET_KEY=$(openssl rand -hex 32)" >> .env
```

#### 3. Install
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

#### 4. Seed data
Populate the database with a flight, 100 seats, and 1,000 user accounts:
```bash
python seed.py
```

#### 5. Run the server
```bash
uvicorn main:app --port 8000 --reload
```

#### 6. Run tests
```bash
pytest -v
```

## API Overview

| Method | Path | Auth Required | Description |
| :--- | :--- | :--- | :--- |
| **POST** | `/api/v1/auth/register` | None | Register a new user with email and password |
| **POST** | `/api/v1/auth/login` | None | Log in, returns access and refresh tokens |
| **POST** | `/api/v1/auth/refresh` | Refresh Token | Get a new access token |
| **POST** | `/api/v1/auth/logout` | Refresh Token | Invalidate the refresh token in Redis |
| **GET** | `/health` | None | DB and Redis status |
| **GET** | `/api/v1/flights` | None | Search flights by departure, arrival, and travel date |
| **GET** | `/api/v1/flights/{flight_id}/seats` | None | Seat map with availability |
| **POST** | `/api/v1/orders/reserve` | JWT Access Token | Reserve a seat (expires after 60s unpaid) |
| **POST** | `/api/v1/orders/{order_id}/pay` | JWT Access Token | Pay for a pending order |
| **POST** | `/api/v1/orders/{order_id}/cancel` | JWT Access Token | Cancel a pending order and free the seat |

## Design Notes

### 1. Seat Locking
Seat checks and locking run in a Redis Lua script that checks the seat is `0` and sets it to `1` in one round-trip, so conflicting requests are rejected before they reach PostgreSQL. If the order insert fails, the seat is set back to `0`. If the order is saved but scheduling its timeout fails, the order is cancelled and the seat released. As a backstop, a partial unique index on `(flight_id, seat_code)` for `Pending`/`Confirmed` orders rejects a second active order if Redis is ever wrong.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API
    participant Redis
    participant DB as PostgreSQL

    Client->>API: POST /api/v1/orders/reserve {flight_id, seat_code}
    API->>Redis: EVAL RESERVE_SEAT_SCRIPT (Lua check-and-set)
    alt Seat Not Found (-1)
        Redis-->>API: Return -1
        API-->>Client: HTTP 404 (Seat Not Found)
    else Seat Unavailable (0)
        Redis-->>API: Return 0
        API-->>Client: HTTP 409 (Seat Unavailable)
    else Seat Locked Successfully (1)
        Redis-->>API: Return 1
        API->>DB: INSERT INTO orders (status='Pending')
        alt PG Commit Success
            DB-->>API: Committed
            API->>Redis: ZADD order:timeout:zset (60s timeout)
            alt ZADD Success
                Redis-->>API: Enqueued
                API-->>Client: HTTP 201 Created
            else ZADD Failure
                API->>DB: UPDATE orders SET status='Cancelled' (cancel)
                API->>Redis: HSET flight:{id}:seats {seat_code} '0' (release)
                API-->>Client: HTTP 500 (Internal Server Error)
            end
        else PG Commit Failure (Exception / Duplicate)
            DB-->>API: Rollback
            API->>Redis: HSET flight:{id}:seats {seat_code} '0' (release)
            API-->>Client: HTTP 409 or 500
        end
    end
```

### 2. Pay vs. cancel
Pay, timeout cancel and user cancel all run a conditional update (`UPDATE orders SET status = ... WHERE id = :id AND status = 'Pending'`) and check the rowcount, so only one of them can win. Pay also requires `created_at` within 60 seconds, so an expired order gets `409` even if the worker hasn't cancelled it yet. The worker only releases the seat if its update changed a row, so a paid seat can't be reopened. User cancel also removes the task from the timeout queue and releases the seat with three retries (`release_seat_with_retry`). After a successful payment the seat is set to locked in Redis and the task is removed from the queue with `ZREM`.

### 3. Timeout Delay Queue
Unpaid orders go into a Redis sorted set (`order:timeout:zset`) with score = now + 60s. A worker polls it and pops due tasks with a Lua script (`ZRANGEBYSCORE` + `ZREM`), so two workers never get the same task. If the DB cancel fails, the task is re-queued with a 5s delay, up to three times, then moved to a dead-letter set (`order:timeout:dead`). On shutdown, tasks already popped are put back. Since the queue only lives in Redis, the worker also sweeps the DB at startup and every 60s and cancels `Pending` orders older than the timeout plus 30s, which covers dead-lettered tasks, lost Redis data and orders whose task was never queued. Releasing a seat is retried three times (1s, then 2s, `release_seat_with_retry`) before it's logged for manual cleanup. No in-memory timers, so nothing is lost on restart; cancellation can be up to ~1s late.

```mermaid
graph TD
    A[Order Created: Status = Pending] --> B["Add to Redis ZSet with score = now + 60s"]
    B --> C["Background worker polls ZSet atomically via Lua"]
    C -->|Due Task Popped| D["Execute conditional update: UPDATE orders SET status='Cancelled' WHERE id=:id AND status='Pending'"]
    D -->|DB Exception: transient error| I["Re-queue to Redis ZSet with 5s delay: max 3 retries"]
    I --> B
    I -->|Retries exhausted| J["Move to dead-letter ZSet: order:timeout:dead"]
    K["Reconcile sweep: startup + every 60s"] -->|"Pending AND created_at < now - 90s"| D
    D -->|rowcount == 0: already paid or cancelled| E[Discard - Skip seat release]
    D -->|rowcount == 1: cancelled successfully| F["Release Redis seat lock: HSET status=0"]
    F -->|Success| G[Seat released to available]
    F -->|Failure| H[Retry with backoff up to 3 times]
```

### 4. Query Caching
Flight search results are cached in Redis as JSON for 30 minutes plus up to 5 minutes of random jitter, so cached flights don't all expire together. Empty results are cached for 60s so new flights still show up within a minute. Seat maps are Redis hashes, loaded from PostgreSQL when missing. The load marks seats with `Pending` or `Confirmed` orders as locked, and uses an `HSETNX` Lua script so it can't overwrite a lock written while it was running. There's no mutex, so an uncached flight under a spike sends many queries to PostgreSQL until the key exists.

### 5. Authentication and Rate Limiting
Access tokens last 15 minutes; refresh tokens are kept in Redis for 7 days and logout deletes them, so a logged-out refresh token can't be used even before it expires. `/orders/reserve` has a sliding-window rate limiter on a Redis sorted set. It counts by user ID from the JWT, or by client IP (via `ProxyHeadersMiddleware` behind trusted proxies) for anonymous calls.

## Testing

Integration tests run against real PostgreSQL 15 and Redis 7; unit tests cover config validation, password hashing, JWT and client ID parsing. Each test runs inside an outer transaction with savepoints that roll back afterwards, and Redis tests use db 15. GitHub Actions runs the same setup on every push and pull request.

### Concurrency Benchmark Results

Measured locally on an M4 Mac, one uvicorn worker, no `--reload`:

| Mode | Requests | 201 | 409 | 503 | Timeout | P50 (ms) | P99 (ms) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **regular** (50 users, 1 seat) | 50 | 1 | 49 | 0 | 0 | 16.6 | 20.9 |
| **extreme** (1,000 users, 1 seat) | 1,000 | 1 | 999 | 0 | 0 | 367.5 | 402.5 |
| **flash-sale** (1,000 users, 50 seats) | 1,000 | 50 | 950 | 0 | 0 | 771.7 | 891.6 |
| **pool-exhaust** (60 users, 60 seats) | 60 | 60 | 0 | 0 | 0 | 257.2 | 361.3 |
| **breakdown** (3,000 users, 1 seat) | 3,000 | 0 | 686 | 1,000 | 1,314 | 1,489.6 | 1,501.2 |

Each mode was run once locally; numbers vary between runs. Single-seat runs (`regular`, `extreme`): exactly 1 success, the rest rejected in Redis. `flash-sale`: all 50 seats sold, 0 duplicate orders in PostgreSQL. `breakdown` (1.5s client timeout): 1,314 timeouts and 1,000 503s, which is about where one worker process tops out.

## Known Limitations

1. **Crashes between steps.** If the process is killed after locking in Redis but before the commit, the seat stays locked with no order. If it's killed after the commit but before the timeout task is queued, the order stays `Pending` until the reconcile sweep cancels it (at startup and every 60s, once it's older than 90s). A Redis lock with no order isn't reconciled; it stays until the seat map TTL (`SEAT_MAP_CACHE_TTL`, 7200s) expires.
2. **Worker runs in the API process.** It's an `asyncio` task in the web server. Several instances are safe (atomic dequeue), but it can't be scaled or monitored separately.
3. **No migrations.** Tables and the partial unique index are created at startup; no Alembic.
4. **No mutex on seat map rebuilds.** The rebuild uses `HSETNX` so it won't overwrite locks, but there's no singleflight: a spike on an uncached flight sends many queries to PostgreSQL until the key exists.
