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
| **Redis 7** & **redis-py** | Seat locks (Lua), caching, delay queue, rate limiting |
| **PyJWT** & **Bcrypt** | Token authentication and password hashing |
| **pytest** & **pytest-asyncio** | Tests against real PostgreSQL and Redis |
| **Docker & Docker Compose** | Multi-stage image (python:3.12-slim) and local stack |

## Quick Start

### Prerequisites
* Docker and Docker Compose
* Python 3.12+ (for local host development)

### Option A: Docker Compose

Starts PostgreSQL, Redis, and the app (the app waits for both healthchecks):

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

- A Lua script checks the seat is `0` (available) and sets it to `1` (locked) in one step, so two requests can't both get the same seat.
- Why Redis and not a PG row lock: most requests for a hot seat get rejected in Redis and never reach the database. The cost is keeping two stores in sync.
- If the order insert fails, the seat is set back to `0`. If the order is saved but scheduling its timeout fails, the order is cancelled and the seat released.
- Backstop: a partial unique index on `(flight_id, seat_code)` for `Pending`/`Confirmed` orders, so a second active order for the same seat is rejected even if Redis is wrong.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API
    participant Redis
    participant DB as PostgreSQL

    Client->>API: POST /api/v1/orders/reserve {flight_id, seat_code}
    API->>Redis: EVAL RESERVE_SEAT_SCRIPT (Lua check-and-set)
    Note over API,Redis: -1 (map not cached): hydrate from PG and retry once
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
        else Duplicate active order (unique index)
            DB-->>API: Rollback
            API->>Redis: HSET flight:{id}:seats {seat_code} '1' (keep locked)
            API-->>Client: HTTP 409 (Seat Unavailable)
        else User does not exist (foreign key)
            DB-->>API: Rollback
            API->>Redis: HSET flight:{id}:seats {seat_code} '0' (release)
            API-->>Client: HTTP 401
        else Other DB error
            DB-->>API: Rollback
            API->>Redis: HSET flight:{id}:seats {seat_code} '0' (release)
            API-->>Client: HTTP 500 / 503
        end
    end
```

### 2. Pay vs. Timeout Race

- Pay, user cancel, and timeout cancel all use a conditional update (`UPDATE ... WHERE id = :id AND status = 'Pending'`) and check the rowcount. Only one of them can win.
- Pay also requires `created_at` to be within 60 seconds, so an expired order returns `409` even if the worker hasn't cancelled it yet.
- The seat is only released when the cancel actually changed a row, so a paid seat can't be reopened.
- After pay or cancel, the task is removed from the timeout queue with `ZREM`.

### 3. Timeout Queue

- Unpaid orders go into a Redis sorted set (`order:timeout:zset`) with score = now + 60s. A worker polls every second and pops due tasks with a Lua script (`ZRANGEBYSCORE` + `ZREM`), so two workers never get the same task.
- If the DB cancel fails, the task is re-queued with a 5s delay, up to 3 times. After that it goes to a dead-letter set (`order:timeout:dead`).
- On shutdown, tasks already popped but not processed are put back in the queue.
- The queue only lives in Redis, so the worker also scans the DB at startup and every 60s and cancels `Pending` orders older than 90s (60s timeout + 30s grace). This covers dead-lettered tasks, lost Redis data, and orders whose task was never queued.
- Releasing a seat in Redis is retried 3 times with a 1s then 2s wait (`release_seat_with_retry`). If it still fails, it's logged for manual cleanup.
- No in-memory timers, so nothing is lost on restart. Cancellation can be up to ~1s late.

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
    F -->|Failure| H["Retry up to 3 times (1s, 2s)"]
```

### 4. Caching

- Flight search results are cached in Redis for 30 minutes ± 5 minutes of random jitter, so keys don't all expire together. Empty results are cached for 60s so new flights show up quickly.
- Seat maps are Redis hashes (TTL 7200s), rebuilt from PostgreSQL when missing. Seats with a `Pending` or `Confirmed` order are marked locked.
- The rebuild uses `HSETNX`, so it can't overwrite a lock that a reservation wrote while the rebuild was running.
- No mutex around the rebuild: many requests for an uncached flight all query PostgreSQL until the key exists.

### 5. Auth and Rate Limiting

- Access tokens last 15 minutes. Refresh tokens are stored in Redis for 7 days; logout deletes them.
- Sliding-window rate limiter on a Redis sorted set:
  - `/orders/reserve`: 10 requests per 10s
  - `/auth/register` and `/auth/login`: 5 requests per 60s per IP
  - `/auth/login`: also 10 attempts per 15 min per email
- `/orders/reserve` counts by user ID from the JWT; the auth endpoints always count by client IP and ignore any token (`ProxyHeadersMiddleware` only trusts `X-Forwarded-For` from configured proxies).

## Testing

- Integration tests run against real PostgreSQL 15 and Redis 7; unit tests cover config validation, password hashing, JWT, and client ID parsing.
- Each test runs inside an outer transaction with savepoints that roll back afterwards. Redis tests use db 15.
- GitHub Actions runs the same setup on every push and pull request.

### Concurrency Benchmark Results

Measured locally on an M4 Mac, one uvicorn worker, no `--reload`. To reproduce, start the server and seed data (Option B), then run:

```bash
python stress_test.py -m flash-sale   # modes: regular, extreme, flash-sale, pool-exhaust, breakdown
```

The script signs its own tokens with `JWT_SECRET_KEY`, so it must use the same `.env` as the server. Before each run it deletes existing orders on the test flight (only the target seat in single-seat modes) and resets those seats in Redis.

| Mode | Requests | 201 | 409 | 503 | Timeout | P50 (ms) | P99 (ms) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **regular** (50 users, 1 seat) | 50 | 1 | 49 | 0 | 0 | 16.6 | 20.9 |
| **extreme** (1,000 users, 1 seat) | 1,000 | 1 | 999 | 0 | 0 | 367.5 | 402.5 |
| **flash-sale** (1,000 users, 50 seats) | 1,000 | 50 | 950 | 0 | 0 | 771.7 | 891.6 |
| **pool-exhaust** (60 users, 60 seats) | 60 | 60 | 0 | 0 | 0 | 257.2 | 361.3 |
| **breakdown** (3,000 users, 1 seat) | 3,000 | 0 | 686 | 1,000 | 1,314 | 1,489.6 | 1,501.2 |

- Each mode was run once; numbers vary between runs.
- Single-seat runs: exactly 1 success, the rest rejected in Redis. Flash-sale: all 50 seats sold, 0 duplicate orders in PostgreSQL.
- Breakdown (1.5s client timeout): 1,314 timeouts, and 1,000 503s once requests went past `REDIS_MAX_CONNECTIONS=2000`. This is roughly where one worker process tops out. The 0 in the 201 column most likely means the one seat was reserved on the server, but the response arrived after the client timeout and was counted as a timeout.

## Known Limitations

1. **Crashes between steps.** If the process is killed after locking the seat in Redis but before the order commits, the seat stays locked until the seat map TTL (7200s) expires. If it's killed after the commit but before the timeout task is queued, the order stays `Pending` until the reconcile sweep cancels it (once it's older than 90s; the sweep runs every 60s). The same sweep covers the small gap where the worker is cancelled right after popping a batch from the queue.
2. **Ghost lock after a cache rebuild.** If a rebuild reads an order as `Pending` and the order is cancelled before the rebuild writes to Redis, the cancel finds no key and skips the release, then the rebuild writes the seat as locked. The seat stays locked until the TTL (up to 7200s) expires. The window is a few milliseconds on a cache miss.
3. **No per-user order limit.** One account can keep holding seats, up to about 60 per minute within the rate limit. A real system would cap active orders per user per flight.
4. **Seed data has no TTL.** `seed.py` and `stress_test.py` write seat maps without an expiry, so a ghost lock on those flights won't clear by itself. Seat maps built at runtime do have a TTL.
5. **Worker runs in the API process.** The timeout worker is an `asyncio` task inside the web server. Running several instances is safe (atomic dequeue), but the worker can't be scaled or monitored separately.
6. **No migrations.** Tables and the partial unique index are created at startup; no Alembic.
7. **No mutex on seat map rebuilds.** See Caching above.
8. **Compose is for local development only.** PostgreSQL and Redis ports are published, Redis has no password, and `/health` returns raw error messages.
