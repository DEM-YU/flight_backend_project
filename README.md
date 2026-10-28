# Flight Booking Backend

A flight search and seat reservation backend built with FastAPI, PostgreSQL, and Redis. Mainly about reserving seats under concurrent requests without overselling, plus cache-aside queries and JWT auth with logout via Redis.

## Tech Stack

| Technology | Role |
| :--- | :--- |
| **FastAPI** | Asynchronous web framework (Python 3.12) |
| **PostgreSQL** | Users, flights, orders |
| **Redis** | In-memory store for atomic seat locks and route cache |
| **SQLAlchemy (Async)** | Async ORM for database operations |
| **PyJWT & Bcrypt** | Password hashing and JWT generation |
| **Docker Compose** | Local container setup for PostgreSQL and Redis |

## How it works

### 1. Seat reservation

Seat checks and locking happen in Redis with a Lua script instead of the database. If the DB commit fails (connection drop, constraint error), the seat is set back to available in Redis.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API
    participant Redis
    participant DB as PostgreSQL

    Client->>API: POST /api/v1/orders/reserve {flight_id, seat_code}
    Note over API: Extract user_id from JWT
    API->>Redis: EVAL RESERVE_SEAT_SCRIPT (Lua check-and-set)
    alt Seat Not Found (-1)
        Redis-->>API: Return -1
        API-->>Client: HTTP 404 (Seat Not Found)
    else Seat Unavailable (0)
        Redis-->>API: Return 0
        API-->>Client: HTTP 409 (Seat Unavailable)
    else Seat Locked Successfully (1)
        Redis-->>API: Return 1 (Seat marked '1' in Hash)
        
        Note over API: Start PostgreSQL Transaction
        API->>DB: INSERT INTO orders (id, user_id, flight_id, seat_code, status='Pending')
        
        alt PG Commit Success
            DB-->>API: Transaction Committed
            API->>Redis: ZADD order:timeout:zset (60s timeout)
            API-->>Client: HTTP 201 Created (Order Response)
        else PG Commit Failure (Database down / exception)
            DB-->>API: error, rollback
            Note over API: roll back
            API->>Redis: HSET flight:{id}:seats {seat_code} '0' (Unlock Seat)
            API-->>Client: HTTP 500 Internal Server Error
        end
    end
```

### 2. Timeout queue

Unpaid orders expire after 60 seconds. Instead of in-process sleep tasks (lost on restart), expiry times go into a Redis sorted set (`score = now + 60s`). A worker pops due orders with a Lua script (`ZRANGEBYSCORE` + `ZREM`), cancels them in PostgreSQL and releases the seat with retries.

```mermaid
graph TD
    A[Order Created: Status = Pending] --> B["Register in Redis ZSet delay queue (score = now + 60s)"]
    B --> C["Background Worker polls ZSet atomically via Lua script"]
    C -->|Order Due & Popped| D[Fetch Order Status via isolated DB Session]
    D -->|Status is CONFIRMED/CANCELLED| E[No Action Needed - Discard]
    D -->|Status is still PENDING| F[Update Order Status to CANCELLED in DB]
    F --> G["Release Redis Lock: set seat to '0'"]
    G -->|Success| H[Lock Released Successfully]
    G -->|fails| I[retry with backoff]
    I -->|Attempt 1-3 Success| H
    I -->|retries used up| J[log ghost lock]
```

## Design Notes

### 1. Seat locking (Lua)
* `SELECT ... FOR UPDATE` under load means lock contention in the DB, and separate Redis `GET`/`SET` calls can race.
* Check-and-set runs in one Lua script:
  ```lua
  local status = redis.call('HGET', KEYS[1], ARGV[1])
  if status == false then return -1 end       -- Seat does not exist
  if status == '0' then 
      redis.call('HSET', KEYS[1], ARGV[1], '1') -- lock it
      return 1 
  else 
      return 0                                -- Already locked
  end
  ```
  This avoids race conditions and moves lock contention out of PostgreSQL.

### 2. Rolling back the Redis lock
* If the seat is locked in Redis but the PostgreSQL write fails, the seat stays locked with no order (a "ghost lock").
* If the commit fails, the transaction is rolled back and an `HSET` puts the seat back to `0`.

### 3. Flight Search Caching (Cache-Aside)
* Flight search checks Redis first, then PostgreSQL on a miss.
* TTL is 30 min plus up to ±5 min of jitter so keys don't all expire at once.
* Empty results are cached for 60s.

### 4. Auth
* Login returns an access token (15 min) and a refresh token (7 days).
* Refresh tokens are stored in Redis (`refresh_token:<token>`). Logout deletes the key, and refresh checks both the signature and that the key still exists.

### 5. Rate limiting
* Sliding window on a Redis ZSet for `/orders/reserve`.
* Counts by JWT user ID or client IP; returns 429 with `Retry-After`.

## Project Structure

```
flight_backend_project/
├── main.py          # FastAPI application, exception handlers, and lifespan
├── api.py           # Flight search and seat reservation endpoints
├── auth_api.py      # Registration, login, logout, and token refresh endpoints
├── services.py      # Reservation logic, Redis Lua scripts, and timeout worker
├── rate_limiter.py  # Sliding-window rate limiting dependency via Redis ZSet
├── models.py        # SQLAlchemy models and Pydantic schemas
├── auth.py          # Password hashing (bcrypt) and JWT utilities
├── database.py      # Database engines, session makers, and settings
├── seed.py          # Database seeder initializing flights and seats for testing
├── stress_test.py   # Concurrency test script for overselling verification
└── tests/
    ├── test_auth.py         # Authentication and token lifecycle tests
    ├── test_services.py     # Unit tests for reservation, locking, and timeout
    └── test_rate_limiter.py # Unit and integration tests for rate limiting
```

## API

| Method | Endpoint | Description | Auth Required |
| :--- | :--- | :--- | :--- |
| **POST** | `/api/v1/auth/register` | Register a new user account | None |
| **POST** | `/api/v1/auth/login` | Log in, returns access and refresh tokens | None |
| **POST** | `/api/v1/auth/logout` | Delete the refresh token in Redis | **Refresh Token** |
| **POST** | `/api/v1/auth/refresh` | Get a new access token | None |
| **GET** | `/health` | DB and Redis status | None |
| **GET** | `/api/v1/flights` | Search flights (Cache-Aside, returns `X-Cache-Status` header) | None |
| **POST** | `/api/v1/orders/reserve` | Reserve a seat (expires after 60s unpaid) | **JWT Access Token** |
| **POST** | `/api/v1/orders/{order_id}/pay` | Pay for a pending order | **JWT Access Token** |

## Local Setup

### Prerequisites
* Docker & Docker Compose
* Python 3.12+

### 1. Start Postgres and Redis
```bash
docker compose up -d
```

### 2. Set up .env
```bash
cp .env.example .env
```

### 3. Install
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 4. Seed and run
Seed a test flight with 30 seats and start the development server:
```bash
python seed.py
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```
* API docs: `http://localhost:8000/docs`

### 5. Run Tests
```bash
pytest -v
```

## Concurrency Testing

A script sends concurrent requests for one seat; exactly one should succeed:

```bash
python stress_test.py
```

**Test Flow:**
1. Logs in as `test@example.com` to get a token.
2. Sends 30 concurrent requests for seat `1A` on flight `00000000-0000-0000-0000-000000000001`.
3. Checks that exactly 1 request gets 201 and the rest get 409 or 429.

**Sample Output:**
```text
============================================================
  Seat reservation stress test
============================================================
  Server:      http://127.0.0.1:8000
  Flight ID:   00000000-0000-0000-0000-000000000001
  Seat Code:   1A
  Concurrency: 30
  Reset Seat:  No
============================================================

[1/4] Checking server availability ...
  Server is online.

[2/4] Skipping seat reset (use --reset to enable).

[3/4] Logging in as test user ...
  Login OK. Token acquired.

[4/4] Firing 30 concurrent reserve requests ...
------------------------------------------------------------
  [OK]  [01] reserved, order_id=...
  [409] [02] conflict: Seat is already reserved or unavailable.
  ...
  [429] [11] rate limited: Too many requests. Please try again later.
  ...
============================================================
  Success:      1
  Conflict:     9
  Rate Limited: 20
  Error:        0
  Exception:    0
============================================================
  PASS: exactly 1 reservation succeeded.
============================================================
```
