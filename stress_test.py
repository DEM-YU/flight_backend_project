"""
Stress test script for flight seat reservation.
Test concurrent bookings with real user accounts and JWT tokens.

Modes:
  1. regular:      50 users rush to buy the exact same seat (test redis lua lock).
  2. extreme:      1,000 users send requests at the same time (check event loop and pool limit).
  3. pool-exhaust: 60 users reserve 60 different seats at once (test postgres connection pool).
  4. flash-sale:   1,000 users compete for 50 seats.
  5. breakdown:    3,000 users stress test to see where it breaks.
"""

import argparse
import asyncio
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from typing import List

import aiohttp
from sqlalchemy import delete

from auth import create_access_token
from database import AsyncSessionLocal, settings
from models import Order, SeatState

# Defaults
BASE_URL = "http://127.0.0.1:8000"
FLIGHT_ID = "00000000-0000-0000-0000-000000000001"
DEFAULT_PASSWORD = "password123"


@dataclass
class RequestResult:
    idx: int
    user_email: str
    seat_code: str
    status_code: int
    duration_ms: float
    category: str
    detail: str


async def check_server(base_url: str = BASE_URL) -> bool:
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"{base_url}/health", timeout=aiohttp.ClientTimeout(total=3)) as r:
                return r.status in (200, 503)
    except Exception:
        return False


async def verify_http_login(session: aiohttp.ClientSession, base_url: str) -> bool:
    # try to login user 1 to see if backend and seed data are ready
    payload = {"email": "user_0001@example.com", "password": DEFAULT_PASSWORD}
    try:
        async with session.post(f"{base_url}/api/v1/auth/login", json=payload, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status == 200:
                body = await resp.json()
                return "access_token" in body
            return False
    except Exception:
        return False


def get_user_token(user_idx: int) -> tuple[str, str]:
    # generate token for test user from seed data
    user_id = uuid.UUID(f"00000000-0000-0000-0001-{user_idx:012d}")
    email = f"user_{user_idx:04d}@example.com"
    token = create_access_token(user_id)
    return email, token


async def reset_environment(flight_id: str, reset_all_seats: bool = True, single_seat: str | None = None) -> None:
    # clean db orders and reset redis seat status before testing
    import redis.asyncio as aioredis

    # step 1: clear postgres orders
    try:
        async with AsyncSessionLocal() as db:
            if reset_all_seats or single_seat is None:
                await db.execute(delete(Order).where(Order.flight_id == uuid.UUID(flight_id)))
            else:
                await db.execute(delete(Order).where(Order.flight_id == uuid.UUID(flight_id), Order.seat_code == single_seat))
            await db.commit()
    except Exception as e:
        print(f"  [RESET WARN] Could not clear PostgreSQL orders: {e}")

    # step 2: reset redis seat map back to 0 (available)
    try:
        r = aioredis.Redis.from_url(settings.REDIS_URL, decode_responses=True)
        key = f"flight:{flight_id}:seats"
        if reset_all_seats or single_seat is None:
            mapping = {f"{i}A": SeatState.AVAILABLE for i in range(1, 101)}
            await r.hset(key, mapping=mapping)
            print("  [RESET] Reset all 100 seats in Redis -> available (0)")
        else:
            await r.hset(key, single_seat, SeatState.AVAILABLE)
            print(f"  [RESET] Reset seat {single_seat} in Redis -> available (0)")
        await r.aclose()
    except Exception as e:
        print(f"  [RESET WARN] Could not reset Redis seats: {e}")


async def reserve_call(
    session: aiohttp.ClientSession,
    idx: int,
    user_email: str,
    token: str,
    flight_id: str,
    seat_code: str,
    base_url: str,
    timeout_sec: float,
) -> RequestResult:
    url = f"{base_url}/api/v1/orders/reserve"
    headers = {"Authorization": f"Bearer {token}"}
    payload = {"flight_id": flight_id, "seat_code": seat_code}

    t0 = time.perf_counter()
    try:
        async with session.post(url, json=payload, headers=headers, timeout=aiohttp.ClientTimeout(total=timeout_sec)) as resp:
            dur = (time.perf_counter() - t0) * 1000.0
            status = resp.status
            try:
                body = await resp.json(content_type=None)
                detail = body.get("detail", "") if isinstance(body, dict) else str(body)
            except Exception:
                detail = await resp.text()

            if status == 201:
                return RequestResult(idx, user_email, seat_code, 201, dur, "success", f"Reserved: order_id={body.get('id', '')}")
            elif status == 409:
                return RequestResult(idx, user_email, seat_code, 409, dur, "conflict", detail)
            elif status == 429:
                return RequestResult(idx, user_email, seat_code, 429, dur, "rate_limited", detail)
            elif status == 503:
                return RequestResult(idx, user_email, seat_code, 503, dur, "service_unavailable", detail)
            elif status == 500:
                return RequestResult(idx, user_email, seat_code, 500, dur, "server_error", detail)
            else:
                return RequestResult(idx, user_email, seat_code, status, dur, "other_error", detail)

    except asyncio.TimeoutError:
        dur = (time.perf_counter() - t0) * 1000.0
        return RequestResult(idx, user_email, seat_code, 0, dur, "timeout", f"Client timeout after {timeout_sec}s")
    except Exception as exc:
        dur = (time.perf_counter() - t0) * 1000.0
        return RequestResult(idx, user_email, seat_code, 0, dur, "connection_error", str(exc))


def print_percentiles(durations: List[float]) -> None:
    if not durations:
        return
    sorted_d = sorted(durations)
    n = len(sorted_d)
    min_val = sorted_d[0]
    p50 = sorted_d[int(n * 0.50)]
    p90 = sorted_d[min(int(n * 0.90), n - 1)]
    p95 = sorted_d[min(int(n * 0.95), n - 1)]
    p99 = sorted_d[min(int(n * 0.99), n - 1)]
    max_val = sorted_d[-1]
    avg = sum(sorted_d) / n

    print("  Latency Distribution (ms):")
    print(f"    Min:  {min_val:6.2f} ms | P50:  {p50:6.2f} ms | P90:  {p90:6.2f} ms")
    print(f"    P95:  {p95:6.2f} ms | P99:  {p99:6.2f} ms | Max:  {max_val:6.2f} ms | Avg: {avg:6.2f} ms")


async def run_benchmark(
    mode: str,
    concurrency: int,
    seat_code: str,
    flight_id: str,
    base_url: str,
    timeout_sec: float,
) -> None:
    print("=" * 70)
    print("  Flight booking stress test")
    print("=" * 70)
    print(f"  Target Server:  {base_url}")
    print(f"  Test Mode:      {mode.upper()}")
    print(f"  Concurrency:    {concurrency} distinct users")
    print(f"  Flight UUID:    {flight_id}")
    if mode == "pool-exhaust":
        print(f"  Target Seats:   1A through {concurrency}A (one seat per user)")
    else:
        print(f"  Target Seat:    {seat_code} (everyone on one seat)")
    print("=" * 70)

    # step 1: check if server is running
    print("\nchecking server ...")
    if not await check_server(base_url):
        print(f"  ERROR: Backend server not reachable at {base_url}")
        print("  Please start the server first in another terminal:")
        print("    uvicorn main:app --reload")
        sys.exit(1)
    print("  ok")

    # step 2: test login to make sure seed data is ready
    print("\nchecking login ...")
    async with aiohttp.ClientSession() as s:
        auth_ok = await verify_http_login(s, base_url)
    if not auth_ok:
        print("  WARNING: Could not log in via HTTP. Seed data may be missing.")
        print("  Please run: python seed.py")
    else:
        print("  login ok")

    # step 3: reset test environment
    print("\nresetting seats and old orders ...")
    if mode in ("pool-exhaust", "flash-sale"):
        await reset_environment(flight_id, reset_all_seats=True)
    else:
        await reset_environment(flight_id, reset_all_seats=False, single_seat=seat_code)

    # step 4: generate jwt tokens for test users
    print(f"\ncreating {concurrency} tokens ...")
    user_pool = [get_user_token(((i - 1) % 1000) + 1) for i in range(1, concurrency + 1)]
    print(f"  {len(user_pool)} tokens ready")

    # step 5: send concurrent requests
    print(f"\nsending {concurrency} requests to {base_url} ...")
    t_start = time.perf_counter()

    connector = aiohttp.TCPConnector(limit=max(concurrency, 100), force_close=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        if mode == "pool-exhaust":
            # each user reserves a different seat to stress test postgres connection pool
            tasks = [
                reserve_call(session, i, user_pool[i - 1][0], user_pool[i - 1][1], flight_id, f"{i}A", base_url, timeout_sec)
                for i in range(1, concurrency + 1)
            ]
        elif mode == "flash-sale":
            # 50 seats available, many users compete for them
            seats = [f"{s}A" for s in range(1, 51)]
            tasks = [
                reserve_call(
                    session,
                    i,
                    user_pool[i - 1][0],
                    user_pool[i - 1][1],
                    flight_id,
                    seats[(i - 1) % len(seats)],
                    base_url,
                    timeout_sec,
                )
                for i in range(1, concurrency + 1)
            ]
        else:
            # all users fight for the exact same seat
            tasks = [
                reserve_call(session, i, user_pool[i - 1][0], user_pool[i - 1][1], flight_id, seat_code, base_url, timeout_sec)
                for i in range(1, concurrency + 1)
            ]
        results: List[RequestResult] = await asyncio.gather(*tasks)

    t_total = time.perf_counter() - t_start
    rps = concurrency / t_total if t_total > 0 else 0

    # step 6: count results and print summary
    categories = Counter(r.category for r in results)
    durations = [r.duration_ms for r in results]

    print("\n" + "=" * 70)
    print("  Results")
    print("=" * 70)
    print(f"  Total Requests:       {concurrency}")
    print(f"  Total Wall Time:      {t_total:.3f} s")
    print(f"  Throughput (RPS):     {rps:.1f} req/sec")
    print("-" * 70)
    print(f"  HTTP 201 (Reserved):         {categories['success']:4d}")
    print(f"  HTTP 409 (Conflict):         {categories['conflict']:4d}")
    print(f"  HTTP 429 (Rate Limit):       {categories['rate_limited']:4d}")
    print(f"  HTTP 503 (Unavailable):      {categories['service_unavailable']:4d}")
    print(f"  HTTP 500 (Server Error):     {categories['server_error']:4d}")
    print(f"  Timeout (> {timeout_sec}s):            {categories['timeout']:4d}")
    print(f"  Connection Errors:           {categories['connection_error']:4d}")
    print("-" * 70)
    print_percentiles(durations)
    print("=" * 70)

    # step 7: print breakdown by mode
    print(f"\n  Result Breakdown ({mode}):")
    if mode == "regular":
        print(f"    Reserved (201):   {categories['success']}")
        print(f"    Conflict (409):   {categories['conflict']}")
        print(f"    Rate limit (429): {categories['rate_limited']}")
        print(f"    Server error:     {categories['server_error'] + categories['service_unavailable']}")

    elif mode == "extreme":
        print(f"    Reserved (201):   {categories['success']}")
        print(f"    Conflict (409):   {categories['conflict']}")
        if categories["service_unavailable"] > 0:
            print(f"    503 Unavailable:  {categories['service_unavailable']}")
        if categories["timeout"] > 0:
            print(f"    Timeouts:         {categories['timeout']}")
        if categories["connection_error"] > 0:
            print(f"    Socket Drops:     {categories['connection_error']}")

    elif mode == "flash-sale":
        print(f"    Reserved (201):   {categories['success']}")
        print(f"    Conflict (409):   {categories['conflict']}")
        from sqlalchemy import select, func
        async with AsyncSessionLocal() as db:
            db_order_count = (await db.execute(select(func.count(Order.id)).where(Order.flight_id == uuid.UUID(flight_id)))).scalar_one()
        print(f"    DB Orders:        {db_order_count}")

    elif mode == "breakdown":
        print(f"    Success:          {categories['success']}")
        print(f"    Timeouts:         {categories['timeout']}")
        print(f"    503 Unavailable:  {categories['service_unavailable']}")
        print(f"    Socket Drops:     {categories['connection_error']}")

    elif mode == "pool-exhaust":
        print(f"    Reserved (201):   {categories['success']}")
        print(f"    Error (500):      {categories['server_error']}")
        from sqlalchemy import select, func
        async with AsyncSessionLocal() as db:
            db_order_count = (await db.execute(select(func.count(Order.id)).where(Order.flight_id == uuid.UUID(flight_id)))).scalar_one()
        print(f"    DB Orders:        {db_order_count}")

    print("=" * 70 + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Seat reservation stress test")
    parser.add_argument(
        "-m", "--mode",
        choices=["regular", "extreme", "flash-sale", "breakdown", "pool-exhaust"],
        default="regular",
        help="Test mode: 'regular' (50 users), 'extreme' (1,000 users), 'flash-sale' (1,000 users -> 50 seats), 'breakdown' (3,000 users breakdown), 'pool-exhaust' (multi-seat DB stress)",
    )
    parser.add_argument(
        "-n", "--concurrency",
        type=int,
        default=None,
        help="Override concurrency number (default: regular=50, extreme=1000, flash-sale=1000, breakdown=3000, pool-exhaust=60)",
    )
    parser.add_argument(
        "-s", "--seat",
        type=str,
        default="1A",
        help="Seat code to test for single-seat modes (default: 1A)",
    )
    parser.add_argument(
        "-f", "--flight",
        type=str,
        default=FLIGHT_ID,
        help=f"Flight UUID (default: {FLIGHT_ID})",
    )
    parser.add_argument(
        "-u", "--url",
        type=str,
        default=BASE_URL,
        help=f"Base backend URL (default: {BASE_URL})",
    )
    parser.add_argument(
        "-t", "--timeout",
        type=float,
        default=None,
        help="Request timeout in seconds (default: regular=5.0s, extreme=2.0s, flash-sale=5.0s, breakdown=1.5s, pool-exhaust=6.0s)",
    )
    parser.add_argument(
        "--reset-only",
        action="store_true",
        help="Only reset Redis seats and clear database orders, then exit",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.reset_only:
        asyncio.run(reset_environment(args.flight, reset_all_seats=True))
        sys.exit(0)

    # Defaults per mode
    if args.concurrency is None:
        concurrency_map = {
            "regular": 50,
            "extreme": 1000,
            "flash-sale": 1000,
            "breakdown": 3000,
            "pool-exhaust": 60,
        }
        concurrency = concurrency_map[args.mode]
    else:
        concurrency = args.concurrency

    if args.timeout is None:
        timeout_map = {
            "regular": 5.0,
            "extreme": 2.0,
            "flash-sale": 5.0,
            "breakdown": 1.5,
            "pool-exhaust": 6.0,
        }
        timeout = timeout_map[args.mode]
    else:
        timeout = args.timeout

    asyncio.run(run_benchmark(args.mode, concurrency, args.seat, args.flight, args.url, timeout))
