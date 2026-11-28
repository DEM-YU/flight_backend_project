import asyncio
import json
import logging
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from uuid import UUID

import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from database import AsyncSessionLocal, settings
from models import (
    Flight,
    FlightResponse,
    FlightSeatMapResponse,
    Order,
    OrderStatus,
    Seat,
    SeatResponse,
    SeatState,
)

logger = logging.getLogger(__name__)

_CACHE_TTL_BASE = 1800
_CACHE_TTL_JITTER = 300
# cache empty result for 60s so db won't get spammed if flight not found
_CACHE_EMPTY_TTL = 60
_SEAT_MAP_CACHE_TTL = settings.SEAT_MAP_CACHE_TTL

_ORDER_TIMEOUT_SECONDS = 60
_ORDER_TIMEOUT_RETRY_DELAY = 5
_ORDER_TIMEOUT_MAX_RETRIES = 3
_SEAT_RELEASE_MAX_RETRIES = 3
# db sweep for pending orders the queue missed (redis data loss, crash, dead-lettered)
_RECONCILE_INTERVAL = 60
_RECONCILE_GRACE_SECONDS = 30

ORDER_TIMEOUT_QUEUE_KEY = "order:timeout:zset"
ORDER_TIMEOUT_DEAD_KEY = "order:timeout:dead"

# pop expired tasks from zset and remove them at the same time
ZPOPMIN_BY_SCORE_SCRIPT = """
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #items > 0 then
    redis.call('ZREM', KEYS[1], unpack(items))
end
return items
"""

# load seat map into redis using hsetnx so we don't overwrite new locks
HYDRATE_SEAT_MAP_SCRIPT = """
local key = KEYS[1]
local ttl = tonumber(ARGV[1])
for i = 2, #ARGV, 2 do
    redis.call('HSETNX', key, ARGV[i], ARGV[i + 1])
end
if ttl and ttl > 0 then
    redis.call('EXPIRE', key, ttl)
end
return 1
"""

# only update seat if key exists, don't create half-empty hash
HSET_IF_KEY_EXISTS_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
    return 1
else
    return 0
end
"""




class BookingDomainException(Exception):
    status_code: int = 500
    detail: str = "Internal server error"

    def __init__(self, detail: str | None = None, status_code: int | None = None):
        if detail:
            self.detail = detail
        if status_code:
            self.status_code = status_code
        super().__init__(self.detail)


class FlightNotFoundException(BookingDomainException):
    status_code = 404

    def __init__(self, flight_id: str | UUID):
        super().__init__(f"Flight {flight_id} not found.")


class SeatNotFoundException(BookingDomainException):
    status_code = 404

    def __init__(self, detail: str = "Seat does not exist or flight seat map is not initialized."):
        super().__init__(detail)


class SeatUnavailableException(BookingDomainException):
    status_code = 409

    def __init__(self, detail: str = "Seat is already reserved or unavailable."):
        super().__init__(detail)


class OrderNotFoundException(BookingDomainException):
    status_code = 404

    def __init__(self, order_id: str | UUID):
        super().__init__(f"Order {order_id} not found.")


class OrderForbiddenException(BookingDomainException):
    status_code = 403

    def __init__(self, detail: str = "You do not have permission to access this order."):
        super().__init__(detail)


class InvalidOrderStatusException(BookingDomainException):
    status_code = 409

    def __init__(self, detail: str = "Order already processed or expired."):
        super().__init__(detail)


class UserNotFoundException(BookingDomainException):
    status_code = 401

    def __init__(self, detail: str = "Invalid user credentials or account does not exist."):
        super().__init__(detail)


# check seat in redis: -1 means not initialized, 1 means locked successfully, 0 means already taken
RESERVE_SEAT_SCRIPT = """
local status = redis.call('HGET', KEYS[1], ARGV[1])
if status == false then
    return -1
elseif status == '0' then
    redis.call('HSET', KEYS[1], ARGV[1], '1')
    return 1
else
    return 0
end
"""


def _cache_key(departure: str, arrival: str, date_str: str) -> str:
    return f"route:{departure.upper()}:{arrival.upper()}:{date_str}"


async def _hset_seat_if_exists(
    redis: aioredis.Redis,
    flight_id: str | UUID,
    seat_code: str,
    state: str | int,
) -> bool:
    seat_key = f"flight:{flight_id}:seats"
    res = await redis.eval(HSET_IF_KEY_EXISTS_SCRIPT, 1, seat_key, seat_code, str(state))
    return res == 1


async def search_flights(
    db: AsyncSession,
    redis: aioredis.Redis,
    departure: str,
    arrival: str,
    travel_date: date,
) -> tuple[list[FlightResponse], bool]:
    date_str = travel_date.isoformat()
    key = _cache_key(departure, arrival, date_str)

    cached = await redis.get(key)
    if cached is not None:
        cached_flights = json.loads(cached)
        return [FlightResponse(**f) for f in cached_flights], True

    day_start = datetime(
        travel_date.year, travel_date.month, travel_date.day,
        tzinfo=timezone.utc,
    )
    day_end = day_start + timedelta(days=1)

    stmt = select(Flight).where(
        Flight.departure == departure,
        Flight.arrival == arrival,
        Flight.departure_time >= day_start,
        Flight.departure_time < day_end,
    )

    flights = (await db.execute(stmt)).scalars().all()
    flight_responses = [FlightResponse.model_validate(f) for f in flights]

    # add random jitter to base ttl to avoid cache avalanche
    cache_payload = json.dumps([f.model_dump(mode="json") for f in flight_responses])
    ttl = (
        _CACHE_EMPTY_TTL if not flight_responses
        else _CACHE_TTL_BASE + random.randint(-_CACHE_TTL_JITTER, _CACHE_TTL_JITTER)
    )
    await redis.setex(key, ttl, cache_payload)

    return flight_responses, False


def _seat_sort_key(code: str) -> tuple[int, str]:
    digits = "".join(ch for ch in code if ch.isdigit())
    num = int(digits) if digits else 0
    return (num, code)


async def get_flight_seat_map(
    db: AsyncSession,
    redis: aioredis.Redis,
    flight_id: UUID,
) -> FlightSeatMapResponse:
    seat_key = f"flight:{flight_id}:seats"
    seat_map = await redis.hgetall(seat_key)

    if not seat_map:
        # redis cache miss, query db
        flight = (
            await db.execute(select(Flight).where(Flight.id == flight_id))
        ).scalar_one_or_none()
        if flight is None:
            raise FlightNotFoundException(f"Flight {flight_id} not found.")

        seats = (
            await db.execute(
                select(Seat).where(Seat.flight_id == flight_id)
            )
        ).scalars().all()

        if seats:
            # mark seats with active orders as locked so user won't see them as free
            active_orders_stmt = select(Order.seat_code).where(
                Order.flight_id == flight_id,
                Order.status.in_([OrderStatus.PENDING, OrderStatus.CONFIRMED]),
            )
            active_seats = set(
                (await db.execute(active_orders_stmt)).scalars().all()
            )

            args = []
            for s in seats:
                is_locked = (s.status == 1 or s.seat_code in active_seats)
                args.extend([s.seat_code, str(SeatState.LOCKED if is_locked else SeatState.AVAILABLE)])

            # write all seats back to redis with ttl
            await redis.eval(HYDRATE_SEAT_MAP_SCRIPT, 1, seat_key, _SEAT_MAP_CACHE_TTL, *args)
            seat_map = await redis.hgetall(seat_key)
        else:
            seat_map = {}

    seat_list = []
    available_count = 0
    for code in sorted(seat_map.keys(), key=_seat_sort_key):
        status_val = int(seat_map[code])
        is_avail = (status_val == 0)
        if is_avail:
            available_count += 1
        seat_list.append(
            SeatResponse(
                seat_code=code,
                status=status_val,
                is_available=is_avail,
            )
        )

    return FlightSeatMapResponse(
        flight_id=flight_id,
        total_seats=len(seat_list),
        available_seats=available_count,
        seats=seat_list,
    )


async def schedule_order_timeout(
    redis: aioredis.Redis,
    order_id: str,
    flight_id: str,
    seat_code: str,
    delay: int = _ORDER_TIMEOUT_SECONDS,
) -> None:
    expire_at = datetime.now(timezone.utc).timestamp() + delay
    order_task = json.dumps({
        "order_id": order_id,
        "flight_id": flight_id,
        "seat_code": seat_code,
    })
    await redis.zadd(ORDER_TIMEOUT_QUEUE_KEY, {order_task: expire_at})
    logger.info("Order %s times out in %ds", order_id, delay)


async def reserve_seat(
    db: AsyncSession,
    redis: aioredis.Redis,
    user_id: UUID,
    flight_id: UUID,
    seat_code: str,
    timeout_delay: int = _ORDER_TIMEOUT_SECONDS,
) -> Order:
    seat_key = f"flight:{flight_id}:seats"

    lock_status = await redis.eval(RESERVE_SEAT_SCRIPT, 1, seat_key, seat_code)
    if lock_status == -1:
        # if redis seat map is not initialized, load from db and try to lock again
        try:
            await get_flight_seat_map(db, redis, flight_id)
            lock_status = await redis.eval(RESERVE_SEAT_SCRIPT, 1, seat_key, seat_code)
        except FlightNotFoundException:
            pass

    if lock_status == -1:
        raise SeatNotFoundException(
            f"Seat {seat_code} does not exist on flight {flight_id}."
        )
    if lock_status == 0:
        raise SeatUnavailableException(
            f"Seat {seat_code} on flight {flight_id} is unavailable."
        )

    # step 1: create pending order in db
    try:
        order = Order(
            id=uuid.uuid4(),
            user_id=user_id,
            flight_id=flight_id,
            seat_code=seat_code,
            status=OrderStatus.PENDING,
        )
        db.add(order)
        await db.commit()
        await db.refresh(order)
    except IntegrityError as exc:
        await db.rollback()
        err_msg = str(exc).lower()
        if "uq_flight_seat_active_order" in err_msg:
            logger.warning(
                "Duplicate active order for seat %s on flight %s: %s",
                seat_code, flight_id, exc,
            )
            # order already in db, sync redis seat to locked
            await _hset_seat_if_exists(redis, flight_id, seat_code, SeatState.LOCKED)
            raise SeatUnavailableException(
                f"Seat {seat_code} on flight {flight_id} is unavailable."
            ) from exc
        elif "orders_user_id_fkey" in err_msg or "foreign key" in err_msg or "foreignkeyviolation" in err_msg:
            logger.warning(
                "Seat %s on flight %s: user %s not found: %s",
                seat_code, flight_id, user_id, exc,
            )
            # user not found, rollback redis lock
            await _hset_seat_if_exists(redis, flight_id, seat_code, SeatState.AVAILABLE)
            raise UserNotFoundException(
                "Invalid user credentials or account does not exist."
            ) from exc
        else:
            # db error, rollback redis seat lock to available
            logger.error(
                "Integrity error for seat %s on flight %s, releasing lock: %s",
                seat_code, flight_id, exc,
            )
            await _hset_seat_if_exists(redis, flight_id, seat_code, SeatState.AVAILABLE)
            raise
    except Exception:
        logger.error(
            "DB commit failed for seat %s on flight %s, releasing lock",
            seat_code, flight_id, exc_info=True,
        )
        await db.rollback()
        await _hset_seat_if_exists(redis, flight_id, seat_code, SeatState.AVAILABLE)
        raise

    # step 2: put order into delay queue, rollback if failed
    try:
        await schedule_order_timeout(
            redis, str(order.id), str(flight_id), seat_code, delay=timeout_delay
        )
    except Exception as queue_exc:
        logger.error(
            "Failed to schedule timeout queue for order %s on flight %s, cancelling it",
            order.id, flight_id, exc_info=True,
        )
        try:
            stmt = (
                update(Order)
                .where(Order.id == order.id, Order.status == OrderStatus.PENDING)
                .values(status=OrderStatus.CANCELLED)
            )
            await db.execute(stmt)
            await db.commit()
        except Exception:
            await db.rollback()
            logger.error(
                "Failed to cancel order %s after queue error",
                order.id,
                exc_info=True,
            )
        await release_seat_with_retry(redis, flight_id, seat_code, order.id)
        raise RuntimeError(
            f"Failed to schedule expiration for order {order.id}. Reservation cancelled."
        ) from queue_exc

    logger.info(
        "Seat %s locked on flight %s for user %s, order %s scheduled for timeout in %ds",
        seat_code, flight_id, user_id, order.id, timeout_delay,
    )
    return order


async def cancel_expired_order(
    redis: aioredis.Redis,
    order_id: str,
    flight_id: str,
    seat_code: str,
    db: AsyncSession | None = None,
) -> bool:
    if db is not None:
        # only cancel order if it is still pending
        stmt = (
            update(Order)
            .where(Order.id == UUID(order_id), Order.status == OrderStatus.PENDING)
            .values(status=OrderStatus.CANCELLED)
        )
        result = await db.execute(stmt)
        await db.commit()

        if result.rowcount == 0:
            logger.info(
                "Order %s timeout check: order not found or already processed (paid/cancelled), skipping seat release",
                order_id,
            )
            return False

        logger.info("Order %s auto-cancelled by timeout worker", order_id)
        return await release_seat_with_retry(redis, flight_id, seat_code, order_id)

    async with AsyncSessionLocal() as session:
        # only cancel order if it is still pending
        stmt = (
            update(Order)
            .where(Order.id == UUID(order_id), Order.status == OrderStatus.PENDING)
            .values(status=OrderStatus.CANCELLED)
        )
        result = await session.execute(stmt)
        await session.commit()

        if result.rowcount == 0:
            logger.info(
                "Order %s timeout check: order not found or already processed (paid/cancelled), skipping seat release",
                order_id,
            )
            return False

        logger.info("Order %s auto-cancelled by timeout worker", order_id)

    return await release_seat_with_retry(redis, flight_id, seat_code, order_id)


async def release_seat_with_retry(
    redis: aioredis.Redis,
    flight_id: str | UUID,
    seat_code: str,
    order_id: str | UUID,
    max_retries: int = _SEAT_RELEASE_MAX_RETRIES,
) -> bool:
    for attempt in range(max_retries):
        try:
            updated = await _hset_seat_if_exists(
                redis, flight_id, seat_code, SeatState.AVAILABLE
            )
            if updated:
                logger.info(
                    "Seat %s released on flight %s after order %s cancellation",
                    seat_code, flight_id, order_id,
                )
            else:
                logger.info(
                    "No seat map for flight %s, skip releasing %s (rebuilt on next read)",
                    flight_id, seat_code,
                )
            return True
        except Exception:
            logger.error(
                "Failed to release seat %s on flight %s (attempt %d/%d)",
                seat_code, flight_id, attempt + 1, max_retries,
                exc_info=True,
            )
            if attempt < max_retries - 1:
                await asyncio.sleep(1 * (attempt + 1))

    logger.critical(
        "GHOST LOCK: Seat %s on flight %s is locked in Redis but order %s "
        "is cancelled in DB. Manual intervention required.",
        seat_code, flight_id, order_id,
    )
    return False


async def process_expired_orders(
    redis: aioredis.Redis,
    batch_size: int = 50,
    db: AsyncSession | None = None,
) -> int:
    now_ts = datetime.now(timezone.utc).timestamp()
    due_orders = await redis.eval(
        ZPOPMIN_BY_SCORE_SCRIPT, 1, ORDER_TIMEOUT_QUEUE_KEY, now_ts, batch_size
    )
    if not due_orders:
        return 0

    processed = 0
    for i, raw_task in enumerate(due_orders):
        try:
            task = json.loads(raw_task)
            await cancel_expired_order(
                redis, task["order_id"], task["flight_id"], task["seat_code"], db=db
            )
            # order cancelled, clear retry count
            retry_key = f"order:timeout:retry:{task['order_id']}"
            await redis.delete(retry_key)
            processed += 1
        except asyncio.CancelledError:
            # shutting down: put the current and remaining tasks back so they aren't lost.
            # cancel_expired_order is CAS-guarded, so re-running a half-done task is safe
            remaining = due_orders[i:]
            now_ts = datetime.now(timezone.utc).timestamp()
            await redis.zadd(ORDER_TIMEOUT_QUEUE_KEY, {t: now_ts for t in remaining})
            logger.warning("Worker cancelled, re-queued %d unprocessed timeout tasks", len(remaining))
            raise
        except Exception:
            logger.error(
                "Failed to process timeout task %s, retrying",
                raw_task,
                exc_info=True,
            )
            try:
                task = json.loads(raw_task)
                retry_key = f"order:timeout:retry:{task['order_id']}"
                retries = await redis.incr(retry_key)
                await redis.expire(retry_key, 300)
                if retries <= _ORDER_TIMEOUT_MAX_RETRIES:
                    retry_ts = datetime.now(timezone.utc).timestamp() + _ORDER_TIMEOUT_RETRY_DELAY
                    await redis.zadd(ORDER_TIMEOUT_QUEUE_KEY, {raw_task: retry_ts})
                    logger.warning(
                        "Order %s cancellation failed (attempt %d/%d), re-queued for retry in %ds",
                        task["order_id"],
                        retries,
                        _ORDER_TIMEOUT_MAX_RETRIES,
                        _ORDER_TIMEOUT_RETRY_DELAY,
                    )
                else:
                    # move out of the hot queue but keep it; reconcile_stale_orders
                    # will cancel the order from the db side once it is reachable
                    await redis.zadd(
                        ORDER_TIMEOUT_DEAD_KEY,
                        {raw_task: datetime.now(timezone.utc).timestamp()},
                    )
                    logger.critical(
                        "Order %s failed %d times, moved to %s",
                        task["order_id"],
                        _ORDER_TIMEOUT_MAX_RETRIES,
                        ORDER_TIMEOUT_DEAD_KEY,
                    )
            except Exception:
                logger.error("Failed to re-queue failed order task %s", raw_task, exc_info=True)

    return processed


async def reconcile_stale_orders(
    redis: aioredis.Redis,
    db: AsyncSession | None = None,
    batch_size: int = 100,
) -> int:
    # cancel pending orders past timeout that the redis queue never handled
    cutoff = datetime.now(timezone.utc) - timedelta(
        seconds=_ORDER_TIMEOUT_SECONDS + _RECONCILE_GRACE_SECONDS
    )
    stmt = (
        select(Order.id, Order.flight_id, Order.seat_code)
        .where(Order.status == OrderStatus.PENDING, Order.created_at < cutoff)
        .order_by(Order.created_at)
        .limit(batch_size)
    )
    if db is not None:
        rows = (await db.execute(stmt)).all()
    else:
        async with AsyncSessionLocal() as session:
            rows = (await session.execute(stmt)).all()

    cancelled = 0
    for order_id, flight_id, seat_code in rows:
        try:
            if await cancel_expired_order(
                redis, str(order_id), str(flight_id), seat_code, db=db
            ):
                cancelled += 1
            task = json.dumps({
                "order_id": str(order_id),
                "flight_id": str(flight_id),
                "seat_code": seat_code,
            })
            await redis.zrem(ORDER_TIMEOUT_DEAD_KEY, task)
        except Exception:
            logger.error("Reconcile failed for stale order %s", order_id, exc_info=True)

    if rows:
        logger.warning(
            "Reconcile sweep found %d stale pending orders, cancelled %d", len(rows), cancelled
        )
    return cancelled


async def run_timeout_worker(
    redis: aioredis.Redis,
    poll_interval: float = 1.0,
    reconcile_interval: float = _RECONCILE_INTERVAL,
) -> None:
    logger.info("Timeout worker started")
    loop = asyncio.get_running_loop()
    # -inf so the first iteration (startup) runs a sweep
    last_reconcile = float("-inf")
    try:
        while True:
            try:
                if loop.time() - last_reconcile >= reconcile_interval:
                    last_reconcile = loop.time()
                    await reconcile_stale_orders(redis)
                await process_expired_orders(redis)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.error("Error in timeout worker poll cycle", exc_info=True)
            await asyncio.sleep(poll_interval)
    finally:
        logger.info("Timeout worker stopped")


async def pay_order(
    db: AsyncSession,
    order_id: UUID,
    user_id: UUID,
    redis: aioredis.Redis | None = None,
) -> Order:
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()

    if order is None:
        raise OrderNotFoundException(f"Order {order_id} not found.")

    if order.user_id != user_id:
        raise OrderForbiddenException("You do not have permission to pay for this order.")

    # only confirm if still pending and not past the timeout,
    # so payment doesn't depend on the worker having cancelled it yet
    expire_before = datetime.now(timezone.utc) - timedelta(seconds=_ORDER_TIMEOUT_SECONDS)
    stmt = (
        update(Order)
        .where(
            Order.id == order_id,
            Order.status == OrderStatus.PENDING,
            Order.created_at > expire_before,
        )
        .values(status=OrderStatus.CONFIRMED)
    )
    result = await db.execute(stmt)
    if result.rowcount == 0:
        raise InvalidOrderStatusException("Order already processed or expired.")

    seat_stmt = (
        update(Seat)
        .where(
            Seat.flight_id == order.flight_id,
            Seat.seat_code == order.seat_code,
        )
        .values(status=1)
    )
    await db.execute(seat_stmt)

    await db.commit()
    await db.refresh(order)
    logger.info("Order %s paid by user %s", order_id, user_id)

    # remove order from redis delay queue and make sure seat is locked
    if redis is not None:
        order_task = json.dumps({
            "order_id": str(order.id),
            "flight_id": str(order.flight_id),
            "seat_code": order.seat_code,
        })
        try:
            await redis.zrem(ORDER_TIMEOUT_QUEUE_KEY, order_task)
            await redis.delete(f"order:timeout:retry:{order.id}")
            await _hset_seat_if_exists(redis, order.flight_id, order.seat_code, SeatState.LOCKED)
            logger.info("Order %s paid, removed from timeout queue", order.id)
        except Exception:
            logger.warning(
                "Failed to remove paid order %s from timeout queue", order.id, exc_info=True
            )

    return order


async def cancel_order_by_user(
    db: AsyncSession,
    order_id: UUID,
    user_id: UUID,
    redis: aioredis.Redis | None = None,
) -> Order:
    stmt = select(Order).where(Order.id == order_id)
    order = (await db.execute(stmt)).scalar_one_or_none()
    if not order:
        raise OrderNotFoundException(order_id)

    if order.user_id != user_id:
        raise OrderForbiddenException("You do not have permission to cancel this order.")

    # only cancel if order is still pending
    stmt = (
        update(Order)
        .where(Order.id == order_id, Order.status == OrderStatus.PENDING)
        .values(status=OrderStatus.CANCELLED)
    )
    result = await db.execute(stmt)
    if result.rowcount == 0:
        raise InvalidOrderStatusException("Order already processed or expired.")

    await db.commit()
    await db.refresh(order)
    logger.info("Order %s cancelled by user %s", order_id, user_id)

    if redis is not None:
        order_task = json.dumps({
            "order_id": str(order.id),
            "flight_id": str(order.flight_id),
            "seat_code": order.seat_code,
        })
        try:
            await redis.zrem(ORDER_TIMEOUT_QUEUE_KEY, order_task)
            await redis.delete(f"order:timeout:retry:{order.id}")
        except Exception:
            logger.warning(
                "Failed to purge timeout queue for order %s", order.id, exc_info=True
            )
        await release_seat_with_retry(redis, order.flight_id, order.seat_code, order.id)

    return order
