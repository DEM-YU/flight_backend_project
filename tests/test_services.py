import asyncio
import json
import uuid
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import jwt
import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import TimeoutError as SATimeoutError

from auth import hash_password
from database import settings
from models import Flight, Order, OrderStatus, Seat, SeatState, User
from services import (
    ORDER_TIMEOUT_DEAD_KEY,
    ORDER_TIMEOUT_QUEUE_KEY,
    AsyncSessionLocal,
    FlightNotFoundException,
    InvalidOrderStatusException,
    OrderForbiddenException,
    OrderNotFoundException,
    SeatNotFoundException,
    SeatUnavailableException,
    UserNotFoundException,
    cancel_expired_order,
    cancel_order_by_user,
    get_flight_seat_map,
    pay_order,
    process_expired_orders,
    reconcile_stale_orders,
    release_seat_with_retry,
    reserve_seat,
    run_timeout_worker,
    schedule_order_timeout,
    search_flights,
)

pytestmark = pytest.mark.asyncio


async def _create_test_flight(db, departure="PEK", arrival="SHA", flight_date=None) -> Flight:
    if flight_date is None:
        flight_date = date.today()
    dep_time = datetime(flight_date.year, flight_date.month, flight_date.day, 10, 0, tzinfo=timezone.utc)
    flight = Flight(
        id=uuid.uuid4(),
        flight_num=f"FL-{uuid.uuid4().hex[:4].upper()}",
        departure=departure,
        arrival=arrival,
        departure_time=dep_time,
    )
    db.add(flight)
    await db.commit()
    await db.refresh(flight)
    return flight


async def _create_test_user(db, email=None) -> User:
    if email is None:
        email = f"user_{uuid.uuid4().hex[:8]}@example.com"
    user = User(
        id=uuid.uuid4(),
        email=email,
        hashed_password=hash_password("password123"),
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


async def _create_test_seat(db, flight_id: uuid.UUID, seat_code="1A", status=0) -> Seat:
    seat = Seat(
        id=uuid.uuid4(),
        flight_id=flight_id,
        seat_code=seat_code,
        status=status,
    )
    db.add(seat)
    await db.commit()
    await db.refresh(seat)
    return seat


class TestSearchFlights:
    async def test_cache_miss_queries_db_and_writes_to_redis(self, db_session, redis_client):
        today = date.today()
        flight = await _create_test_flight(db_session, departure="PEK", arrival="SHA", flight_date=today)

        # first query misses and fills the cache
        flights, is_cache_hit = await search_flights(db_session, redis_client, "PEK", "SHA", today)
        assert is_cache_hit is False
        assert any(f.id == flight.id for f in flights)

        # result should now be cached
        cache_key = f"route:PEK:SHA:{today.isoformat()}"
        cached_data = await redis_client.get(cache_key)
        assert cached_data is not None

        # second query comes from redis
        flights_cached, is_cache_hit_2 = await search_flights(db_session, redis_client, "PEK", "SHA", today)
        assert is_cache_hit_2 is True
        assert any(f.id == flight.id for f in flights_cached)

    async def test_empty_route_uses_short_negative_cache_ttl(self, db_session, redis_client):
        today = date.today()
        results, is_cache_hit = await search_flights(db_session, redis_client, "NON", "EXIST", today)
        assert results == []
        assert is_cache_hit is False

        # empty result cached with a short ttl
        cache_key = f"route:NON:EXIST:{today.isoformat()}"
        ttl = await redis_client.ttl(cache_key)
        assert 0 < ttl <= 60

    async def test_flight_search_composite_index_exists(self, db_session):
        res = await db_session.execute(
            text("SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'flights';")
        )
        indexes = {row[0]: row[1] for row in res.fetchall()}
        assert "ix_flight_search" in indexes
        assert "departure" in indexes["ix_flight_search"]
        assert "arrival" in indexes["ix_flight_search"]
        assert "departure_time" in indexes["ix_flight_search"]


class TestFlightSeatMap:
    async def test_get_seat_map_cache_miss_hydrates_from_postgres_and_populates_redis(
        self, db_session, redis_client
    ):
        """Empty redis: seat map loads from postgres and gets cached."""
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "1A", status=0)
        await _create_test_seat(db_session, flight.id, "1B", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)

        # cache miss, loads from postgres
        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.flight_id == flight.id
        assert seat_map.total_seats == 2
        assert seat_map.available_seats == 2
        assert [s.seat_code for s in seat_map.seats] == ["1A", "1B"]
        assert all(s.is_available for s in seat_map.seats)

        cached_seats = await redis_client.hgetall(seat_key)
        assert cached_seats == {"1A": "0", "1B": "0"}
        ttl = await redis_client.ttl(seat_key)
        assert 0 < ttl <= settings.SEAT_MAP_CACHE_TTL

    async def test_get_seat_map_reflects_locked_seats(self, db_session, redis_client):
        """A seat locked in redis shows as unavailable."""
        flight = await _create_test_flight(db_session)
        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, mapping={"1A": "1", "1B": "0"})

        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.total_seats == 2
        assert seat_map.available_seats == 1

        seat_1a = next(s for s in seat_map.seats if s.seat_code == "1A")
        seat_1b = next(s for s in seat_map.seats if s.seat_code == "1B")
        assert seat_1a.is_available is False
        assert seat_1a.status == 1
        assert seat_1b.is_available is True
        assert seat_1b.status == 0

    async def test_get_seat_map_hydrates_pending_and_confirmed_orders_from_db(self, db_session, redis_client):
        """Pending and confirmed orders show up as locked after reload."""
        flight = await _create_test_flight(db_session)
        user = await _create_test_user(db_session)
        await _create_test_seat(db_session, flight.id, "3A", status=0)
        await _create_test_seat(db_session, flight.id, "3B", status=0)
        await _create_test_seat(db_session, flight.id, "3C", status=0)

        # 3A has a pending order, seats table still says 0
        order_pending = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="3A",
            status=OrderStatus.PENDING,
        )
        # 3B is confirmed
        order_confirmed = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="3B",
            status=OrderStatus.CONFIRMED,
        )
        db_session.add(order_pending)
        db_session.add(order_confirmed)
        await db_session.commit()

        # start with an empty cache
        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)

        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.total_seats == 3
        assert seat_map.available_seats == 1

        seat_3a = next(s for s in seat_map.seats if s.seat_code == "3A")
        seat_3b = next(s for s in seat_map.seats if s.seat_code == "3B")
        seat_3c = next(s for s in seat_map.seats if s.seat_code == "3C")

        assert seat_3a.is_available is False
        assert seat_3a.status == 1
        assert seat_3b.is_available is False
        assert seat_3b.status == 1
        assert seat_3c.is_available is True
        assert seat_3c.status == 0

        cached = await redis_client.hgetall(seat_key)
        assert cached == {"3A": "1", "3B": "1", "3C": "0"}

    async def test_get_seat_map_hydration_preserves_concurrently_locked_seat_via_hsetnx(self, db_session, redis_client):
        """Reload uses HSETNX, so it won't overwrite a seat locked in the meantime."""
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "4A", status=0)
        await _create_test_seat(db_session, flight.id, "4B", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)

        # someone locks 4A while the reload is running
        real_eval = redis_client.eval
        async def race_eval(script, numkeys, *keys_and_args):
            # lock lands right before the reload writes
            await redis_client.hset(seat_key, "4A", SeatState.LOCKED)
            return await real_eval(script, numkeys, *keys_and_args)

        with patch.object(redis_client, "eval", side_effect=race_eval):
            seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)

        # 4A stays locked, not overwritten by the db's 0
        cached = await redis_client.hgetall(seat_key)
        assert cached["4A"] == "1"
        assert cached["4B"] == "0"

        seat_4a = next(s for s in seat_map.seats if s.seat_code == "4A")
        assert seat_4a.is_available is False
        assert seat_4a.status == 1

    async def test_get_seat_map_non_existent_flight_raises_404(self, db_session, redis_client):
        fake_id = uuid.uuid4()
        with pytest.raises(FlightNotFoundException) as exc:
            await get_flight_seat_map(db_session, redis_client, fake_id)
        assert exc.value.detail == f"Flight {fake_id} not found."

    async def test_reserve_seat_auto_hydrates_when_redis_empty(self, db_session, redis_client):
        """reserve_seat still works when the redis hash is missing."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "2C", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)

        # no seat map yet, reserve loads it and succeeds
        order = await reserve_seat(db_session, redis_client, user.id, flight.id, "2C")
        assert order.status == OrderStatus.PENDING
        assert order.seat_code == "2C"

        # seat is locked now
        status_in_redis = await redis_client.hget(seat_key, "2C")
        assert status_in_redis == SeatState.LOCKED

    async def test_api_get_seats_endpoint_success(self, async_client, db_session, redis_client):
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "3A", status=0)

        resp = await async_client.get(f"/api/v1/flights/{flight.id}/seats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["flight_id"] == str(flight.id)
        assert data["total_seats"] == 1
        assert data["available_seats"] == 1
        assert data["seats"][0]["seat_code"] == "3A"
        assert data["seats"][0]["is_available"] is True


class TestReserveSeat:
    async def test_successful_reservation_locks_redis_and_persists_order(self, db_session, redis_client):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "1A")

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "1A", SeatState.AVAILABLE)

        order = await reserve_seat(db_session, redis_client, user.id, flight.id, "1A")
        assert order.status == OrderStatus.PENDING
        assert order.seat_code == "1A"
        assert order.user_id == user.id

        # seat is locked in redis
        status_in_redis = await redis_client.hget(seat_key, "1A")
        assert status_in_redis == SeatState.LOCKED

        # order should be saved in postgres
        stmt = select(Order).where(Order.id == order.id)
        saved_order = (await db_session.execute(stmt)).scalar_one_or_none()
        assert saved_order is not None
        assert saved_order.status == OrderStatus.PENDING

    async def test_seat_already_locked_raises_unavailable(self, db_session, redis_client):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "2B", SeatState.LOCKED)

        with pytest.raises(SeatUnavailableException):
            await reserve_seat(db_session, redis_client, user.id, flight.id, "2B")

    async def test_uninitialized_seat_raises_not_found(self, db_session, redis_client):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)

        with pytest.raises(SeatNotFoundException):
            await reserve_seat(db_session, redis_client, user.id, flight.id, "99Z")

    async def test_db_failure_triggers_compensating_redis_unlock(self, db_session, redis_client):
        flight = await _create_test_flight(db_session)
        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "3C", SeatState.AVAILABLE)

        # unknown user_id hits the fk
        fake_user_id = uuid.uuid4()

        with pytest.raises(UserNotFoundException):
            await reserve_seat(db_session, redis_client, fake_user_id, flight.id, "3C")

        # lock goes back to 0
        status_after_rollback = await redis_client.hget(seat_key, "3C")
        assert status_after_rollback == SeatState.AVAILABLE

    async def test_reserve_seat_non_existent_user_token_returns_401(
        self, async_client, db_session, redis_client
    ):
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "4A")
        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "4A", SeatState.AVAILABLE)

        fake_user_id = uuid.uuid4()
        token = jwt.encode(
            {"sub": str(fake_user_id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )

        resp = await async_client.post(
            "/api/v1/orders/reserve",
            headers={"Authorization": f"Bearer {token}"},
            json={"flight_id": str(flight.id), "seat_code": "4A"},
        )
        assert resp.status_code == 401
        assert "Invalid user credentials or account does not exist." in resp.json()["detail"]

        status_after_rollback = await redis_client.hget(seat_key, "4A")
        assert status_after_rollback == SeatState.AVAILABLE

    async def test_concurrent_seat_reservation_collision(
        self, async_client, db_session, redis_client
    ):
        """10 requests for the same seat at once, only one should win."""
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "1A")

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "1A", SeatState.AVAILABLE)

        users = [await _create_test_user(db_session) for _ in range(10)]
        tokens = [
            jwt.encode(
                {"sub": str(u.id), "type": "access"},
                settings.JWT_SECRET_KEY,
                algorithm=settings.JWT_ALGORITHM,
            )
            for u in users
        ]

        async def send_reservation(token: str):
            headers = {"Authorization": f"Bearer {token}"}
            payload = {"flight_id": str(flight.id), "seat_code": "1A"}
            return await async_client.post(
                "/api/v1/orders/reserve", json=payload, headers=headers
            )

        responses = await asyncio.gather(*(send_reservation(t) for t in tokens))

        status_codes = [r.status_code for r in responses]
        assert status_codes.count(201) == 1
        assert status_codes.count(409) == 9

        stmt = select(Order).where(Order.flight_id == flight.id, Order.seat_code == "1A")
        orders = (await db_session.execute(stmt)).scalars().all()
        assert len(orders) == 1
        assert orders[0].status == OrderStatus.PENDING

        assert await redis_client.hget(seat_key, "1A") == SeatState.LOCKED

    async def test_reserve_rejects_long_seat_code(self, async_client, db_session):
        user = await _create_test_user(db_session)
        token = jwt.encode(
            {"sub": str(user.id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )
        resp = await async_client.post(
            "/api/v1/orders/reserve",
            json={"flight_id": str(uuid.uuid4()), "seat_code": "X" * 9},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 422

    async def test_database_partial_unique_index_prevents_duplicate_active_orders(
        self, db_session, redis_client
    ):
        """If redis gets out of sync, the partial unique index still blocks a second active order."""
        user1 = await _create_test_user(db_session)
        user2 = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "5A")

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "5A", SeatState.AVAILABLE)

        # user 1 gets 5A
        order1 = await reserve_seat(db_session, redis_client, user1.id, flight.id, "5A")
        assert order1.status == OrderStatus.PENDING

        # redis gets out of sync and shows 5A as free
        await redis_client.hset(seat_key, "5A", SeatState.AVAILABLE)

        # user 2 passes the redis check but the unique index blocks the insert
        with pytest.raises(SeatUnavailableException):
            await reserve_seat(db_session, redis_client, user2.id, flight.id, "5A")

        # redis is set back to locked
        seat_status = await redis_client.hget(seat_key, "5A")
        assert seat_status == SeatState.LOCKED

    async def test_reserve_seat_non_active_order_unique_error_rolls_back_lock(
        self, db_session, redis_client
    ):
        """Only uq_flight_seat_active_order marks the seat locked; other integrity
        errors (even ones mentioning 'unique') put it back to available."""
        from sqlalchemy.exc import IntegrityError

        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "8C")

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "8C", SeatState.AVAILABLE)

        with patch.object(
            db_session,
            "commit",
            side_effect=IntegrityError("duplicate key value violates unique constraint 'users_email_key'", params={}, orig=Exception()),
        ):
            with pytest.raises(IntegrityError):
                await reserve_seat(db_session, redis_client, user.id, flight.id, "8C")

        # not our index, so the seat goes back to 0
        seat_status = await redis_client.hget(seat_key, "8C")
        assert seat_status == SeatState.AVAILABLE

    async def test_reserve_seat_compensates_if_timeout_scheduling_fails(
        self, db_session, redis_client, caplog
    ):
        """If scheduling the timeout fails after commit, the order gets cancelled
        and the seat released."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "7A")

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "7A", SeatState.AVAILABLE)

        with patch("services.schedule_order_timeout", new_callable=AsyncMock) as mock_sched:
            mock_sched.side_effect = RuntimeError("Redis ZSet timeout queue connection failed")

            with pytest.raises(RuntimeError) as exc_info:
                await reserve_seat(db_session, redis_client, user.id, flight.id, "7A")

            assert "Reservation cancelled" in str(exc_info.value)

        # seat released
        seat_status = await redis_client.hget(seat_key, "7A")
        assert seat_status == SeatState.AVAILABLE

        # order cancelled, not left pending
        stmt = select(Order).where(Order.flight_id == flight.id, Order.seat_code == "7A")
        order_in_db = (await db_session.execute(stmt)).scalar_one_or_none()
        assert order_in_db is not None
        assert order_in_db.status == OrderStatus.CANCELLED

        # logs the queue failure, not a commit failure
        assert "Failed to schedule timeout queue" in caplog.text
        assert "DB commit failed" not in caplog.text


class TestRedisZSetTimeoutQueue:
    async def test_schedule_and_process_expired_orders(self, db_session, redis_client):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        seat = await _create_test_seat(db_session, flight.id, "7D")

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="7D",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "7D", SeatState.LOCKED)

        # delay=-1 so it's already due
        await schedule_order_timeout(redis_client, str(order.id), str(flight.id), "7D", delay=-1)

        zcount = await redis_client.zcard(ORDER_TIMEOUT_QUEUE_KEY)
        assert zcount >= 1

        processed_count = await process_expired_orders(redis_client, db=db_session)
        assert processed_count >= 1

        # seat released
        seat_state = await redis_client.hget(seat_key, "7D")
        assert seat_state == SeatState.AVAILABLE

        res = await db_session.execute(select(Order).where(Order.id == order.id))
        refreshed_order = res.scalar_one_or_none()
        assert refreshed_order is not None
        assert refreshed_order.status == OrderStatus.CANCELLED

    async def test_process_expired_orders_requeues_with_delay_on_db_failure(self, redis_client):
        """If cancel_expired_order fails, the task goes back into the queue with a delay."""
        order_id = str(uuid.uuid4())
        flight_id = str(uuid.uuid4())
        seat_code = "8F"

        await schedule_order_timeout(redis_client, order_id, flight_id, seat_code, delay=-1)

        raw_task = json.dumps({
            "order_id": order_id,
            "flight_id": flight_id,
            "seat_code": seat_code,
        })

        # make the db call fail
        with patch("services.cancel_expired_order", new_callable=AsyncMock) as mock_cancel:
            mock_cancel.side_effect = RuntimeError("Database connection timed out")
            before_process = datetime.now(timezone.utc).timestamp()
            processed_count = await process_expired_orders(redis_client)

            # nothing processed
            assert processed_count == 0

        # task should be put back in the queue, not dropped
        new_score = await redis_client.zscore(ORDER_TIMEOUT_QUEUE_KEY, raw_task)
        assert new_score is not None
        # pushed back ~5s
        assert new_score >= before_process + 4.0

        # retry count went up
        retries = await redis_client.get(f"order:timeout:retry:{order_id}")
        assert str(retries) == "1"

        await redis_client.zrem(ORDER_TIMEOUT_QUEUE_KEY, raw_task)
        await redis_client.delete(f"order:timeout:retry:{order_id}")

    async def test_process_expired_orders_dead_letters_after_max_retries(self, redis_client):
        """After max retries the task moves to the dead-letter set instead of being dropped."""
        order_id = str(uuid.uuid4())
        flight_id = str(uuid.uuid4())
        seat_code = "9C"

        await schedule_order_timeout(redis_client, order_id, flight_id, seat_code, delay=-1)

        raw_task = json.dumps({
            "order_id": order_id,
            "flight_id": flight_id,
            "seat_code": seat_code,
        })

        # already at max retries
        await redis_client.set(f"order:timeout:retry:{order_id}", "3")

        with patch("services.cancel_expired_order", new_callable=AsyncMock) as mock_cancel:
            mock_cancel.side_effect = RuntimeError("Permanent database corruption")
            processed_count = await process_expired_orders(redis_client)
            assert processed_count == 0

        # not re-queued
        new_score = await redis_client.zscore(ORDER_TIMEOUT_QUEUE_KEY, raw_task)
        assert new_score is None

        # but it must not be lost either
        assert await redis_client.zscore(ORDER_TIMEOUT_DEAD_KEY, raw_task) is not None

    async def test_cancelled_worker_requeues_unprocessed_tasks(self, redis_client):
        """Shutdown during a batch: the in-flight task and the rest of the batch
        go back into the queue before CancelledError propagates."""
        tasks = []
        for code in ("1A", "1B", "1C"):
            order_id, flight_id = str(uuid.uuid4()), str(uuid.uuid4())
            await schedule_order_timeout(redis_client, order_id, flight_id, code, delay=-1)
            tasks.append(json.dumps({"order_id": order_id, "flight_id": flight_id, "seat_code": code}))

        # first task succeeds, second gets cancelled mid-flight
        with patch("services.cancel_expired_order", new_callable=AsyncMock) as mock_cancel:
            mock_cancel.side_effect = [True, asyncio.CancelledError()]
            with pytest.raises(asyncio.CancelledError):
                await process_expired_orders(redis_client)

        queued = set(await redis_client.zrange(ORDER_TIMEOUT_QUEUE_KEY, 0, -1))
        assert queued == {tasks[1], tasks[2]}

    async def test_worker_runs_reconcile_on_startup(self, redis_client):
        with patch("services.reconcile_stale_orders", new_callable=AsyncMock) as mock_rec, \
                patch("services.process_expired_orders", new_callable=AsyncMock):
            worker = asyncio.create_task(
                run_timeout_worker(redis_client, poll_interval=0.01, reconcile_interval=3600)
            )
            await asyncio.sleep(0.05)
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker
        # once at startup, not again within the interval
        assert mock_rec.await_count == 1


class TestReconcileStaleOrders:
    async def test_cancels_stale_pending_and_releases_seat(self, db_session, redis_client):
        """Orders the queue never handled (redis lost, dead-lettered) get cancelled from the db side."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        now = datetime.now(timezone.utc)
        stale = Order(id=uuid.uuid4(), user_id=user.id, flight_id=flight.id, seat_code="2A",
                      status=OrderStatus.PENDING, created_at=now - timedelta(minutes=10))
        fresh = Order(id=uuid.uuid4(), user_id=user.id, flight_id=flight.id, seat_code="2B",
                      status=OrderStatus.PENDING, created_at=now)
        paid = Order(id=uuid.uuid4(), user_id=user.id, flight_id=flight.id, seat_code="2C",
                     status=OrderStatus.CONFIRMED, created_at=now - timedelta(minutes=10))
        db_session.add_all([stale, fresh, paid])
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, mapping={
            "2A": SeatState.LOCKED, "2B": SeatState.LOCKED, "2C": SeatState.LOCKED,
        })
        dead_task = json.dumps({"order_id": str(stale.id), "flight_id": str(flight.id), "seat_code": "2A"})
        await redis_client.zadd(ORDER_TIMEOUT_DEAD_KEY, {dead_task: 0})

        cancelled = await reconcile_stale_orders(redis_client, db=db_session)
        assert cancelled == 1

        for o in (stale, fresh, paid):
            await db_session.refresh(o)
        assert stale.status == OrderStatus.CANCELLED
        assert fresh.status == OrderStatus.PENDING
        assert paid.status == OrderStatus.CONFIRMED

        assert await redis_client.hget(seat_key, "2A") == SeatState.AVAILABLE
        assert await redis_client.hget(seat_key, "2B") == SeatState.LOCKED
        assert await redis_client.hget(seat_key, "2C") == SeatState.LOCKED
        assert await redis_client.zscore(ORDER_TIMEOUT_DEAD_KEY, dead_task) is None


class TestPayOrder:
    async def test_pay_order_success(self, db_session):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        seat = await _create_test_seat(db_session, flight.id, "12A", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="12A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        confirmed_order = await pay_order(db_session, order.id, user.id)
        assert confirmed_order.status == OrderStatus.CONFIRMED

        # seat marked taken in postgres
        await db_session.refresh(seat)
        assert seat.status == 1

    async def test_pay_order_past_timeout_raises_even_if_still_pending(self, db_session):
        """Expiry must not depend on the worker: a pending order past the timeout can't be paid."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "3C")
        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="3C",
            status=OrderStatus.PENDING,
            created_at=datetime.now(timezone.utc) - timedelta(minutes=5),
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(InvalidOrderStatusException):
            await pay_order(db_session, order.id, user.id)

        await db_session.refresh(order)
        assert order.status == OrderStatus.PENDING

    async def test_pay_order_not_found_raises(self, db_session):
        user = await _create_test_user(db_session)
        missing_id = uuid.uuid4()
        with pytest.raises(OrderNotFoundException) as exc:
            await pay_order(db_session, missing_id, user.id)
        assert exc.value.detail == f"Order {missing_id} not found."

    async def test_pay_order_forbidden_for_other_user(self, db_session):
        owner = await _create_test_user(db_session)
        other_user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "4D")

        order = Order(
            id=uuid.uuid4(),
            user_id=owner.id,
            flight_id=flight.id,
            seat_code="4D",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(OrderForbiddenException):
            await pay_order(db_session, order.id, other_user.id)

    async def test_pay_order_already_cancelled_raises(self, db_session):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "5E")

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="5E",
            status=OrderStatus.CANCELLED,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(InvalidOrderStatusException):
            await pay_order(db_session, order.id, user.id)

    async def test_pay_order_already_confirmed_raises(self, db_session):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "6F")

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="6F",
            status=OrderStatus.CONFIRMED,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(InvalidOrderStatusException):
            await pay_order(db_session, order.id, user.id)

    async def test_pay_order_removes_task_from_timeout_queue(self, db_session, redis_client):
        """Paying removes the order from the timeout queue."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "14B", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="14B",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "14B", SeatState.AVAILABLE)

        # schedule timeout
        await schedule_order_timeout(redis_client, str(order.id), str(flight.id), "14B")

        initial_count = await redis_client.zcard(ORDER_TIMEOUT_QUEUE_KEY)
        assert initial_count >= 1

        await pay_order(db_session, order.id, user.id, redis=redis_client)

        # task removed from the queue
        task_payload = json.dumps({
            "order_id": str(order.id),
            "flight_id": str(flight.id),
            "seat_code": "14B",
        })
        score = await redis_client.zscore(ORDER_TIMEOUT_QUEUE_KEY, task_payload)
        assert score is None

        # seat still locked
        seat_key = f"flight:{flight.id}:seats"
        assert await redis_client.hget(seat_key, "14B") == SeatState.LOCKED

    async def test_pay_order_confirms_seat_locked_in_redis(self, db_session, redis_client):
        """pay_order sets the seat to locked in redis."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "15C", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="15C",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        # seat starts free
        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "15C", SeatState.AVAILABLE)

        await pay_order(db_session, order.id, user.id, redis=redis_client)

        # seat locked after paying
        seat_status = await redis_client.hget(seat_key, "15C")
        assert seat_status == SeatState.LOCKED


class TestPayOrderAPI:
    async def test_pay_endpoint_success(self, async_client, db_session):
        import jwt
        from database import settings

        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "8A", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="8A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        token = jwt.encode(
            {"sub": str(user.id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )
        headers = {"Authorization": f"Bearer {token}"}

        resp = await async_client.post(f"/api/v1/orders/{order.id}/pay", headers=headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "Confirmed"
        assert data["id"] == str(order.id)

    async def test_pay_endpoint_already_processed_returns_409(self, async_client, db_session):
        import jwt
        from database import settings

        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "8B", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="8B",
            status=OrderStatus.CANCELLED,
        )
        db_session.add(order)
        await db_session.commit()

        token = jwt.encode(
            {"sub": str(user.id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )
        headers = {"Authorization": f"Bearer {token}"}

        resp = await async_client.post(f"/api/v1/orders/{order.id}/pay", headers=headers)
        assert resp.status_code == 409
        assert "already processed or expired" in resp.json()["detail"]


class TestPayAndCancelConcurrency:
    async def test_worker_skips_seat_release_if_order_already_paid(self, db_session, redis_client):
        """Timeout worker can't release the seat of a paid order."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        seat = await _create_test_seat(db_session, flight.id, "10A", status=0)
        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="10A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "10A", SeatState.LOCKED)

        # user pays first
        await pay_order(db_session, order.id, user.id)

        # worker's update matches no row
        cancelled = await cancel_expired_order(
            redis_client, str(order.id), str(flight.id), "10A", db=db_session
        )
        assert cancelled is False

        # seat stays locked
        redis_seat_status = await redis_client.hget(seat_key, "10A")
        assert redis_seat_status == SeatState.LOCKED

    async def test_pay_fails_if_worker_already_cancelled_order(self, db_session, redis_client):
        """Payment fails if the timeout worker already cancelled the order."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        seat = await _create_test_seat(db_session, flight.id, "11B", status=0)
        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="11B",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "11B", SeatState.LOCKED)

        # worker cancels first
        cancelled = await cancel_expired_order(
            redis_client, str(order.id), str(flight.id), "11B", db=db_session
        )
        assert cancelled is True

        # seat released
        redis_seat_status = await redis_client.hget(seat_key, "11B")
        assert redis_seat_status == SeatState.AVAILABLE

        # paying afterwards fails
        with pytest.raises(InvalidOrderStatusException):
            await pay_order(db_session, order.id, user.id)


class TestCancelOrderByUser:
    async def test_cancel_order_success_releases_seat_and_purges_zset(self, db_session, redis_client):
        user = await _create_test_user(db_session)
        user2 = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "12A", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "12A", SeatState.LOCKED)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="12A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        await schedule_order_timeout(redis_client, str(order.id), str(flight.id), "12A")

        cancelled = await cancel_order_by_user(db_session, order.id, user.id, redis=redis_client)
        assert cancelled.status == OrderStatus.CANCELLED

        redis_status = await redis_client.hget(seat_key, "12A")
        assert redis_status == SeatState.AVAILABLE

        task_payload = json.dumps({
            "order_id": str(order.id),
            "flight_id": str(flight.id),
            "seat_code": "12A",
        })
        assert await redis_client.zscore(ORDER_TIMEOUT_QUEUE_KEY, task_payload) is None

        # user 2 can take it right away
        order2 = await reserve_seat(db_session, redis_client, user2.id, flight.id, "12A")
        assert order2.seat_code == "12A"
        assert order2.status == OrderStatus.PENDING

    async def test_cancel_order_not_found_raises(self, db_session):
        user = await _create_test_user(db_session)
        with pytest.raises(OrderNotFoundException):
            await cancel_order_by_user(db_session, uuid.uuid4(), user.id)

    async def test_cancel_order_forbidden_for_other_user(self, db_session):
        user1 = await _create_test_user(db_session)
        user2 = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "12B", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user1.id,
            flight_id=flight.id,
            seat_code="12B",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(OrderForbiddenException):
            await cancel_order_by_user(db_session, order.id, user2.id)

    async def test_cancel_order_already_confirmed_raises(self, db_session):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "12C", status=1)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="12C",
            status=OrderStatus.CONFIRMED,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(InvalidOrderStatusException):
            await cancel_order_by_user(db_session, order.id, user.id)

    async def test_cancel_order_already_cancelled_raises(self, db_session):
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "12D", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="12D",
            status=OrderStatus.CANCELLED,
        )
        db_session.add(order)
        await db_session.commit()

        with pytest.raises(InvalidOrderStatusException):
            await cancel_order_by_user(db_session, order.id, user.id)

    async def test_cancel_order_by_user_retries_redis_seat_release(self, db_session, redis_client):
        """cancel_order_by_user retries the redis release if the first try fails."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "12E", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="12E",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "12E", SeatState.LOCKED)

        # first write fails, second works
        import services
        real_hset_if_exists = services._hset_seat_if_exists
        attempt_count = 0

        async def flaky_hset_if_exists(redis, flight_id, seat_code, state):
            nonlocal attempt_count
            if seat_code == "12E":
                attempt_count += 1
                if attempt_count == 1:
                    raise RuntimeError("Transient Redis connection drop")
            return await real_hset_if_exists(redis, flight_id, seat_code, state)

        with patch("services._hset_seat_if_exists", side_effect=flaky_hset_if_exists):
            with patch("asyncio.sleep", new_callable=AsyncMock):
                cancelled = await cancel_order_by_user(db_session, order.id, user.id, redis=redis_client)
                assert cancelled.status == OrderStatus.CANCELLED

        # retried and freed the seat
        assert attempt_count == 2
        redis_status = await redis_client.hget(seat_key, "12E")
        assert redis_status == SeatState.AVAILABLE


class TestCancelOrderAPI:
    async def test_api_cancel_order_endpoint_success(self, async_client, db_session, redis_client):
        import jwt
        from database import settings

        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "13A", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.hset(seat_key, "13A", SeatState.LOCKED)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="13A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        token = jwt.encode(
            {"sub": str(user.id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )
        headers = {"Authorization": f"Bearer {token}"}

        resp = await async_client.post(f"/api/v1/orders/{order.id}/cancel", headers=headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "Cancelled"
        assert data["id"] == str(order.id)

        redis_status = await redis_client.hget(seat_key, "13A")
        assert redis_status == SeatState.AVAILABLE

    async def test_api_cancel_order_forbidden(self, async_client, db_session):
        import jwt
        from database import settings

        user1 = await _create_test_user(db_session)
        user2 = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "13B", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user1.id,
            flight_id=flight.id,
            seat_code="13B",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        token2 = jwt.encode(
            {"sub": str(user2.id), "type": "access"},
            settings.JWT_SECRET_KEY,
            algorithm=settings.JWT_ALGORITHM,
        )
        headers = {"Authorization": f"Bearer {token2}"}

        resp = await async_client.post(f"/api/v1/orders/{order.id}/cancel", headers=headers)
        assert resp.status_code == 403


class TestGlobalExceptionHandler:
    async def test_redis_timeout_error_returns_503(self, async_client):
        """Redis TimeoutError returns 503, not 500."""
        from redis.exceptions import TimeoutError as RedisTimeoutError
        with patch("api.get_flight_seat_map", side_effect=RedisTimeoutError("Redis socket read timed out")):
            fake_id = uuid.uuid4()
            resp = await async_client.get(f"/api/v1/flights/{fake_id}/seats")
            assert resp.status_code == 503
            assert "Service temporarily unavailable" in resp.json()["detail"]

    @pytest.mark.parametrize(
        "exc",
        [
            ConnectionRefusedError("connect call failed"),
            SATimeoutError("QueuePool limit reached"),
        ],
    )
    async def test_db_unreachable_returns_503(self, async_client, exc):
        with patch("api.get_flight_seat_map", side_effect=exc):
            resp = await async_client.get(f"/api/v1/flights/{uuid.uuid4()}/seats")
            assert resp.status_code == 503
            assert "Database temporarily unavailable" in resp.json()["detail"]


class TestSettingsSecurity:
    async def test_settings_fails_fast_without_jwt_secret(self, monkeypatch):
        """App refuses to start without JWT_SECRET_KEY."""
        from pydantic import ValidationError
        from database import Settings

        monkeypatch.delenv("JWT_SECRET_KEY", raising=False)
        with pytest.raises(ValidationError) as exc_info:
            Settings(_env_file=None)
        assert "JWT_SECRET_KEY" in str(exc_info.value)


class TestSeatMapPartialHashDefense:
    async def test_release_seat_when_key_missing_does_not_corrupt_cache_and_hydrates_all_seats(
        self, db_session, redis_client
    ):
        """Releasing a seat when the hash is missing must not create a partial hash,
        otherwise the next seat map query would skip loading the other seats from DB.
        """
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "1A", status=0)
        await _create_test_seat(db_session, flight.id, "1B", status=0)
        await _create_test_seat(db_session, flight.id, "1C", status=0)

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)
        assert await redis_client.exists(seat_key) == 0

        fake_order_id = uuid.uuid4()
        released = await release_seat_with_retry(redis_client, flight.id, "1A", fake_order_id)
        assert released is True

        # key must not be recreated with only 1A
        assert await redis_client.exists(seat_key) == 0

        # next query loads all 3 seats from postgres
        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.total_seats == 3
        assert seat_map.available_seats == 3
        assert [s.seat_code for s in seat_map.seats] == ["1A", "1B", "1C"]

    async def test_pay_order_when_key_missing_does_not_corrupt_cache_and_hydrates_correctly(
        self, db_session, redis_client
    ):
        """Same as above for payment; after reload the paid seat should show as locked."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "2A", status=0)
        await _create_test_seat(db_session, flight.id, "2B", status=0)
        await _create_test_seat(db_session, flight.id, "2C", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="2A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)
        assert await redis_client.exists(seat_key) == 0

        await pay_order(db_session, order.id, user.id, redis=redis_client)

        # key not created
        assert await redis_client.exists(seat_key) == 0

        # next query loads from db: 2A locked, rest free
        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.total_seats == 3
        assert seat_map.available_seats == 2
        seat_2a = next(s for s in seat_map.seats if s.seat_code == "2A")
        assert seat_2a.status == 1
        assert seat_2a.is_available is False

    async def test_timeout_cancellation_when_key_missing_does_not_corrupt_cache(
        self, db_session, redis_client
    ):
        """Same as above for the timeout worker cancelling an order."""
        user = await _create_test_user(db_session)
        flight = await _create_test_flight(db_session)
        await _create_test_seat(db_session, flight.id, "3A", status=0)
        await _create_test_seat(db_session, flight.id, "3B", status=0)

        order = Order(
            id=uuid.uuid4(),
            user_id=user.id,
            flight_id=flight.id,
            seat_code="3A",
            status=OrderStatus.PENDING,
        )
        db_session.add(order)
        await db_session.commit()

        seat_key = f"flight:{flight.id}:seats"
        await redis_client.delete(seat_key)
        assert await redis_client.exists(seat_key) == 0

        success = await cancel_expired_order(
            redis_client, str(order.id), str(flight.id), "3A", db=db_session
        )
        assert success is True

        # key not created
        assert await redis_client.exists(seat_key) == 0

        # both seats free after reload
        seat_map = await get_flight_seat_map(db_session, redis_client, flight.id)
        assert seat_map.total_seats == 2
        assert seat_map.available_seats == 2
