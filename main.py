import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Annotated

import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from api import router
from auth_api import router as auth_router
from database import engine, get_db, get_redis, redis_pool, settings
from models import Base
from services import BookingDomainException, run_timeout_worker

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # auto create tables and indexes on startup
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_flight_seat_active_order "
                "ON orders (flight_id, seat_code) "
                "WHERE status IN ('Pending', 'Confirmed');"
            )
        )
        await conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_flight_search "
                "ON flights (departure, arrival, departure_time);"
            )
        )

    # start background worker for order timeout cancellation
    worker_redis = aioredis.Redis(connection_pool=redis_pool)
    worker_task = asyncio.create_task(run_timeout_worker(worker_redis))

    yield

    worker_task.cancel()
    try:
        await worker_task
    except asyncio.CancelledError:
        pass
    await worker_redis.aclose()

    await engine.dispose()
    await redis_pool.aclose()



app = FastAPI(
    title="Flight Booking API",
    description="Flight seat reservation API.",
    version="0.4.0",
    lifespan=lifespan,
)

app.add_middleware(
    ProxyHeadersMiddleware,
    trusted_hosts=settings.FORWARDED_ALLOW_IPS,
)


# asyncpg raises a bare OSError when PG is unreachable; pool exhaustion raises TimeoutError
@app.exception_handler(OperationalError)
@app.exception_handler(OSError)
@app.exception_handler(PoolTimeoutError)
async def db_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Database operational error on %s: %s", request.url.path, exc, exc_info=True)
    return JSONResponse(
        status_code=503,
        content={"detail": "Database temporarily unavailable. Please retry."},
    )


@app.exception_handler(RedisError)
async def redis_exception_handler(request: Request, exc: RedisError) -> JSONResponse:
    logger.error("Redis error on %s: %s", request.url.path, exc, exc_info=True)
    return JSONResponse(
        status_code=503,
        content={"detail": "Service temporarily unavailable. Please retry."},
    )


@app.exception_handler(BookingDomainException)
async def domain_exception_handler(request: Request, exc: BookingDomainException) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
    )


@app.get("/health", tags=["Infrastructure"])
async def health_check(
    db: Annotated[AsyncSession, Depends(get_db)],
    redis: Annotated[aioredis.Redis, Depends(get_redis)],
    response: Response,
) -> dict:
    health_report = {"status": "ok", "postgres": "unknown", "redis": "unknown"}

    try:
        await db.execute(text("SELECT 1"))
        health_report["postgres"] = "healthy"
    except Exception as e:
        health_report["postgres"] = f"unhealthy: {e}"
        health_report["status"] = "degraded"

    try:
        pong = await redis.ping()
        health_report["redis"] = "healthy" if pong else "unhealthy"
    except Exception as e:
        health_report["redis"] = f"unhealthy: {e}"
        health_report["status"] = "degraded"

    if health_report["status"] != "ok":
        response.status_code = 503

    return health_report


app.include_router(auth_router)
app.include_router(router)
