from typing import AsyncGenerator

import redis.asyncio as aioredis
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


class Settings(BaseSettings):
    POSTGRES_USER: str = "flight_user"
    POSTGRES_PASSWORD: str = "flight_pass"
    POSTGRES_SERVER: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "flight_db"

    REDIS_URL: str = "redis://localhost:6379"
    REDIS_MAX_CONNECTIONS: int = 2000

    JWT_SECRET_KEY: str = Field(min_length=32)
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 15
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    RATE_LIMIT_RESERVE_TIMES: int = 10
    RATE_LIMIT_RESERVE_SECONDS: int = 10

    RATE_LIMIT_AUTH_TIMES: int = 5
    RATE_LIMIT_AUTH_SECONDS: int = 60

    RATE_LIMIT_LOGIN_EMAIL_TIMES: int = 10
    RATE_LIMIT_LOGIN_EMAIL_SECONDS: int = 900

    FORWARDED_ALLOW_IPS: str = "127.0.0.1"

    SEAT_MAP_CACHE_TTL: int = 7200

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def pg_dsn(self) -> str:
        return (
            f"postgresql+asyncpg://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}"
            f"@{self.POSTGRES_SERVER}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

settings = Settings()


# postgres async connection pool
engine = create_async_engine(
    settings.pg_dsn,
    pool_size=10,
    max_overflow=20,
    pool_timeout=5,
    pool_pre_ping=True,
    echo=False,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    expire_on_commit=False,
)

# redis connection pool
redis_pool = aioredis.ConnectionPool.from_url(
    settings.REDIS_URL,
    max_connections=settings.REDIS_MAX_CONNECTIONS,
    decode_responses=True,
)


# dependency for fastapi route to get db session
async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session


# dependency for fastapi route to get redis client
async def get_redis() -> AsyncGenerator[aioredis.Redis, None]:
    client = aioredis.Redis(connection_pool=redis_pool)
    try:
        yield client
    finally:
        await client.aclose()
