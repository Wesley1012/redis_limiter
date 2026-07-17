from contextlib import asynccontextmanager
from functools import lru_cache
from redis.asyncio import Redis
from time import time
import random
from fastapi import FastAPI, HTTPException, status, Request, Body


@lru_cache
def get_redis() -> Redis:
    return Redis(host="localhost", port=6379, decode_responses=True)


class RateLimiter:
    def __init__(self, redis: Redis):
        self._redis = redis

    async def is_limited(self,
                         ip_address: str,
                         endpoint: str,
                         max_requests: int,
                         window_seconds: int,
                         ) -> bool:
        key = f"rate_limiter:{endpoint}:{ip_address}"

        current_ms = time() * 1000
        window_start_ms = current_ms - window_seconds * 1000
        current_request = f"{time() * 1000}-{random.randint(0, 100_000)}"

        async with self._redis.pipeline() as pipe:
            await pipe.zremrangebyscore(key, 0, window_start_ms)
            await pipe.zcard(key)
            await pipe.zadd(key, {current_request: current_ms})
            await pipe.expire(key, window_seconds)

            res = await pipe.execute()

        _, current_count, _, _ = res
        return current_count >= max_requests


@asynccontextmanager
async def lifespan(app: FastAPI):
    redis = get_redis()
    try:
        await redis.ping()
        print("Redis работает")
        app.state.redis = redis
        app.state.rate_limiter = RateLimiter(redis)
        yield
    except Exception as e:
        print(f"Ошибка подключения к Redis: {e}")
        raise
    finally:
        await redis.aclose()
        print("Redis отключен")


app = FastAPI(lifespan=lifespan)


# Корневой эндпоинт
@app.get("/")
async def root():
    return {"message": "API работает", "endpoints": ["/sql_code", "/api/lead", "/health"]}


# Ваш существующий эндпоинт
@app.post("/sql_code")
async def send_sql_code(
        request: Request,
        code: str = Body(embed=True)
):
    client_ip = request.client.host if request.client else "unknown"

    rate_limiter = app.state.rate_limiter
    is_limited = await rate_limiter.is_limited(
        ip_address=client_ip,
        endpoint="/sql_code",
        max_requests=5,
        window_seconds=10
    )

    if is_limited:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many requests"
        )

    return {"ok": True, "code": code, "ip": client_ip}


# Новый эндпоинт для /api/lead
@app.get("/api/lead")
async def get_lead(request: Request):
    client_ip = request.client.host if request.client else "unknown"

    rate_limiter = app.state.rate_limiter
    is_limited = await rate_limiter.is_limited(
        ip_address=client_ip,
        endpoint="/api/lead",
        max_requests=5,  # 5 запросов
        window_seconds=5  # за 5 секунд
    )

    if is_limited:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many requests"
        )

    return {"lead": "data", "ip": client_ip}


# Эндпоинт для проверки здоровья
@app.get("/health")
async def health():
    try:
        redis = app.state.redis
        await redis.ping()
        return {"status": "healthy", "redis": "connected"}
    except:
        return {"status": "unhealthy", "redis": "disconnected"}