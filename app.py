from contextlib import asynccontextmanager
from functools import lru_cache
from redis.asyncio import Redis
from time import time
import random
from fastapi import FastAPI, HTTPException, status, Request, Body
from fastapi.responses import JSONResponse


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


# Middleware для автоматического ограничения всех запросов
@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    # Пропускаем health check
    if request.url.path == "/health":
        return await call_next(request)

    client_ip = request.client.host if request.client else "unknown"
    rate_limiter = request.app.state.rate_limiter

    # Настройки для разных эндпоинтов
    limits = {
        "/sql_code": (10, 60),  # 10 запросов в минуту
        "/api/lead": (5, 30),  # 5 запросов в 30 секунд
    }

    # Получаем настройки для конкретного эндпоинта
    limit_config = limits.get(request.url.path, (20, 60))  # по умолчанию 20 в минуту

    is_limited = await rate_limiter.is_limited(
        ip_address=client_ip,
        endpoint=request.url.path,
        max_requests=limit_config[0],
        window_seconds=limit_config[1]
    )

    if is_limited:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={"detail": "Too many requests", "limit": limit_config[0], "window": limit_config[1]}
        )

    response = await call_next(request)
    return response


@app.get("/")
async def root():
    return {"message": "API работает", "endpoints": ["/sql_code", "/api/lead", "/health"]}


@app.post("/sql_code")
async def send_sql_code(
        code: str = Body(embed=True)
):
    return {"ok": True, "code": code}


@app.get("/api/lead")
async def get_lead():
    return {"lead": "data"}


@app.get("/health")
async def health():
    try:
        redis = app.state.redis
        await redis.ping()
        return {"status": "healthy", "redis": "connected"}
    except:
        return {"status": "unhealthy", "redis": "disconnected"}