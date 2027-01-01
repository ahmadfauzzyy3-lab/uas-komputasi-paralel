# Cache Redis dengan pola cache-aside. Kalau Redis mati, API tetap jalan (fallback ke database)
import json
import logging
import os

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

log = logging.getLogger("uvicorn.error")

TTL = int(os.getenv("CACHE_TTL", "60"))  # masa berlaku cache dalam detik
ENABLED = os.getenv("CACHE_ENABLED", "true").lower() == "true"  # dimatikan saat benchmark

# Timeout pendek dan tanpa retry supaya request tidak lama menunggu saat Redis mati
client = redis.from_url(
    os.getenv("REDIS_URL", "redis://redis:6379/0"),
    decode_responses=True,
    socket_connect_timeout=0.3,
    socket_timeout=0.3,
    retry=Retry(NoBackoff(), 0),
)


async def get_cache(key: str):
    if not ENABLED:
        return None
    try:
        data = await client.get(key)
    except (RedisError, OSError) as exc:
        log.warning("Redis tidak tersedia, baca langsung dari database: %s", exc)
        return None
    return json.loads(data) if data else None


async def set_cache(key: str, value) -> None:
    if not ENABLED:
        return
    try:
        await client.set(key, json.dumps(value), ex=TTL)
    except (RedisError, OSError) as exc:
        log.warning("Gagal menyimpan cache %s: %s", key, exc)


async def invalidate_resource(resource_id: int | None = None) -> None:
    # Hapus cache detail dan semua halaman daftar setelah data berubah
    try:
        keys = [key async for key in client.scan_iter("resource:list:*")]
        if resource_id is not None:
            keys.append(f"resource:{resource_id}")
        if keys:
            await client.delete(*keys)
    except (RedisError, OSError) as exc:
        log.warning("Gagal menghapus cache: %s", exc)
