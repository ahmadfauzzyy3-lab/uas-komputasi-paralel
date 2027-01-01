# Worker transaksi: consumer antrean RabbitMQ (proses terpisah dari API)
import asyncio
import json
import logging
import os

import aio_pika
import asyncpg
import redis.asyncio as redis
from redis.exceptions import RedisError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")

QUEUE = "transaksi"
DLQ = "transaksi.dlq"
MAX_RETRY = 3
DB_ERRORS = (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError,
             asyncpg.AdminShutdownError, asyncpg.InterfaceError)


async def proses(transaction_id: int, pool, cache) -> None:
    async with pool.acquire() as conn:
        # Idempoten: transaksi yang sudah selesai tidak diproses lagi
        ada = await conn.fetchval(
            """UPDATE transactions SET status = 'processing', updated_at = now()
               WHERE id = $1 AND status IN ('pending', 'processing') RETURNING id""",
            transaction_id,
        )
    if not ada:
        log.info("Transaksi %s sudah diproses atau tidak ada, dilewati", transaction_id)
        return

    await asyncio.sleep(3)  # simulasi proses booking, tidak memblokir pesan lain

    async with pool.acquire() as conn:
        async with conn.transaction():  # BEGIN ... COMMIT
            # Baris transaksi dikunci supaya pesan dobel tidak mengurangi stok dua kali
            trx = await conn.fetchrow(
                "SELECT * FROM transactions WHERE id = $1 FOR UPDATE", transaction_id
            )
            if not trx or trx["status"] in ("completed", "failed"):
                return
            # Update bersyarat: stok hanya berkurang kalau masih cukup (tidak bisa minus)
            berhasil = await conn.fetchval(
                """UPDATE resources SET stok = stok - $1
                   WHERE id = $2 AND stok >= $1 RETURNING id""",
                trx["jumlah_unit"], trx["house_id"],
            )
            status = "completed" if berhasil else "failed"
            await conn.execute(
                "UPDATE transactions SET status = $1, updated_at = now() WHERE id = $2",
                status, transaction_id,
            )
    log.info("Transaksi %s -> %s", transaction_id, status)

    if berhasil:
        # Stok berubah, cache unit harus dihapus
        try:
            keys = [k async for k in cache.scan_iter("resource:list:*")]
            await cache.delete(f"resource:{trx['house_id']}", *keys)
        except (RedisError, OSError) as exc:
            log.warning("Gagal menghapus cache: %s", exc)


async def tangani(message, channel, pool, cache) -> None:
    percobaan = int(message.headers.get("x-retry", 0))
    try:
        await proses(int(json.loads(message.body)["transaction_id"]), pool, cache)
    except DB_ERRORS as exc:
        # Gangguan database bukan kesalahan pesan: kembalikan ke antrean, jangan dibuang
        log.warning("Database tidak tersedia, pesan dikembalikan ke antrean: %s", exc)
        await asyncio.sleep(5)
        await message.nack(requeue=True)
        return
    except Exception as exc:
        if percobaan >= MAX_RETRY:
            log.error("Gagal %s kali, pindah ke %s: %r", percobaan + 1, DLQ, exc)
            await message.reject(requeue=False)  # RabbitMQ meneruskannya ke dead-letter
            return
        delay = 2**percobaan  # 1, 2, 4 detik
        log.warning("Gagal (%r), percobaan ulang ke-%s dalam %s detik", exc, percobaan + 1, delay)
        await asyncio.sleep(delay)
        await channel.default_exchange.publish(
            aio_pika.Message(
                message.body,
                headers={"x-retry": percobaan + 1},
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=QUEUE,
        )
    # ack hanya setelah database berhasil diperbarui (atau salinan ulang sudah terkirim)
    await message.ack()


async def main() -> None:
    pool = await asyncpg.create_pool(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        database=os.environ["POSTGRES_DB"],
        min_size=2,
        max_size=10,
    )
    cache = redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379/0"), socket_connect_timeout=0.3, socket_timeout=0.3
    )
    # connect_robust: tersambung lagi otomatis kalau RabbitMQ sempat mati
    connection = await aio_pika.connect_robust(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        login=os.environ["RABBITMQ_USER"],
        password=os.environ["RABBITMQ_PASSWORD"],
    )
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=10)  # maksimal 10 pesan diproses bersamaan
        await channel.declare_queue(DLQ, durable=True)
        queue = await channel.declare_queue(
            QUEUE,
            durable=True,
            arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DLQ},
        )
        await queue.consume(lambda m: tangani(m, channel, pool, cache))
        log.info("Worker siap, menunggu pesan di antrean '%s'", QUEUE)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
