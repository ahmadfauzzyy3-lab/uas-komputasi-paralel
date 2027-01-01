# Producer RabbitMQ: API hanya mengirim pesan, pemrosesan dilakukan worker
import asyncio
import json
import logging
import os

import aio_pika
from aio_pika.exceptions import AMQPError

log = logging.getLogger("uvicorn.error")

QUEUE = "transaksi"
DLQ = "transaksi.dlq"
MAX_RETRY = 3  # percobaan ulang setelah percobaan pertama
TIMEOUT = 2  # detik

_connection = None
_channel = None
_lock = asyncio.Lock()  # supaya koneksi tidak dibuat dobel oleh request bersamaan


class BrokerUnavailable(Exception):
    pass


async def _get_channel():
    global _connection, _channel
    async with _lock:
        if _channel is None or _channel.is_closed or _connection.is_closed:
            await close_broker()
            _connection = await aio_pika.connect(
                host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
                port=int(os.getenv("RABBITMQ_PORT", "5672")),
                login=os.environ["RABBITMQ_USER"],
                password=os.environ["RABBITMQ_PASSWORD"],
                timeout=TIMEOUT,
            )
            # Publisher confirms aktif: publish dianggap berhasil kalau broker sudah menerima
            _channel = await _connection.channel()
            # Antrean utama dan dead-letter dibuat durable (tidak hilang saat restart)
            await _channel.declare_queue(DLQ, durable=True)
            await _channel.declare_queue(
                QUEUE,
                durable=True,
                arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DLQ},
            )
        return _channel


async def publish_transaction(transaction_id: int) -> None:
    body = json.dumps({"transaction_id": transaction_id}).encode()
    for attempt in range(MAX_RETRY + 1):
        try:
            channel = await asyncio.wait_for(_get_channel(), TIMEOUT * 2)
            await asyncio.wait_for(
                channel.default_exchange.publish(
                    aio_pika.Message(body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
                    routing_key=QUEUE,
                ),
                TIMEOUT,
            )
            return
        except (AMQPError, OSError, asyncio.TimeoutError, RuntimeError) as exc:
            await close_broker()
            if attempt == MAX_RETRY:
                log.error("RabbitMQ tetap gagal setelah %s percobaan ulang: %s", MAX_RETRY, exc)
                raise BrokerUnavailable from exc
            delay = 0.5 * 2**attempt  # exponential backoff: 0.5, 1, 2 detik
            log.warning("RabbitMQ gagal, percobaan ulang ke-%s dalam %s detik", attempt + 1, delay)
            await asyncio.sleep(delay)


async def close_broker() -> None:
    global _connection, _channel
    connection, _connection, _channel = _connection, None, None
    if connection and not connection.is_closed:
        try:
            await asyncio.wait_for(connection.close(), TIMEOUT)
        except (AMQPError, OSError, asyncio.TimeoutError):
            pass
