from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import aio_pika
import redis.asyncio as redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, AsyncSession

from .models import OrdersOutbox, Order

log = logging.getLogger("orders.messaging")
logging.basicConfig(level=logging.INFO)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
ORDERS_PAY_QUEUE = os.getenv("ORDERS_PAY_QUEUE", "orders.pay")
PAYMENTS_RESULT_QUEUE = os.getenv("PAYMENTS_RESULT_QUEUE", "payments.result")

OUTBOX_POLL_INTERVAL_SEC = float(os.getenv("OUTBOX_POLL_INTERVAL_SEC", "1"))
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
REDIS_CHANNEL = "orders.status.changed"


async def _connect_rabbit(stop: asyncio.Event) -> aio_pika.RobustConnection:
    while not stop.is_set():
        try:
            log.info("Connecting to RabbitMQ: %s", RABBITMQ_URL)
            return await aio_pika.connect_robust(RABBITMQ_URL, timeout=5)
        except Exception as e:
            log.exception("RabbitMQ connect failed: %s", e)
            await asyncio.sleep(1)
    raise RuntimeError("Stopped")


async def publish_outbox_loop(SessionLocal: async_sessionmaker[AsyncSession], stop: asyncio.Event):
    # Transactional Outbox publisher: OrdersOutbox -> RabbitMQ orders.pay
    connection = await _connect_rabbit(stop)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        exchange = channel.default_exchange
        await channel.declare_queue(ORDERS_PAY_QUEUE, durable=True)

        while not stop.is_set():
            try:
                async with SessionLocal() as session:
                    stmt = (
                        select(OrdersOutbox)
                        .where(OrdersOutbox.processed_at.is_(None))
                        .order_by(OrdersOutbox.created_at.asc())
                        .limit(20)
                    )
                    rows = (await session.execute(stmt)).scalars().all()
                    if not rows:
                        await asyncio.sleep(OUTBOX_POLL_INTERVAL_SEC)
                        continue

                    for msg in rows:
                        payload = msg.payload or {}
                        body = json.dumps(payload).encode("utf-8")
                        message = aio_pika.Message(
                            body=body,
                            message_id=msg.id,
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            content_type="application/json",
                        )

                        await exchange.publish(message, routing_key=ORDERS_PAY_QUEUE)
                        log.info("Published PayOrder order_id=%s msg_id=%s", msg.aggregate_id, msg.id)

                        await session.execute(
                            update(OrdersOutbox)
                            .where(OrdersOutbox.id == msg.id)
                            .values(processed_at=datetime.now(timezone.utc))
                        )
                    await session.commit()
            except Exception as e:
                log.exception("Outbox publish error: %s", e)
                await asyncio.sleep(1)


async def consume_payment_results_loop(SessionLocal: async_sessionmaker[AsyncSession], ws_notifier, stop: asyncio.Event):
    # ws_notifier is kept for backward compatibility; notifications are sent via Redis
    # Consume payments.result and update order status
    connection = await _connect_rabbit(stop)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(PAYMENTS_RESULT_QUEUE, durable=True)

        async with queue.iterator() as it:
            async for message in it:
                if stop.is_set():
                    break
                async with message.process(ignore_processed=True):
                    try:
                        payload = json.loads(message.body.decode("utf-8"))
                        order_id = payload["order_id"]
                        status = payload["status"]  # FINISHED / CANCELLED

                        async with SessionLocal() as session:
                            order = await session.get(Order, order_id)
                            if order is None:
                                continue
                            if order.status != status:
                                order.status = status
                                await session.commit()
                                log.info("Order status updated: order_id=%s status=%s", order_id, status)

                        # notify websocket via redis (fanout)
                        r = redis.from_url(REDIS_URL, decode_responses=True)
                        await r.publish(REDIS_CHANNEL, json.dumps({"user_id": payload["user_id"], "order_id": order_id, "status": status}))
                        await r.close()
                    except Exception as e:
                        log.exception("Consume payment result error: %s", e)


async def redis_fanout_loop(ws_notifier, stop: asyncio.Event):
    # ws_notifier is kept for backward compatibility; websocket notifications are pushed elsewhere.

    # Placeholder (websocket notifier may subscribe to REDIS_CHANNEL elsewhere)
    # Keep loop for symmetry; no-op.
    while not stop.is_set():
        await asyncio.sleep(3600)
