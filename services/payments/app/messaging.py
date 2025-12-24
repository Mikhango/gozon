from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from uuid import uuid4

import aio_pika
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, AsyncSession

from .models import PaymentsInbox, PaymentsOutbox, Account, PaymentsTransaction

log = logging.getLogger("payments.messaging")
logging.basicConfig(level=logging.INFO)

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
ORDERS_PAY_QUEUE = os.getenv("ORDERS_PAY_QUEUE", "orders.pay")
PAYMENTS_RESULT_QUEUE = os.getenv("PAYMENTS_RESULT_QUEUE", "payments.result")

OUTBOX_POLL_INTERVAL_SEC = float(os.getenv("OUTBOX_POLL_INTERVAL_SEC", "1"))


async def _connect_rabbit(stop: asyncio.Event) -> aio_pika.RobustConnection:
    while not stop.is_set():
        try:
            log.info("Connecting to RabbitMQ: %s", RABBITMQ_URL)
            return await aio_pika.connect_robust(RABBITMQ_URL, timeout=5)
        except Exception as e:
            log.exception("RabbitMQ connect failed: %s", e)
            await asyncio.sleep(1)
    raise RuntimeError("Stopped")


async def _handle_pay_order(session: AsyncSession, inbox_id: str, payload: dict):
    order_id = payload["order_id"]
    user_id = payload["user_id"]
    amount = int(payload["amount"])

    # Inbox (dedup by message_id/inbox_id)
    session.add(PaymentsInbox(message_id=inbox_id, received_at=datetime.now(timezone.utc)))
    await session.flush()

    # Idempotency by UNIQUE(order_id)
    tx = PaymentsTransaction(id=str(uuid4()), order_id=order_id, user_id=user_id, amount=amount, status="PENDING", created_at=datetime.now(timezone.utc))
    session.add(tx)
    await session.flush()

    acc = await session.get(Account, user_id)
    if acc is None:
        acc = Account(user_id=user_id, balance=0)
        session.add(acc)
        await session.flush()

    if acc.balance >= amount:
        acc.balance -= amount
        status = "FINISHED"
        reason = None
    else:
        status = "CANCELLED"
        reason = "INSUFFICIENT_FUNDS"

    tx.status = status
    tx.reason = reason

    # Outbox result
    out_id = str(uuid4())
    session.add(
        PaymentsOutbox(
            id=out_id,
            type="PaymentResult",
            payload={"order_id": order_id, "user_id": user_id, "status": status},
            created_at=datetime.now(timezone.utc),
            processed_at=None,
        )
    )


async def consume_pay_orders_loop(SessionLocal: async_sessionmaker[AsyncSession], stop: asyncio.Event):
    connection = await _connect_rabbit(stop)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(ORDERS_PAY_QUEUE, durable=True)

        async with queue.iterator() as it:
            async for message in it:
                if stop.is_set():
                    break
                async with message.process(ignore_processed=True):
                    try:
                        payload = json.loads(message.body.decode("utf-8"))
                        order_id = payload.get("order_id")
                        user_id = payload.get("user_id")
                        inbox_id = message.message_id or (f"order:{order_id}" if order_id else str(uuid4()))

                        log.info("Received PayOrder order_id=%s user_id=%s inbox_id=%s", order_id, user_id, inbox_id)

                        async with SessionLocal() as session:
                            # dedup
                            if await session.get(PaymentsInbox, inbox_id) is not None:
                                continue

                            await _handle_pay_order(session, inbox_id, payload)
                            await session.commit()
                    except Exception as e:
                        log.exception("Consume pay order error: %s", e)


async def publish_outbox_loop(SessionLocal: async_sessionmaker[AsyncSession], stop: asyncio.Event):
    connection = await _connect_rabbit(stop)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        exchange = channel.default_exchange
        await channel.declare_queue(PAYMENTS_RESULT_QUEUE, durable=True)

        while not stop.is_set():
            try:
                async with SessionLocal() as session:
                    stmt = (
                        select(PaymentsOutbox)
                        .where(PaymentsOutbox.processed_at.is_(None))
                        .order_by(PaymentsOutbox.created_at.asc())
                        .limit(50)
                    )
                    rows = (await session.execute(stmt)).scalars().all()
                    if not rows:
                        await asyncio.sleep(OUTBOX_POLL_INTERVAL_SEC)
                        continue

                    for msg in rows:
                        body = json.dumps(msg.payload).encode("utf-8")
                        rmq_msg = aio_pika.Message(
                            body=body,
                            message_id=msg.id,
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            content_type="application/json",
                        )
                        await exchange.publish(rmq_msg, routing_key=PAYMENTS_RESULT_QUEUE)
                        log.info("Published payment result msg_id=%s payload=%s", msg.id, msg.payload)

                        await session.execute(
                            update(PaymentsOutbox)
                            .where(PaymentsOutbox.id == msg.id)
                            .values(processed_at=datetime.now(timezone.utc))
                        )
                    await session.commit()
            except Exception as e:
                log.exception("Outbox publish error: %s", e)
                await asyncio.sleep(1)
