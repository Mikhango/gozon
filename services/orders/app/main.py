from __future__ import annotations

import os, uuid, asyncio
from fastapi import FastAPI, Depends, Header, HTTPException, WebSocket, WebSocketDisconnect
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .db import engine, SessionLocal, get_session
from .models import Base, Order, OrdersOutbox
from .schema import CreateOrderRequest, OrderResponse
from .ws import WSNotifier
from .messaging import publish_outbox_loop, consume_payment_results_loop, redis_fanout_loop

SERVICE_NAME = os.getenv("SERVICE_NAME", "orders")

app = FastAPI(
    title=f"Orders Service ({SERVICE_NAME})",
    version="1.0.0",
    docs_url="/orders/docs",
    openapi_url="/orders/openapi.json",
    redoc_url=None,
)

ws_notifier = WSNotifier()
_stop = asyncio.Event()
_tasks: list[asyncio.Task] = []

def _log_task_result(task: asyncio.Task):
    try:
        task.result()
    except asyncio.CancelledError:
        pass
    except Exception:
        import traceback
        traceback.print_exc()


def require_user_id(x_user_id: str | None) -> str:
    if not x_user_id:
        raise HTTPException(status_code=400, detail="X-User-Id header required")
    return x_user_id

@app.on_event("startup")
async def startup():
    # IMPORTANT: two Orders instances start одновременно.
    # В Postgres создание таблицы создаёт также row-type с тем же именем.
    # Если два инстанса делают CREATE TABLE одновременно, можно поймать гонку вида:
    # "duplicate key value violates unique constraint pg_type_typname_nsp_index".
    # Решение: взять advisory lock на время create_all.
    from sqlalchemy import text
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_lock(42424242)"))
        try:
            await conn.run_sync(Base.metadata.create_all)
        finally:
            await conn.execute(text("SELECT pg_advisory_unlock(42424242)"))

    t = asyncio.create_task(publish_outbox_loop(SessionLocal, _stop))
    t.add_done_callback(_log_task_result)
    _tasks.append(t)
    t = asyncio.create_task(consume_payment_results_loop(SessionLocal, ws_notifier, _stop))
    t.add_done_callback(_log_task_result)
    _tasks.append(t)
    t = asyncio.create_task(redis_fanout_loop(ws_notifier, _stop))
    t.add_done_callback(_log_task_result)
    _tasks.append(t)

@app.on_event("shutdown")
async def shutdown():
    _stop.set()
    for t in _tasks:
        t.cancel()

@app.post("/orders/orders", response_model=OrderResponse)
async def create_order(
    req: CreateOrderRequest,
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    order_id = str(uuid.uuid4())

    order = Order(
        id=order_id,
        user_id=user_id,
        amount=req.amount,
        description=req.description,
        status="NEW"
    )
    message_id = str(uuid.uuid4())
    outbox = OrdersOutbox(
        id=message_id,
        aggregate_id=order_id,
        type="PayOrder",
        payload={
            "order_id": order_id,
            "user_id": user_id,
            "amount": req.amount
        }
    )

    session.add(order)
    session.add(outbox)
    await session.commit()

    return OrderResponse(
        id=order.id,
        user_id=order.user_id,
        amount=order.amount,
        description=order.description,
        status=order.status
    )

@app.get("/orders/orders", response_model=list[OrderResponse])
async def list_orders(
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    rows = (await session.execute(select(Order).where(Order.user_id == user_id).order_by(Order.created_at.desc()))).scalars().all()
    return [
        OrderResponse(
            id=o.id, user_id=o.user_id, amount=o.amount, description=o.description, status=o.status
        )
        for o in rows
    ]

@app.get("/orders/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: str,
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    order = await session.get(Order, order_id)
    if order is None or order.user_id != user_id:
        raise HTTPException(status_code=404, detail="Order not found")
    return OrderResponse(
        id=order.id, user_id=order.user_id, amount=order.amount, description=order.description, status=order.status
    )

@app.websocket("/orders/ws")
async def ws_endpoint(ws: WebSocket, user_id: str):
    await ws_notifier.connect(user_id, ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        await ws_notifier.disconnect(user_id, ws)