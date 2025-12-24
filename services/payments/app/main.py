from __future__ import annotations

import asyncio
from fastapi import FastAPI, Depends, Header, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from .db import engine, SessionLocal, get_session
from .models import Base, Account
from .schema import TopUpRequest, BalanceResponse
from .messaging import consume_pay_orders_loop, publish_outbox_loop

app = FastAPI(
    title="Payments Service",
    version="1.0.0",
    docs_url="/payments/docs",
    openapi_url="/payments/openapi.json",
    redoc_url=None,
)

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
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    t = asyncio.create_task(consume_pay_orders_loop(SessionLocal, _stop))
    t.add_done_callback(_log_task_result)
    _tasks.append(t)
    t = asyncio.create_task(publish_outbox_loop(SessionLocal, _stop))
    t.add_done_callback(_log_task_result)
    _tasks.append(t)

@app.on_event("shutdown")
async def shutdown():
    _stop.set()
    for t in _tasks:
        t.cancel()

@app.post("/payments/accounts")
async def create_account(
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    acc = await session.get(Account, user_id)
    if acc is None:
        session.add(Account(user_id=user_id, balance=0))
        await session.commit()
        return {"ok": True, "created": True}
    return {"ok": True, "created": False}

@app.post("/payments/accounts/topup", response_model=BalanceResponse)
async def top_up(
    req: TopUpRequest,
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    acc = await session.get(Account, user_id, with_for_update=True)
    if acc is None:
        raise HTTPException(status_code=404, detail="Account not found")
    acc.balance += req.amount
    await session.commit()
    return BalanceResponse(user_id=user_id, balance=acc.balance)

@app.get("/payments/accounts/balance", response_model=BalanceResponse)
async def get_balance(
    session: AsyncSession = Depends(get_session),
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
):
    user_id = require_user_id(x_user_id)
    acc = await session.get(Account, user_id)
    if acc is None:
        raise HTTPException(status_code=404, detail="Account not found")
    return BalanceResponse(user_id=user_id, balance=acc.balance)