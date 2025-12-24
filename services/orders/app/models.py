from __future__ import annotations
from sqlalchemy import String, BigInteger, DateTime, Text, JSON, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

class Base(DeclarativeBase):
    pass

class Order(Base):
    __tablename__ = "orders"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(64), index=True)
    amount: Mapped[int] = mapped_column(BigInteger)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(16), index=True)  # NEW / FINISHED / CANCELLED
    created_at: Mapped[object] = mapped_column(DateTime(timezone=True), server_default=func.now())

class OrdersOutbox(Base):
    __tablename__ = "orders_outbox"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)  # message_id
    aggregate_id: Mapped[str] = mapped_column(String(36), index=True)  # order_id
    type: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[object] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[object | None] = mapped_column(DateTime(timezone=True), nullable=True)
