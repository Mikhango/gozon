# GoZon

Функциональность:
- FastAPI (Swagger на `/orders/docs` и `/payments/docs`)
- PostgreSQL (async SQLAlchemy)
- RabbitMQ (at-least-once доставка)
- Transactional Outbox (Orders + Payments)
- Transactional Inbox (Payments)
- effectively exactly once списание (UNIQUE(order_id))
- WebSocket пуши по статусу заказа
- 2 инстанса Orders + Redis Pub/Sub для корректной доставки пушей

## Старт

```bash
docker compose up --build
```

## Проверка (Windows cmd.exe)

### Payments
```bash
curl -X POST http://localhost:8080/payments/accounts -H "X-User-Id: u1"
curl -X POST http://localhost:8080/payments/accounts/topup -H "X-User-Id: u1" -H "Content-Type: application/json" -d "{\"amount\":1000}"
curl http://localhost:8080/payments/accounts/balance -H "X-User-Id: u1"
```

### Orders
```bash
curl -X POST http://localhost:8080/orders/orders -H "X-User-Id: u1" -H "Content-Type: application/json" -d "{\"amount\":500,\"description\":\"New Year gift\"}"
curl http://localhost:8080/orders/orders -H "X-User-Id: u1"
```

### WebSocket
`ws://localhost:8080/orders/ws?user_id=u1`

## RabbitMQ UI
`http://localhost:15672` (guest/guest)
