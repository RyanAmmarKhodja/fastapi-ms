"""orders-service: accepts orders, tracks their state from inventory events."""
import json
import os
from contextlib import asynccontextmanager

import aio_pika
import asyncpg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq/")

EXCHANGE = "orders"
QUEUE = "orders.order-status"
TERMINAL = ("SUCCESSFUL", "ERROR")


# ---------- repository ----------

class OrdersRepo:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def init_schema(self):
        await self.pool.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                id          SERIAL PRIMARY KEY,
                item_id     INTEGER NOT NULL,
                quantity    INTEGER NOT NULL CHECK (quantity > 0),
                state       TEXT NOT NULL DEFAULT 'NEW',
                reason      TEXT,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )

    async def insert(self, item_id: int, quantity: int):
        row = await self.pool.fetchrow(
            "INSERT INTO orders (item_id, quantity) VALUES ($1, $2) RETURNING *",
            item_id, quantity,
        )
        return dict(row)

    async def get(self, order_id: int):
        row = await self.pool.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        return dict(row) if row else None

    async def list(self, limit: int = 50):
        rows = await self.pool.fetch("SELECT * FROM orders ORDER BY id DESC LIMIT $1", limit)
        return [dict(r) for r in rows]

    async def update_status(self, order_id: int, state: str, reason: str | None = None):
        # Never move an order out of a final state (e.g. a late PENDING).
        await self.pool.execute(
            "UPDATE orders SET state = $2, reason = $3 "
            "WHERE id = $1 AND state <> ALL($4::text[])",
            order_id, state, reason, list(TERMINAL),
        )


# ---------- messaging ----------

async def handle_status(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process(requeue=False):
        event = json.loads(message.body)
        await app.state.repo.update_status(
            event["order_id"], event["state"], event.get("reason")
        )


# ---------- app ----------

@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool(DATABASE_URL)
    app.state.repo = OrdersRepo(pool)
    await app.state.repo.init_schema()

    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await conn.channel()
    # prefetch 1 keeps PENDING -> SUCCESSFUL/ERROR applied in publish order.
    await channel.set_qos(prefetch_count=1)
    app.state.exchange = await channel.declare_exchange(
        EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
    )

    queue = await channel.declare_queue(QUEUE, durable=True)
    await queue.bind(app.state.exchange, "order.pending")
    await queue.bind(app.state.exchange, "order.confirmed")
    await queue.consume(handle_status)

    yield

    await conn.close()
    await pool.close()


app = FastAPI(title="orders-service", lifespan=lifespan)


class OrderIn(BaseModel):
    item_id: int
    quantity: int = Field(gt=0)


@app.post("/orders", status_code=201)
async def create_order(body: OrderIn):
    order = await app.state.repo.insert(body.item_id, body.quantity)
    await app.state.exchange.publish(
        aio_pika.Message(
            json.dumps(
                {"order_id": order["id"], "item_id": order["item_id"], "quantity": order["quantity"]}
            ).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={"source": "orders-service"},
        ),
        routing_key="order.created",
    )
    return order


@app.get("/orders")
async def list_orders():
    return await app.state.repo.list()


@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    order = await app.state.repo.get(order_id)
    if not order:
        raise HTTPException(404, "order not found")
    return order
