"""inventory-service: owns item stock, reacts to new orders."""
import asyncio
import json
import os
import time
from contextlib import asynccontextmanager

import aio_pika
import asyncpg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .metrics import ORDER_DURATION, ORDERS_PROCESSED, setup_metrics

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq/")
# Artificial delay so the flow is visible in the monitor.
PROCESSING_DELAY = float(os.getenv("PROCESSING_DELAY_SECONDS", "1"))

EXCHANGE = "orders"
QUEUE = "inventory.order-created"

SEED = [("apple", 10), ("banana", 5), ("cherry", 2)]


# ---------- repository ----------

class InventoryRepo:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def init_schema(self):
        await self.pool.execute(
            """
            CREATE TABLE IF NOT EXISTS items (
                id          SERIAL PRIMARY KEY,
                item_name   TEXT UNIQUE NOT NULL,
                quantity    INTEGER NOT NULL CHECK (quantity >= 0),
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        if await self.pool.fetchval("SELECT count(*) FROM items") == 0:
            await self.pool.executemany(
                "INSERT INTO items (item_name, quantity) VALUES ($1, $2)", SEED
            )

    async def list_items(self):
        rows = await self.pool.fetch("SELECT * FROM items ORDER BY id")
        return [dict(r) for r in rows]

    async def create_item(self, item_name: str, quantity: int):
        row = await self.pool.fetchrow(
            "INSERT INTO items (item_name, quantity) VALUES ($1, $2) RETURNING *",
            item_name, quantity,
        )
        return dict(row)

    async def decrease_quantity(self, item_id: int, quantity: int) -> str | None:
        """Atomically decrease stock. Returns None on success, else an error reason."""
        new_qty = await self.pool.fetchval(
            "UPDATE items SET quantity = quantity - $2 "
            "WHERE id = $1 AND quantity >= $2 RETURNING quantity",
            item_id, quantity,
        )
        if new_qty is not None:
            return None
        exists = await self.pool.fetchval("SELECT 1 FROM items WHERE id = $1", item_id)
        return "insufficient stock" if exists else "item not found"


# ---------- messaging ----------

class Broker:
    def __init__(self, exchange: aio_pika.abc.AbstractExchange):
        self.exchange = exchange

    async def _publish(self, routing_key: str, body: dict):
        await self.exchange.publish(
            aio_pika.Message(
                json.dumps(body).encode(),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers={"source": "inventory-service"},
            ),
            routing_key=routing_key,
        )

    async def ack_order(self, order_id: int):
        """Tell orders-service we received the order and are working on it."""
        await self._publish("order.pending", {"order_id": order_id, "state": "PENDING"})

    async def confirm_order(self, order_id: int, state: str, reason: str | None = None):
        """Final outcome: SUCCESSFUL or ERROR."""
        await self._publish(
            "order.confirmed", {"order_id": order_id, "state": state, "reason": reason}
        )


async def handle_order_created(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process(requeue=False):
        state = "CRASHED"  # metrics only: stays CRASHED if anything below raises
        start = time.perf_counter()
        try:
            order = json.loads(message.body)
            broker: Broker = app.state.broker
            repo: InventoryRepo = app.state.repo

            await broker.ack_order(order["order_id"])
            await asyncio.sleep(PROCESSING_DELAY)

            error = await repo.decrease_quantity(order["item_id"], order["quantity"])
            if error:
                await broker.confirm_order(order["order_id"], "ERROR", error)
                state = "ERROR"
            else:
                await broker.confirm_order(order["order_id"], "SUCCESSFUL")
                state = "SUCCESSFUL"
        finally:
            ORDERS_PROCESSED.labels(state).inc()
            ORDER_DURATION.observe(time.perf_counter() - start)


# ---------- app ----------

@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool(DATABASE_URL)
    app.state.repo = InventoryRepo(pool)
    await app.state.repo.init_schema()

    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await conn.channel()
    await channel.set_qos(prefetch_count=10)
    exchange = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    app.state.broker = Broker(exchange)

    queue = await channel.declare_queue(QUEUE, durable=True)
    await queue.bind(exchange, "order.created")
    await queue.consume(handle_order_created)

    yield

    await conn.close()
    await pool.close()


app = FastAPI(title="inventory-service", lifespan=lifespan)
setup_metrics(app)  # adds /metrics/ and measures every HTTP request


class ItemIn(BaseModel):
    item_name: str
    quantity: int


@app.get("/items")
async def list_items():
    return await app.state.repo.list_items()


@app.post("/items", status_code=201)
async def create_item(body: ItemIn):
    try:
        return await app.state.repo.create_item(body.item_name, body.quantity)
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "item already exists")
    except asyncpg.CheckViolationError:
        raise HTTPException(422, "quantity must be >= 0")
