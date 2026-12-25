"""monitor: taps every message on the `orders` exchange and streams it to a browser (SSE)."""
import asyncio
import itertools
import json
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import aio_pika
from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq/")
EXCHANGE = "orders"

history: deque[dict] = deque(maxlen=500)
subscribers: set[asyncio.Queue] = set()
seq = itertools.count(1)
BOOT = datetime.now(timezone.utc).isoformat()  # lets the page notice a monitor restart


async def on_message(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process():
        try:
            body = json.loads(message.body)
        except ValueError:
            body = message.body.decode(errors="replace")
        event = {
            "seq": next(seq),
            "boot": BOOT,
            "ts": datetime.now(timezone.utc).isoformat(),
            "routing_key": message.routing_key,
            "source": (message.headers or {}).get("source", "?"),
            "body": body,
        }
        history.append(event)
        for q in subscribers:
            q.put_nowait(event)


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await conn.channel()
    exchange = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    # Private, throwaway queue: sees a copy of everything, steals nothing from the services.
    queue = await channel.declare_queue(exclusive=True, auto_delete=True)
    await queue.bind(exchange, "#")
    await queue.consume(on_message)
    yield
    await conn.close()


app = FastAPI(title="monitor", lifespan=lifespan)


@app.get("/")
async def index():
    return FileResponse(Path(__file__).parent / "index.html")


@app.get("/history")
async def get_history():
    return list(history)


@app.get("/events")
async def events():
    async def stream():
        q: asyncio.Queue = asyncio.Queue()
        subscribers.add(q)
        try:
            yield ": connected\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            subscribers.discard(q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
