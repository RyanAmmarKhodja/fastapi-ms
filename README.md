# fast-orchestrator

An experimental project with two FastAPI microservices, each with its own Postgres
database. They coordinate an order through RabbitMQ events (choreography: no central
orchestrator, and the services never call each other over HTTP). A small monitor
shows every message as it happens.

![architecture sketch](docs/image.png)

## Run it

```bash
docker compose up -d --build
```

| What | URL |
|---|---|
| **Monitor UI** | http://localhost:81/monitor/ |
| Orders API (via gateway) | http://localhost:81/api/orders/orders |
| Inventory API (via gateway) | http://localhost:81/api/inventory/items |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin / admin) |
| RabbitMQ management | http://localhost:15672 (guest / guest) |
| Services directly | inventory `:8001`, orders `:8002`, monitor `:8003` (Swagger at `/docs`) |

```bash
# place an order
curl -X POST localhost:81/api/orders/orders -H 'content-type: application/json' \
     -d '{"item_id": 1, "quantity": 2}'
# then watch its state go NEW → PENDING → SUCCESSFUL
curl localhost:81/api/orders/orders
```

Inventory is seeded on first start with `apple: 10`, `banana: 5`, `cherry: 2`.
`PROCESSING_DELAY_SECONDS` (default `1`) slows inventory down on purpose so you can
see the `PENDING` phase. Set it to `0` for full speed: `PROCESSING_DELAY_SECONDS=0 docker compose up -d`.

## Components / actors

| Actor | Role |
|---|---|
| **End user** | Calls the API through the gateway (curl or the monitor's buttons). |
| **nginx** (`:81`) | API gateway. Routes `/api/orders/*`, `/api/inventory/*` and `/monitor/*`, and rate-limits the APIs (10 r/s, burst 20). |
| **orders-service** | Owns `orders-db`. Accepts orders, publishes `order.created`, and consumes status events to update the order's state. |
| **inventory-service** | Owns `inventory-db`. Consumes `order.created`, reserves stock, and publishes `order.pending` then `order.confirmed`. |
| **RabbitMQ** | One durable **topic exchange** named `orders`, with one durable queue per consumer. |
| **monitor** | Read-only tap: an exclusive auto-delete queue bound to `#` sees a copy of every message and streams it to the browser (SSE). It takes no part in the flow. |
| **Prometheus** (`:9090`) | Scrapes inventory-service's metrics every 5s, stores them and evaluates the alert rules. |
| **Grafana** (`:3000`) | Draws dashboards from the data in Prometheus. |
| **inventory-db / orders-db** | Separate Postgres 15 instances (database-per-service). |

## Data model

```
inventory-db.items                       orders-db.orders
───────────────────                      ────────────────────────────────────
id          serial PK                    id          serial PK
item_name   text unique                  item_id     int        (refers to items.id in the other DB — no FK)
quantity    int  CHECK (>= 0)            quantity    int        CHECK (> 0)
created_at  timestamptz                  state       text       NEW | PENDING | SUCCESSFUL | ERROR
                                         reason      text       why it failed, if it did
                                         created_at  timestamptz
```

Tables are created on startup (`CREATE TABLE IF NOT EXISTS`); there are no migrations.

## Messaging

Exchange `orders` (topic, durable). Messages are JSON, persistent, and carry a
`source` header naming the publisher.

| Routing key | Publisher (method) | Consumer queue | Body |
|---|---|---|---|
| `order.created` | orders-service (`create_order`) | `inventory.order-created` | `{order_id, item_id, quantity}` |
| `order.pending` | inventory-service (`ack_order`) | `orders.order-status` | `{order_id, state: "PENDING"}` |
| `order.confirmed` | inventory-service (`confirm_order`) | `orders.order-status` | `{order_id, state: "SUCCESSFUL" \| "ERROR", reason}` |

Every key is also delivered to the monitor's private `#` queue.

## The flow

```mermaid
sequenceDiagram
    actor U as End user
    participant G as nginx
    participant O as orders-service
    participant ODB as orders-db
    participant MQ as RabbitMQ (orders exchange)
    participant I as inventory-service
    participant IDB as inventory-db

    U->>G: POST /api/orders/orders {item_id, quantity}
    G->>O: POST /orders
    O->>ODB: INSERT order (state=NEW)
    O->>MQ: order.created
    O-->>U: 201 {id, state: NEW}

    MQ->>I: order.created
    I->>MQ: order.pending   (ack_order)
    MQ->>O: order.pending
    O->>ODB: UPDATE state=PENDING

    I->>IDB: decrease_quantity (atomic UPDATE … WHERE quantity >= n)
    alt enough stock
        I->>MQ: order.confirmed {SUCCESSFUL}
    else not enough stock / unknown item
        I->>MQ: order.confirmed {ERROR, reason}
    end
    MQ->>O: order.confirmed
    O->>ODB: UPDATE state=SUCCESSFUL|ERROR
```

Order state machine:

```
NEW ──order.pending──▶ PENDING ──order.confirmed──▶ SUCCESSFUL
                                        └─────────▶ ERROR  (insufficient stock | item not found)
```

### Methods (from the spec)

**orders-service** — [orders-service/main.py](orders-service/main.py)
- `create_order(item_id, quantity)`: `POST /orders` saves the order as `NEW`, then publishes `order.created`.
- `update_status(order_id, state, reason)`: `OrdersRepo.update_status`, called by the status consumer. It never moves an order *out* of `SUCCESSFUL`/`ERROR`, so a late `PENDING` can't overwrite a final state.
- Also `GET /orders` and `GET /orders/{id}`.

**inventory-service** — [inventory-service/main.py](inventory-service/main.py)
- `decrease_quantity(item_id, quantity)`: `InventoryRepo.decrease_quantity`, a single conditional `UPDATE`, so concurrent orders can't oversell. Returns an error reason or `None`.
- `ack_order(order_id)`: publishes `order.pending`.
- `confirm_order(order_id, state, reason)`: publishes `order.confirmed`.
- Also `GET /items` and `POST /items {item_name, quantity}` to add stock items.

## Monitor

Open http://localhost:81/monitor/.

- **Message flow** (left) is a live swimlane diagram: one arrow per RabbitMQ message,
  orders-service ⇄ exchange ⇄ inventory-service, colour-coded by state
  (blue `NEW`, amber `PENDING`, green `SUCCESSFUL`, red `ERROR`).
- **Inventory** and **Orders** (right) are read from the two services' APIs. Stock cells
  flash when they change. Each order shows its timeline, e.g.
  `NEW → PENDING +2ms → SUCCESSFUL +1004ms`. Click an order to highlight only its messages.
- **Place order** / **Burst ×10** send orders from the page. The *ghost item (id 999)*
  option triggers the `item not found` path, and bursts quickly drain stock and show
  `insufficient stock`.

How it works ([monitor/main.py](monitor/main.py)): the monitor binds its own exclusive queue
to `#`, keeps the last 500 events in memory (`GET /history`) and pushes new ones over
Server-Sent Events (`GET /events`). History is lost when the monitor restarts.

## Metrics (Prometheus + Grafana)

The monitor shows what happened to *one order*. Prometheus and Grafana show how the
service behaves *overall, over time*: how many orders, how many failures, how fast.

```
inventory-service ──GET /metrics/ every 5s──▶ Prometheus ──queries──▶ Grafana
 (counts in memory)                          (stores, alerts)        (graphs)
```

Only inventory-service is measured for now. The files are commented as a beginner's
guide; read them in this order:

1. [inventory-service/metrics.py](inventory-service/metrics.py): the metrics, and what counters, gauges, histograms and labels are
2. [inventory-service/prometheus.yml](inventory-service/prometheus.yml): what Prometheus scrapes
3. [inventory-service/alerts.yml](inventory-service/alerts.yml): when to raise an alert

| Metric | Type | Meaning |
|---|---|---|
| `orders_processed_total{state}` | Counter | Orders processed: `SUCCESSFUL`, `ERROR` (refused) or `CRASHED` (the handler raised) |
| `order_processing_duration_seconds` | Histogram | Time to process one order, including `PROCESSING_DELAY_SECONDS` |
| `http_requests_total{method,route,status}` | Counter | HTTP requests |
| `http_request_duration_seconds{method,route}` | Histogram | HTTP response time |
| `http_requests_in_progress` | Gauge | HTTP requests being handled right now |

### Try it

1. **Start everything.** `--build` is needed whenever the Python code or requirements change.

   ```bash
   docker compose up -d --build
   ```

2. **Look at the raw metrics** at http://localhost:8001/metrics/ (keep the final slash).

3. **Check that Prometheus can reach the service** at http://localhost:9090/targets.
   `fastapi` should be **UP** after a few seconds.

4. **Create some data.** Click **Burst ×10** a few times in the
   [monitor](http://localhost:81/monitor/).

5. **Query it** at http://localhost:9090. Paste a query, click *Execute*, then open the *Graph* tab:

   | Question | Query |
   |---|---|
   | How many orders since the service started? | `orders_processed_total` |
   | How many in the last 5 minutes, by state? | `sum by (state) (increase(orders_processed_total[5m]))` |
   | How many orders per second? | `sum(rate(orders_processed_total[1m]))` |
   | How long do 95% of orders take at most? | `histogram_quantile(0.95, sum by (le) (rate(order_processing_duration_seconds_bucket[5m])))` |
   | How many HTTP requests per second, by route? | `sum by (route) (rate(http_requests_total[1m]))` |

   A counter's raw value is rarely useful because it only climbs and resets on restart.
   `rate()` (per second) and `increase()` (total over the period) handle both. They
   estimate, so `increase()` can return `10.2` for 10 orders.

6. **Graph it in Grafana** at http://localhost:3000 (admin / admin):
   - *Connections → Data sources → Add data source → Prometheus*. Set the URL to
     `http://prometheus:9090` and click *Save & test*. Don't use `localhost`: inside the
     Grafana container, that means Grafana itself.
   - *Dashboards → New → New dashboard*, add a visualization, choose Prometheus, switch
     the query editor to *Code*, and paste a query from the table above.

7. **Trigger an alert.** Stop the service, watch `ApiDown` at http://localhost:9090/alerts
   go to *Pending*, then *Firing*, within about two minutes. Then start it again:

   ```bash
   docker compose stop inventory-service
   docker compose start inventory-service
   ```

### If something doesn't work

| Problem | Check |
|---|---|
| Target is **DOWN** | `docker compose logs inventory-service`; the target must be `inventory-service:8000` |
| A new metric doesn't appear | Rebuild: `docker compose up -d --build inventory-service` |
| A change to a `.yml` file is ignored | `docker compose restart prometheus` |
| `rate()` returns nothing | It needs at least two scrapes: wait about 10 seconds |

Grafana's settings and dashboards are kept in a Docker volume. Prometheus has no named
volume here, so its history is lost when its container is recreated (`docker compose down`).

## Deliberate simplifications (it's an experiment)

- **No outbox.** orders-service writes to the DB and then publishes. If RabbitMQ is
  down at that moment the request fails, and the order stays `NEW` with no event sent.
  The production fix is a transactional outbox.
- **No idempotency / dedup.** A message redelivered after a crash mid-handler could
  decrease stock twice. Handlers ack after processing (`message.process()`), so
  delivery is at-least-once.
- **No dead-letter queue.** A message whose handler raises is rejected without requeue,
  so it is dropped.
- **Ordering** relies on inventory publishing `pending` before `confirmed` on one
  channel, and on orders-service consuming with `prefetch_count=1`.
- No auth, no migrations, no retries/backoff, and hard-coded `guest` RabbitMQ credentials.
