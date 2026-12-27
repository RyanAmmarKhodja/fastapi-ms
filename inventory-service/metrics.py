"""Prometheus metrics for inventory-service, commented as a beginner's guide.

How it fits together:

    this file            counts things in memory
    GET /metrics/        shows the current numbers as plain text
    Prometheus           fetches ("scrapes") that page every 5s and stores each value
    Grafana              queries Prometheus and draws the graphs

The app never sends anything to Prometheus. It only publishes its current numbers,
and Prometheus comes to read them. See them raw at http://localhost:8001/metrics/

The three metric types used here:

    Counter     only goes up (resets to 0 on restart).   "How many so far?"
    Gauge       goes up and down.                        "How many right now?"
    Histogram   sorts measurements into buckets.         "How long do they take?"

Labels split one metric into several series, one per combination of label values:

    http_requests_total{method="GET", route="/items", status="200"}  42

Only use labels with a small, fixed set of values. An order_id label would create a new
series for every order and eventually overload Prometheus. To follow a single order,
use the monitor UI instead.
"""
import time

from fastapi import FastAPI, Request
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

# ---------- HTTP metrics (updated by the middleware below) ----------

# Arguments: metric name, help text, label names.
REQUESTS = Counter("http_requests_total", "Total requests", ["method", "route", "status"])
LATENCY = Histogram("http_request_duration_seconds", "Request latency", ["method", "route"])
IN_PROGRESS = Gauge("http_requests_in_progress", "Requests being handled now")

# ---------- order metrics (updated by handle_order_created in main.py) ----------

# Orders arrive through RabbitMQ, not HTTP, so the HTTP metrics never see them.
ORDERS_PROCESSED = Counter("orders_processed_total", "Orders processed, by final state", ["state"])

# SUCCESSFUL  stock was reserved
# ERROR       order refused: insufficient stock or item not found (a normal outcome)
# CRASHED     the handler raised an exception (a bug or an outage). This state exists only
#             in the metrics: the message is dropped and the order never gets a final state.
#
# A labelled series doesn't exist until it is first used. Creating all three now makes them
# start at 0, so Prometheus can see the very first increase.
for _state in ("SUCCESSFUL", "ERROR", "CRASHED"):
    ORDERS_PROCESSED.labels(_state)

# Each bucket counts the orders that took *at most* that many seconds. Percentiles are
# estimated from the buckets, so they need to be narrow around the values you expect:
# here about 1s, the default PROCESSING_DELAY_SECONDS.
ORDER_DURATION = Histogram(
    "order_processing_duration_seconds",
    "Time to process one order, including the artificial delay",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.1, 1.25, 1.5, 2, 3, 5, 10),
)


def setup_metrics(app: FastAPI) -> None:
    """Add the /metrics/ page and measure every HTTP request."""
    # A ready-made mini app that prints all the metrics above, plus some about the Python process.
    app.mount("/metrics", make_asgi_app())

    # A middleware wraps every request: code before call_next runs before the endpoint,
    # code after it runs once the response is ready.
    @app.middleware("http")
    async def track(request: Request, call_next):
        # Don't count Prometheus's own visits.
        if request.url.path.startswith("/metrics"):
            return await call_next(request)

        status = 500  # stays 500 if the handler crashes
        start = time.perf_counter()
        IN_PROGRESS.inc()
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:  # runs on success and on error, so no request is missed
            IN_PROGRESS.dec()
            # Use the route template "/items/{id}", not the real path "/items/42",
            # otherwise every id would create a new series.
            route = getattr(request.scope.get("route"), "path", "unmatched")
            REQUESTS.labels(request.method, route, status).inc()
            LATENCY.labels(request.method, route).observe(time.perf_counter() - start)
