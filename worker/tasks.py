"""
Worker: a Celery process that consumes events from RabbitMQ and
processes them one at a time (per worker process).

Concepts illustrated:
  - At-least-once delivery: tasks are acked only after they finish,
    so a crash mid-task means RabbitMQ will redeliver to another worker.
  - Horizontal scaling: launch multiple worker containers to share load.
    Try:  docker compose up -d --scale worker=3
  - In-memory aggregation: we keep a tiny per-process counter so the
    log clearly shows the running total. Note: this state is local to
    one worker - real systems push aggregations to a store like Redis.
"""

import os
from collections import Counter

from celery import Celery

BROKER_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://admin:admin@rabbitmq:5672//",
)

# The Celery application instance. The first arg is the module name
# used as the default task namespace. We disable result storage
# because we don't need to fetch return values back at the producer.
app = Celery("worker", broker=BROKER_URL, backend=None)

# Per-worker-process running counter of events by type. Resets when
# the worker restarts. Good enough for a teaching demo.
event_counts: Counter = Counter()


@app.task(name="tasks.process_event")
def process_event(event: dict) -> dict:
    """Handle a single event from the stream.

    In a real pipeline this might:
      - validate / enrich the payload (e.g., look up user attributes)
      - write to a data warehouse or feature store
      - emit derived events to another queue
      - trigger a downstream side effect (email, push notification, ...)
    """
    event_type = event.get("type", "unknown")
    event_counts[event_type] += 1

    # Print is fine for a demo - Celery captures stdout and routes it
    # to the container logs. Watch with: docker compose logs -f worker
    print(
        f"[worker] processed {event_type:>9} for user={event.get('user_id')} "
        f"| running totals: {dict(event_counts)}",
        flush=True,
    )
    return {"ok": True, "type": event_type}
