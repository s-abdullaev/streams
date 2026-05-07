"""
Worker: a Celery process that handles two task types, each
illustrating a different RabbitMQ delivery pattern.

  tasks.process_direct  - bound to the 'celery' direct queue.
                          ONE worker (round-robin) runs each task.

  tasks.process_fanout  - bound to a fanout exchange. Each worker
                          auto-creates a unique queue bound to the
                          exchange, so EVERY worker runs the task.

In both cases the work is trivial: bump an in-memory counter and
log it. With multiple workers ('docker compose up --scale worker=2')
you can see the difference clearly:

  - direct  -> the counter advances on a different replica each call
  - fanout  -> the counter advances on EVERY replica simultaneously
"""

import os

from celery import Celery
from kombu import Exchange, Queue
from kombu.common import Broadcast

BROKER_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://admin:admin@rabbitmq:5672//",
)

app = Celery("worker", broker=BROKER_URL, backend=None)

# Two queues:
#   - "celery" is the default direct queue (1-of-N delivery)
#   - Broadcast("broadcast_tasks") is fanout: each worker auto-creates
#     a unique queue bound to the same exchange, so every worker gets
#     a copy of every message
app.conf.task_queues = (
    Queue("celery", Exchange("celery"), routing_key="celery"),
    Broadcast("broadcast_tasks"),
)

# Per-worker-process click counter. Survives between tasks but resets
# when the worker restarts. Real systems would push to Redis / a DB.
click_count = 0


@app.task(name="tasks.process_direct")
def process_direct(click: dict) -> dict:
    """Handle a click delivered via the direct queue."""
    global click_count
    click_count += 1
    print(
        f"[direct] user={click.get('user_id'):<10} "
        f"clicks-on-this-worker={click_count}",
        flush=True,
    )
    return {"count": click_count}


@app.task(name="tasks.process_fanout")
def process_fanout(click: dict) -> dict:
    """Handle a click delivered via the fanout exchange."""
    global click_count
    click_count += 1
    print(
        f"[fanout] user={click.get('user_id'):<10} "
        f"clicks-on-this-worker={click_count}",
        flush=True,
    )
    return {"count": click_count}
