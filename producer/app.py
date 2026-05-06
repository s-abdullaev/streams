"""
Producer: a thin FastAPI HTTP layer that turns incoming requests
into Celery tasks published to RabbitMQ.

Why this matters in stream processing:
  - The producer is decoupled from the consumer: it just hands the
    event to the broker and returns immediately. This is the core of
    asynchronous, event-driven architectures.
  - Backpressure is absorbed by the queue: even if workers are slow
    or temporarily down, events are not lost - they wait in RabbitMQ.
"""

import os
from typing import Literal

from celery import Celery
from fastapi import FastAPI
from pydantic import BaseModel

# RabbitMQ connection URL (AMQP). The hostname "rabbitmq" is the
# Docker Compose service name and resolves on the internal network.
BROKER_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://admin:admin@rabbitmq:5672//",
)

# We construct a Celery client here. Note: the producer doesn't
# define any tasks - it only *sends* them by name. The actual task
# code lives in the worker container.
celery_client = Celery("producer", broker=BROKER_URL)

app = FastAPI(
    title="Stream Producer",
    description="HTTP front door that publishes events onto RabbitMQ.",
)


class Event(BaseModel):
    """Schema for events accepted at the HTTP edge.

    Keep it simple: a type tag + an arbitrary payload.
    """
    type: Literal["click", "purchase", "view"]
    user_id: str
    payload: dict = {}


@app.get("/")
def health():
    return {"status": "ok", "broker": BROKER_URL}


@app.post("/event")
def publish_event(event: Event):
    """Publish a single event to RabbitMQ as a Celery task.

    `send_task` is used (rather than calling a function) because the
    producer doesn't import the worker's code. It only knows the
    *name* of the remote task. This keeps services loosely coupled.
    """
    async_result = celery_client.send_task(
        "tasks.process_event",
        args=[event.model_dump()],
    )
    return {"status": "queued", "task_id": async_result.id}
