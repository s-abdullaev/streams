"""
Producer: a FastAPI HTTP front-end that demonstrates four different
streaming patterns through four endpoints.

  POST /rabbitmq/direct  - publish a Celery task to the default queue.
                           Exactly ONE worker (round-robin) handles it.
  POST /rabbitmq/fanout  - publish a Celery task to a fanout exchange.
                           ALL connected workers handle their own copy.
  POST /kafka/flink      - publish a click event to Kafka. A Flink job
                           windows it and counts clicks per minute.
  POST /kafka/spark      - publish a click event to Kafka. A Spark
                           Structured Streaming job does the same.

The producer doesn't import any worker code: tasks are sent by name,
events to Kafka are just JSON bytes. This keeps services loosely
coupled - the standard pattern for stream processing topologies.
"""

import json
import os

from celery import Celery
from fastapi import FastAPI
from kafka import KafkaProducer
from kombu import Exchange, Queue
from kombu.common import Broadcast
from pydantic import BaseModel

BROKER_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://admin:admin@rabbitmq:5672//",
)
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

# Celery client. We declare the same queue topology as the worker so
# that `send_task(queue="broadcast_tasks")` knows to publish to a
# fanout exchange rather than a direct queue.
celery_client = Celery("producer", broker=BROKER_URL)
celery_client.conf.task_queues = (
    Queue("celery", Exchange("celery"), routing_key="celery"),
    Broadcast("broadcast_tasks"),
)

# Lazy Kafka producer: Kafka may take a few seconds to be ready when
# the stack first starts, so we don't connect at import time.
_kafka: KafkaProducer | None = None


def kafka() -> KafkaProducer:
    global _kafka
    if _kafka is None:
        _kafka = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=0,
        )
    return _kafka


app = FastAPI(
    title="Stream Producer",
    description="HTTP front door for four streaming patterns.",
)


class Click(BaseModel):
    """Minimal payload: a click event, optionally tagged with a user.

    The whole point of the lab is to count clicks - the schema doesn't
    need to be richer than that.
    """
    user_id: str = "anon"


@app.get("/")
def health():
    return {"status": "ok"}


@app.post("/rabbitmq/direct")
def rabbitmq_direct(click: Click):
    """Direct queue: exactly one worker (round-robin) handles each task.

    This is RabbitMQ's default behavior for a named queue: many
    consumers, but each message is delivered to ONE of them. Scale
    workers and you get horizontal load balancing for free.
    """
    async_result = celery_client.send_task(
        "tasks.process_direct",
        args=[click.model_dump()],
        queue="celery",
    )
    return {"status": "queued", "pattern": "direct", "task_id": async_result.id}


@app.post("/rabbitmq/fanout")
def rabbitmq_fanout(click: Click):
    """Fanout exchange: every worker gets its OWN copy of the task.

    Each worker auto-creates a unique queue bound to the same fanout
    exchange. RabbitMQ replicates the message to all bound queues.
    Useful for cache invalidation, broadcast notifications, or
    side-effects that every node must run.
    """
    async_result = celery_client.send_task(
        "tasks.process_fanout",
        args=[click.model_dump()],
        queue="broadcast_tasks",
    )
    return {"status": "broadcast", "pattern": "fanout", "task_id": async_result.id}


@app.post("/kafka/flink")
def kafka_flink(click: Click):
    """Publish to Kafka topic 'clicks-flink'. A Flink job consumes the
    topic and emits a sliding 1-minute count of clicks.

    Kafka is a log: the producer just appends to it. The Flink
    consumer keeps its own offset and processes records at its own
    pace - producer and consumer don't have to be online together.
    """
    kafka().send("clicks-flink", value=click.model_dump())
    return {"status": "published", "topic": "clicks-flink"}


@app.post("/kafka/spark")
def kafka_spark(click: Click):
    """Publish to Kafka topic 'clicks-spark'. A Spark Structured
    Streaming job consumes the topic and emits a 1-minute window
    count of clicks.
    """
    kafka().send("clicks-spark", value=click.model_dump())
    return {"status": "published", "topic": "clicks-spark"}
