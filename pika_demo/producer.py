"""
Standalone RabbitMQ producer using pika directly.

Run:
    pip install -r requirements.txt
    python producer.py "hello world"

Assumes RabbitMQ from docker-compose.yml is reachable on localhost:5672
(admin/admin). It declares a durable queue 'pika_demo', publishes one
JSON message per invocation, and exits.

This is the simplest possible AMQP publisher - useful as a reference
for what Celery / FastAPI hide from you.
"""

import json
import sys

import pika

URL = "amqp://admin:admin@localhost:5672/"
QUEUE = "pika_demo"


def main() -> None:
    msg = sys.argv[1] if len(sys.argv) > 1 else "hello"

    connection = pika.BlockingConnection(pika.URLParameters(URL))
    channel = connection.channel()

    # Declare the queue. Durable=True survives broker restart, but
    # only if the message is also published with delivery_mode=2.
    channel.queue_declare(queue=QUEUE, durable=True)

    channel.basic_publish(
        exchange="",                # default exchange routes by queue name
        routing_key=QUEUE,
        body=json.dumps({"msg": msg}).encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=2,         # mark message as persistent
            content_type="application/json",
        ),
    )
    print(f"sent: {msg!r}")
    connection.close()


if __name__ == "__main__":
    main()
