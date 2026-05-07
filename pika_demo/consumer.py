"""
Standalone RabbitMQ consumer using pika directly.

Run:
    pip install -r requirements.txt
    python consumer.py

Connects to localhost:5672, subscribes to the 'pika_demo' queue, and
prints each message as it arrives. Acknowledges ONLY after handling
the message - so a crash mid-callback re-delivers to the next consumer.

Run multiple instances in different terminals to see RabbitMQ's
default round-robin delivery: each message goes to exactly ONE of the
connected consumers.
"""

import json

import pika

URL = "amqp://admin:admin@localhost:5672/"
QUEUE = "pika_demo"


def callback(channel, method, properties, body) -> None:
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        data = body.decode("utf-8", errors="replace")
    print(f"received: {data}", flush=True)
    # Manual ack: tells RabbitMQ "this message is safely handled,
    # you can drop it from the queue".
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = pika.BlockingConnection(pika.URLParameters(URL))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE, durable=True)

    # prefetch_count=1: don't deliver more than 1 unacked message at
    # a time to this consumer. Without it, a fast publisher can hand
    # all messages to whichever consumer connected first.
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(queue=QUEUE, on_message_callback=callback)
    print(f"waiting for messages on '{QUEUE}'... ctrl-C to exit", flush=True)
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    connection.close()


if __name__ == "__main__":
    main()
