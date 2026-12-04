"""RabbitMQ helpers shared by the ingestor and the workers."""
import json
import time

import pika

from . import config


def connect(retries=10, wait=3):
    """Connect to RabbitMQ, retrying while it starts up."""
    params = pika.URLParameters(config.RABBITMQ_URL)
    for attempt in range(1, retries + 1):
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print(f"RabbitMQ not ready (attempt {attempt}/{retries}), retrying in {wait}s")
            time.sleep(wait)
    raise RuntimeError("Could not connect to RabbitMQ")


def declare_queues(channel):
    """Durable queues survive a RabbitMQ restart."""
    channel.queue_declare(queue=config.QUEUE_RAW, durable=True)
    channel.queue_declare(queue=config.QUEUE_DEAD, durable=True)


def publish_batches(messages):
    """Send one persistent message per batch and wait for RabbitMQ to confirm each one."""
    connection = connect()
    try:
        channel = connection.channel()
        declare_queues(channel)
        channel.confirm_delivery()   # basic_publish now raises if RabbitMQ doesn't accept it
        for msg in messages:
            channel.basic_publish(
                exchange="",
                routing_key=config.QUEUE_RAW,
                body=json.dumps(msg),
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent,  # saved to disk, not just memory
                    content_type="application/json",
                    message_id=msg["batch_id"],
                ),
            )
    finally:
        connection.close()


def publish_raw(channel, queue, body, headers=None):
    """Re-send a message body to a queue (used for retries and the dead-letter queue)."""
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            headers=headers or {},
        ),
    )
