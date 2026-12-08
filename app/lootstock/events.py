"""Live update events, sent through Redis pub/sub.

After a worker saves a batch, it publishes a small event ("batch done, 3 new
alerts"). The API listens on the same channel and pushes the event to every
open browser over a WebSocket. That way the page updates the moment new data
is saved, without the browser asking again and again (polling).

Publishing is best effort: if Redis is down, the worker carries on. The data
is already safe in Postgres; only the live notification is missed.
"""
import json

import redis

from . import config

_client = None


def _redis():
    global _client
    if _client is None:
        _client = redis.Redis.from_url(config.REDIS_URL, socket_connect_timeout=1, socket_timeout=1)
    return _client


def publish(event):
    try:
        _redis().publish(config.EVENTS_CHANNEL, json.dumps(event, default=str))
        return True
    except redis.RedisError:
        return False
