"""Native Redis adapter; no Redis queue implementation lives in this package."""

import math


class RedisTransport:
    def __init__(self, broker, *, durability):
        from dramatiq.brokers.redis import RedisBroker

        if not isinstance(broker, RedisBroker):
            raise TypeError("RedisTransport requires a native Dramatiq RedisBroker")
        if durability not in {"command-accepted", "operator-declared-aof-always"}:
            raise ValueError("Declare the Redis acceptance/persistence profile explicitly")
        options = broker.client.connection_pool.connection_kwargs
        for key in ("socket_timeout", "socket_connect_timeout"):
            value = options.get(key)
            if (
                isinstance(value, bool)
                or not isinstance(value, (float, int))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"A finite positive Redis {key} is required")
        self.broker, self.durability = broker, durability

    def publish(self, message):
        # The relay is outside the producer transaction. Native enqueue hooks run here,
        # including on replay after an ambiguous outcome; no transactional hook promise.
        self.broker.enqueue(message)
