"""Use a dedicated configured database and Redis instance. This module starts no servers."""

import os

import dramatiq
from dramatiq.brokers.redis import RedisBroker
import redis
from sqlalchemy import create_engine

from dramatiq_transactional import RedisTransport, Relay, SQLAlchemyStorage, TransactionalScheduler

engine = create_engine(os.environ["TRANSACTIONAL_DATABASE_URL"], hide_parameters=True, pool_pre_ping=True)
native = RedisBroker(
    client=redis.Redis.from_url(os.environ["REDIS_URL"], socket_timeout=5, socket_connect_timeout=5)
)
dramatiq.set_broker(native)
storage = SQLAlchemyStorage(engine)
scheduler = TransactionalScheduler(storage)


@dramatiq.actor(max_retries=3)
def analyze_document(document_id):
    # Real applications must make external effects idempotent.
    print(f"Analyzing document {document_id}")


def make_relay():
    return Relay(
        storage,
        RedisTransport(native, durability="operator-declared-aof-always"),
        publish_concurrency=4,
        reuse_connection=True,
        batch_delay=0.02,
    )
