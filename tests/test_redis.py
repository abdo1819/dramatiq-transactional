import os
import threading
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
import pytest
import redis
from sqlalchemy import event

from dramatiq_transactional import RedisTransport, Relay


@pytest.fixture
def native():
    url = os.environ.get("REDIS_TEST_URL")
    if not url:
        pytest.skip("REDIS_TEST_URL is not configured")
    broker = RedisBroker(
        client=redis.Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2),
        namespace="tx_" + uuid4().hex,
    )
    try:
        yield broker
    finally:
        broker.flush_all()
        broker.client.close()


def test_requires_explicit_profile_and_finite_timeouts():
    with pytest.raises(ValueError, match="socket_timeout"):
        RedisTransport(RedisBroker(url="redis://127.0.0.1:27379/0"), durability="command-accepted")


def test_native_worker_after_sql_publication(storage, scheduler, native):
    done = threading.Event()
    effects = []

    @dramatiq.actor(broker=native, max_retries=0)
    def analyze(identifier):
        effects.append(identifier)
        done.set()

    with storage.engine.begin() as conn:
        scheduler.send(analyze, 42, connection=conn)
    with pytest.raises(RuntimeError):
        with storage.engine.begin() as conn:
            scheduler.send(analyze, 99, connection=conn)
            raise RuntimeError("rollback")
    transport = RedisTransport(native, durability="operator-declared-aof-always")
    relay = Relay(storage, transport)
    assert relay.run_once() == 1
    # Published is already terminal for B; worker completion performs no library SQL.
    assert storage.snapshot()["counts"] == {"published": 1}

    def unexpected_sql(*_):
        raise AssertionError("Mode B worker must not access SQL")

    event.listen(storage.engine, "begin", unexpected_sql)
    worker = Worker(native, worker_threads=1, worker_timeout=50)
    worker.start()
    try:
        assert done.wait(10)
        native.join("default", timeout=10_000)
        assert effects == [42]
    finally:
        worker.stop(timeout=10_000)
        event.remove(storage.engine, "begin", unexpected_sql)


def test_broker_loss_after_publication_is_outside_b(storage, scheduler, native):
    @dramatiq.actor(broker=native)
    def never_started():
        raise AssertionError("No worker should run")

    with storage.engine.begin() as conn:
        scheduler.send(never_started, connection=conn)
    relay = Relay(storage, RedisTransport(native, durability="operator-declared-aof-always"))
    relay.run_once()
    # Delete only this test's unique namespace queues on the isolated Redis service.
    native.flush_all()
    assert relay.run_once() == 0
    assert storage.snapshot()["counts"] == {"published": 1}
