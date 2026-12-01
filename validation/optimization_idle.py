"""Idle DBAPI traffic and explicit post-commit hint latency, separate from loaded runs."""

import argparse
import threading
import time

from dramatiq import Message

from dramatiq_transactional import Relay, SQLAlchemyStorage, TransactionalScheduler
from dbapi_trace import Timings, traced_engine
from live_common import ready_sql, save
from uuid import uuid4

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--profile", choices=["baseline", "reuse", "slow", "hinted"], required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
ready_sql()
metrics = Timings()
engine = traced_engine(metrics)
store = SQLAlchemyStorage(engine, table="idle_opt_" + uuid4().hex, query_timeout=3, max_payload_bytes=65536)
store.initialize()
stop = threading.Event()
seen = {}
errors = []


class Transport:
    def publish(self, message):
        seen[message.message_id] = time.monotonic()


kwargs = {} if args.profile == "baseline" else dict(reuse_connection=True)
interval = 10 if args.profile in {"slow", "hinted"} else 1
relay = Relay(store, Transport(), max_poll_interval=interval, **kwargs)


def run():
    try:
        relay.run(stop=stop)
    except Exception as exc:
        errors.append(type(exc).__name__)


thread = threading.Thread(target=run)
thread.start()
try:
    time.sleep(15 if interval == 10 else 5)
    metrics.reset()
    started = time.monotonic()
    cpu_started = time.process_time()
    time.sleep(30)
    elapsed = time.monotonic() - started
    cpu_seconds = time.process_time() - cpu_started
    idle = metrics.snapshot()
    latencies = []
    scheduler = TransactionalScheduler(store)
    for _ in range(6 if args.profile == "hinted" else 1):
        message = Message(queue_name="unused", actor_name="observe", args=(), kwargs={}, options={})
        with engine.begin() as conn:
            scheduler.enqueue(message, connection=conn)
        committed = time.monotonic()
        if args.profile == "hinted":
            relay.wake()
        deadline = time.monotonic() + 20
        while message.message_id not in seen and time.monotonic() < deadline:
            time.sleep(0.005)
        assert message.message_id in seen
        latencies.append((seen[message.message_id] - committed) * 1000)
        if args.profile == "hinted":
            time.sleep(0.4)
    assert not errors, errors
    save(
        args.output,
        dict(
            profile=args.profile,
            seconds=elapsed,
            process_cpu_seconds=cpu_seconds,
            process_cpu_percent_one_core=cpu_seconds / elapsed * 100,
            dbapi=idle,
            idle_claims_per_second=idle.get("claim", {}).get("calls", 0) / elapsed,
            driver_calls_per_second=sum(v["calls"] for v in idle.values()) / elapsed,
            post_commit_to_publish_ms=latencies,
            transport="recording adapter; isolates discovery delay",
        ),
    )
finally:
    stop.set()
    thread.join(5)
    assert not thread.is_alive()
    with engine.begin() as conn:
        store.metadata.drop_all(conn)
    engine.dispose()
