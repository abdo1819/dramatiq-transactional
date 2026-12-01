"""Relay subprocess with file barriers for reproducible real OS signals."""

import argparse
import json
import re
import sys
from pathlib import Path
import signal
import threading
import time

from dramatiq.brokers.redis import RedisBroker
from redis.retry import Retry
from redis.backoff import NoBackoff

from dramatiq_transactional import RedisTransport, Relay, SQLAlchemyStorage
from live_common import engine_for, redis_client

parser = argparse.ArgumentParser()
parser.add_argument("--table", required=True)
parser.add_argument("--namespace", required=True)
parser.add_argument("--sql-port", type=int, default=22433)
parser.add_argument("--redis-port", type=int, default=27379)
parser.add_argument("--marker")
parser.add_argument("--hold", choices=["before", "after"])
parser.add_argument("--release")
args = parser.parse_args()
stop = threading.Event()
for sig in (signal.SIGTERM, signal.SIGINT):
    signal.signal(sig, lambda *_: stop.set())
engine = engine_for(port=args.sql_port)
store = SQLAlchemyStorage(engine, table=args.table, max_payload_bytes=65536, query_timeout=2)
client = redis_client(args.redis_port)
# Fault profile: expose ambiguity to the outbox instead of retrying invisibly inside Redis.
client.connection_pool.connection_kwargs["retry"] = Retry(NoBackoff(), 0)
native = RedisBroker(client=client, namespace=args.namespace)
native.declare_queue("validation")
native.client.ping()  # Complete connection handshake before publication barriers.
native.join(
    "validation", interval=10, timeout=5000
)  # Warm native Lua capability discovery before response-loss injection.
base = RedisTransport(native, durability="operator-declared-aof-always")


class Barrier:
    used = False

    def wait(self, position):
        if args.hold != position:
            return
        self.used = True
        Path(args.marker).write_text(position)
        while not stop.is_set() and not Path(args.release).exists():
            time.sleep(0.01)

    def publish(self, message):
        self.wait("before")
        base.publish(message)
        self.wait("after")


try:
    Relay(
        store,
        Barrier() if args.hold else base,
        batch_size=8,
        lease_ms=3000,
        poll_interval=0.02,
        max_poll_interval=0.1,
        retry_base_ms=100,
        retry_max_ms=1000,
        publish_concurrency=4,
        reuse_connection=True,
        batch_delay=0.02,
    ).run(stop=stop)
except Exception as exc:
    current = exc
    state = None
    for _ in range(8):
        original = getattr(current, "orig", current)
        args_ = getattr(original, "args", ())
        if args_ and isinstance(args_[0], str) and re.fullmatch("[A-Z0-9]{5}", args_[0]):
            state = args_[0]
            break
        current = getattr(current, "__context__", None)
        if current is None:
            break
    print(
        json.dumps({"relay_error_type": type(exc).__name__, "sqlstate": state}), file=sys.stderr, flush=True
    )
    raise

finally:
    engine.dispose()
    native.client.close()
