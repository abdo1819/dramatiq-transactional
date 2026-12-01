"""Steady idle SQL cost and one-second actor comparison, on dedicated local services."""

import argparse
from dataclasses import asdict
import threading
import time
from uuid import uuid4

from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
from sqlalchemy import Column, Integer, MetaData, Table, event, insert

from dramatiq_transactional import RedisTransport, Relay
from live_common import engine_for, ready_sql, redis_client, save, store_case
from performance_live import container_cpu, trial


def idle(relay_count, seconds):
    with store_case() as store:
        broker = RedisBroker(client=redis_client(), namespace="idle_" + uuid4().hex)
        broker.declare_queue("idle")
        worker = Worker(broker, worker_threads=16, worker_timeout=50)
        worker.start()
        stop = threading.Event()
        relays = []
        threads = []
        errors = []
        counts = {"statements": 0, "commits": 0}
        lock = threading.Lock()

        def statement(*_):
            with lock:
                counts["statements"] += 1

        def commit(*_):
            with lock:
                counts["commits"] += 1

        event.listen(store.engine, "before_cursor_execute", statement)
        event.listen(store.engine, "commit", commit)
        try:
            for _ in range(relay_count):
                relay = Relay(
                    store,
                    RedisTransport(broker, durability="operator-declared-aof-always"),
                )
                relays.append(relay)

                def run(r=relay):
                    try:
                        r.run(stop=stop)
                    except Exception as exc:
                        errors.append(type(exc).__name__)

                thread = threading.Thread(target=run, daemon=True)
                threads.append(thread)
                thread.start()
            time.sleep(5)  # Reach the maximum one-second idle backoff before counting.
            before = container_cpu("sql")
            started = time.perf_counter()
            with lock:
                counts.update(statements=0, commits=0)
            time.sleep(seconds)
            elapsed = time.perf_counter() - started
            with lock:
                observed = dict(counts)
            cpu = (container_cpu("sql") - before) / 1e6 / elapsed * 100
            assert not errors, errors
            return dict(
                relay_count=relay_count,
                worker_threads=16,
                seconds=elapsed,
                sql=observed,
                sql_statements_per_second=observed["statements"] / elapsed,
                sql_container_cpu_percent_of_one_core=cpu,
                relay_stats=[asdict(r.stats) for r in relays],
            )
        finally:
            stop.set()
            for thread in threads:
                thread.join(10)
            worker.stop(timeout=10000)
            broker.flush_all()
            broker.client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    ready_sql()
    report = {"idle": [], "one_second_actors": []}
    for relays in (0, 1, 3):
        item = idle(relays, 30)
        report["idle"].append(item)
        save(args.output, report)
        print(item, flush=True)
    engine = engine_for()
    md = MetaData()
    table = Table(
        "extra_probe_" + uuid4().hex,
        md,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", Integer),
    )
    md.create_all(engine)
    try:
        with engine.begin() as conn:
            conn.execute(insert(table), [dict(id=n, value=0) for n in range(64)])
        for mode in ("redis", "outbox"):
            item = trial(mode, 64, 0, table, engine, actor_seconds=1)
            report["one_second_actors"].append(item)
            save(args.output, report)
            print({k: v for k, v in item.items() if k != "samples"}, flush=True)
    finally:
        md.drop_all(engine)
        engine.dispose()


if __name__ == "__main__":
    main()
