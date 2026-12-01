"""Same-host native/dual-write/transactional comparison with a concurrent SQL probe."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict
import os
import sys
import json
from pathlib import Path
import random
import subprocess
import threading
import time
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
from sqlalchemy import (
    Column,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
    event,
    insert,
)

from dramatiq_transactional import (
    RedisTransport,
    Relay,
    SQLAlchemyStorage,
    TransactionalScheduler,
)
from live_common import engine_for, ready_sql, redis_client, save, wait_until


from performance_live import BusinessProbe, container_cpu, log_bytes, quantiles
from dbapi_trace import Timings, traced_engine


def trial(mode, jobs, rate, probe_table, probe_engine, *, relay_count=1, actor_seconds=0, profile=None):
    profile = profile or {}
    metrics = Timings()
    engine = traced_engine(metrics, pre_ping=profile.get("pre_ping", True))
    native = RedisBroker(client=redis_client(), namespace="perf_" + uuid4().hex)
    md = MetaData()
    business = Table(
        "business_" + uuid4().hex,
        md,
        Column("id", String(36), primary_key=True),
        Column("payload", LargeBinary),
    )
    md.create_all(engine)
    store = SQLAlchemyStorage(engine, table="perf_" + uuid4().hex, max_payload_bytes=65536, query_timeout=3)
    if mode == "outbox":
        store.initialize()
    scheduler = TransactionalScheduler(store)
    records = {}
    effects = []
    lock = threading.Lock()
    stop = threading.Event()
    relays = []
    threads = []
    relay_errors = []

    @dramatiq.actor(broker=native, actor_name="benchmark", queue_name="benchmark", max_retries=0)
    def actor(identifier, payload):
        arrived = time.perf_counter()
        if actor_seconds:
            time.sleep(actor_seconds)
        finished = time.perf_counter()
        with lock:
            records[identifier].update(arrived=arrived, finished=finished)
            effects.append(identifier)

    worker = Worker(native, worker_threads=16, worker_timeout=50)
    worker.start()
    totals = {"statements": 0, "commits": 0}

    def statement(*_):
        totals["statements"] += 1

    def commit(*_):
        totals["commits"] += 1

    event.listen(engine, "before_cursor_execute", statement)
    event.listen(engine, "commit", commit)
    if mode == "outbox":
        for _ in range(relay_count):
            relay = Relay(
                store,
                RedisTransport(native, durability="operator-declared-aof-always"),
                batch_size=64,
                poll_interval=0.05,
                max_poll_interval=1.0,
                **{
                    k: profile[k]
                    for k in ("publish_concurrency", "reuse_connection", "batch_delay")
                    if k in profile
                },
            )
            relays.append(relay)

            def run(r=relay):
                try:
                    r.run(stop=stop)
                except Exception as exc:
                    relay_errors.append(type(exc).__name__)

            thread = threading.Thread(target=run, daemon=True)
            threads.append(thread)
            thread.start()

    def submit(_, intended_at=None):
        key = str(uuid4())
        record = {"submitted": time.perf_counter()}
        record["intended_at"] = intended_at if intended_at is not None else record["submitted"]
        records[key] = record
        message = actor.message(key, "x" * 256)
        if mode != "redis":
            with engine.begin() as conn:
                conn.execute(insert(business).values(id=key, payload=b"x" * 256))
                if mode == "outbox":
                    scheduler.enqueue(message, connection=conn)
        record["committed"] = time.perf_counter()
        if mode != "outbox":
            native.enqueue(message)
        return key

    def submit_batch(count):
        keys = [str(uuid4()) for _ in range(count)]
        submitted = time.perf_counter()
        for key in keys:
            records[key] = dict(submitted=submitted, intended_at=submitted)
        messages = [actor.message(key, "x" * 256) for key in keys]
        with engine.begin() as conn:
            conn.execute(insert(business), [dict(id=key, payload=b"x" * 256) for key in keys])
            scheduler.enqueue_many(messages, connection=conn)
        committed = time.perf_counter()
        for key in keys:
            records[key]["committed"] = committed
        return keys

    def complete(ids):
        with lock:
            return all("finished" in records[key] for key in ids)

    try:
        # Warm the actual producer/relay/worker path, then clear only measurement records.
        with ThreadPoolExecutor(max_workers=4) as pool:
            warm = list(pool.map(submit, range(100)))
        wait_until(lambda: complete(warm), 30)
        native.join("benchmark", interval=10, timeout=30000)
        if mode == "outbox":
            wait_until(lambda: store.snapshot()["counts"] == {"published": 100}, 30)
        with engine.begin() as conn:
            conn.execute(business.delete())
            if mode == "outbox":
                conn.execute(store.rows.delete())
        before_log = log_bytes(engine)
        before_cpu = container_cpu("sql")
        cpu_started = time.perf_counter()
        totals.update(statements=0, commits=0)
        metrics.reset()
        with BusinessProbe(probe_engine, probe_table) as probe:
            started = time.perf_counter()
            if rate:
                ids = []
                pending = set()
                with ThreadPoolExecutor(max_workers=4) as pool:
                    for n in range(jobs):
                        due = started + n / rate
                        pause = due - time.perf_counter()
                        if pause > 0:
                            time.sleep(pause)
                        if len(pending) >= 128:
                            completed, pending = wait(pending, return_when=FIRST_COMPLETED)
                            ids.extend(f.result() for f in completed)
                        pending.add(pool.submit(submit, n, due))
                        if n and n % max(1, int(rate * 30)) == 0:
                            print(
                                json.dumps({"progress": mode, "produced": n, "expected": jobs}),
                                flush=True,
                            )
                    ids.extend(f.result() for f in pending)
            elif profile.get("producer_batch", 1) > 1:
                size = profile["producer_batch"]
                counts = [min(size, jobs - offset) for offset in range(0, jobs, size)]
                with ThreadPoolExecutor(max_workers=4) as pool:
                    ids = [key for group in pool.map(submit_batch, counts) for key in group]
            else:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    ids = list(pool.map(submit, range(jobs)))
            producer_finished = time.perf_counter()
            wait_until(lambda: complete(ids), max(120, jobs / 25))
            observed_finish = max(producer_finished, max(records[key]["finished"] for key in ids))
            if mode == "outbox":
                wait_until(
                    lambda: store.snapshot()["counts"] == {"published": jobs},
                    max(60, jobs / 25),
                )
            native.join("benchmark", interval=10, timeout=30000)
            measured = dict(totals)
            probe_samples = [ms for when, ms in probe.samples if started <= when <= observed_finish]
            probes = {
                "transactions": len(probe_samples),
                "latency_ms": quantiles(probe_samples),
                "errors": probe.errors,
            }
        cpu_elapsed = time.perf_counter() - cpu_started
        cpu_percent = (container_cpu("sql") - before_cpu) / 1e6 / cpu_elapsed * 100
        after_log = log_bytes(engine)
        measured_ids = set(ids)
        duplicates = len([key for key in effects if key in measured_ids]) - len(ids)
        assert not relay_errors, relay_errors
        assert duplicates == 0
        samples = [
            dict(
                id=key,
                intended_at=records[key]["intended_at"] - started,
                committed_at=records[key]["committed"] - started,
                offered_to_start_ms=max(0, records[key]["arrived"] - records[key]["intended_at"]) * 1000,
                enqueue_to_start_ms=max(0, records[key]["arrived"] - records[key]["submitted"]) * 1000,
                commit_return_to_start_ms=max(0, records[key]["arrived"] - records[key]["committed"]) * 1000,
                end_to_end_ms=(records[key]["finished"] - records[key]["submitted"]) * 1000,
                submitted_at=records[key]["submitted"] - started,
                finished_at=records[key]["finished"] - started,
            )
            for key in ids
        ]
        return dict(
            mode=mode,
            profile=profile,
            dbapi=metrics.snapshot(),
            jobs=jobs,
            offered_rate=rate or None,
            relay_count=relay_count if mode == "outbox" else 0,
            worker_threads=16,
            payload_bytes=256,
            actor_seconds=actor_seconds,
            observation_seconds=observed_finish - started,
            jobs_per_second=jobs / (observed_finish - started),
            admitted_per_second=jobs / (producer_finished - started),
            enqueue_to_start_ms=quantiles([s["enqueue_to_start_ms"] for s in samples]),
            end_to_end_ms=quantiles([s["end_to_end_ms"] for s in samples]),
            sql=measured,
            sql_log_bytes=after_log - before_log,
            sql_container_cpu_percent_of_one_core=cpu_percent,
            cpu_window_seconds=cpu_elapsed,
            business_probe=probes,
            lost=0,
            duplicate_executions=duplicates,
            relay_stats=[asdict(r.stats) for r in relays],
            samples=samples,
        )
    finally:
        stop.set()
        for thread in threads:
            thread.join(15)
        worker.stop(timeout=10000)
        native.flush_all()
        native.client.close()
        with engine.begin() as conn:
            if mode == "outbox":
                store.metadata.drop_all(conn)
            md.drop_all(conn)
        engine.dispose()


PROFILES = {
    "sequential": {},
    "parallel4": {"publish_concurrency": 4},
    "reuse": {"publish_concurrency": 4, "reuse_connection": True},
    "coalesce": {"publish_concurrency": 4, "reuse_connection": True, "batch_delay": 0.02},
    "producer_batch64": {"publish_concurrency": 4, "reuse_connection": True, "producer_batch": 64},
    "no_pre_ping": {"publish_concurrency": 4, "pre_ping": False},
}


def one(args):
    ready_sql()
    probe_engine = engine_for()
    md = MetaData()
    table = Table(
        "opt_probe_" + uuid4().hex,
        md,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", Integer),
    )
    md.create_all(probe_engine)
    try:
        with probe_engine.begin() as conn:
            conn.execute(insert(table), [dict(id=n, value=0) for n in range(64)])
        item = trial("outbox", args.jobs, args.rate, table, probe_engine, profile=PROFILES[args.profile])
        item["profile_name"] = args.profile
        save(args.output, item)
        print(
            json.dumps({k: v for k, v in item.items() if k not in {"samples", "dbapi", "relay_stats"}}),
            flush=True,
        )
    finally:
        md.drop_all(probe_engine)
        probe_engine.dispose()


def campaign(args):
    dest = Path(args.output)
    dest.mkdir(parents=True, exist_ok=True)
    baseline = Path(args.baseline).resolve()
    specs = []
    rng = random.Random(73219)
    for repeat in range(3):
        names = list(PROFILES)
        rng.shuffle(names)
        for name in names:
            specs.append((name, 1024, 0, f"burst-{name}-{repeat}.json"))
    for repeat in range(2):
        names = ["sequential", "parallel4", "coalesce"]
        rng.shuffle(names)
        for name in names:
            specs.append((name, 3000, 100, f"paced-{name}-{repeat}.json"))
    specs.append(("coalesce", 60000, 100, "sustained-coalesce.json"))
    journal = []
    for name, jobs, rate, filename in specs:
        out = dest / filename
        if out.exists():
            continue
        paths = (
            [str(baseline), str(Path(__file__).resolve().parents[1])]
            if name == "sequential"
            else [str(Path(__file__).resolve().parents[1])]
        )
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(paths))
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--profile",
            name,
            "--jobs",
            str(jobs),
            "--rate",
            str(rate),
            "--output",
            str(out),
        ]
        print(json.dumps({"starting": filename}), flush=True)
        start = time.monotonic()
        result = subprocess.run(cmd, env=env)
        journal.append(dict(file=filename, seconds=time.monotonic() - start, exit_code=result.returncode))
        save(dest / "journal.json", journal)
        if result.returncode:
            raise SystemExit(result.returncode)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES)
    parser.add_argument("--jobs", type=int, default=1024)
    parser.add_argument("--rate", type=float, default=0)
    parser.add_argument("--output", required=True)
    parser.add_argument("--baseline")
    args = parser.parse_args()
    if args.profile:
        one(args)
    elif args.baseline:
        campaign(args)
    else:
        parser.error("Choose --profile or --baseline for the full campaign")


if __name__ == "__main__":
    main()
