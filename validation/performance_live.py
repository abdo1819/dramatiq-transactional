"""Same-host native/dual-write/transactional comparison with a concurrent SQL probe."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict
import json
import http.client
import socket
import math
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
    select,
    update,
)

from dramatiq_transactional import (
    RedisTransport,
    Relay,
    SQLAlchemyStorage,
    TransactionalScheduler,
)
from live_common import engine_for, ready_sql, redis_client, save, wait_until


def quantiles(values):
    values = sorted(values)
    return {
        f"p{p}": round(values[max(0, math.ceil(len(values) * p / 100) - 1)], 3) if values else None
        for p in (50, 95, 99)
    }


def log_bytes(engine):
    with engine.connect() as conn:
        return conn.exec_driver_sql(
            "SELECT SUM(num_of_bytes_written) FROM sys.dm_io_virtual_file_stats(DB_ID(),NULL) v JOIN sys.database_files f ON v.file_id=f.file_id WHERE f.type=1"
        ).scalar_one()


def container_cpu(service):
    # Docker Engine API works on both cgroup v1 and v2; no container filesystem assumptions.
    container = subprocess.check_output(
        [
            "docker",
            "compose",
            "-p",
            "dramatiq-transactional-validation",
            "-f",
            str(Path(__file__).with_name("compose.yml")),
            "ps",
            "-q",
            service,
        ],
        text=True,
    ).strip()
    connection = http.client.HTTPConnection("localhost", timeout=10)
    connection.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.sock.settimeout(10)
    connection.sock.connect("/var/run/docker.sock")
    try:
        connection.request("GET", f"/containers/{container}/stats?stream=false&one-shot=true")
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError("Docker statistics unavailable")
        stats = json.loads(response.read())
        return stats["cpu_stats"]["cpu_usage"]["total_usage"] // 1000
    finally:
        connection.close()


class BusinessProbe:
    """Fixed-rate indexed read/update/commit mix, separate engine and instrumentation."""

    def __init__(self, engine, table):
        self.engine, self.table = engine, table
        self.stop = threading.Event()
        self.samples = []
        self.errors = 0
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        n = 0
        while not self.stop.is_set():
            started = time.perf_counter()
            try:
                with self.engine.begin() as conn:
                    conn.execute(select(self.table.c.value).where(self.table.c.id == n % 64)).scalar_one()
                    conn.execute(
                        update(self.table)
                        .where(self.table.c.id == n % 64)
                        .values(value=self.table.c.value + 1)
                    )
                self.samples.append((started, (time.perf_counter() - started) * 1000))
            except Exception:
                self.errors += 1
            n += 1
            self.stop.wait(max(0, 0.05 - (time.perf_counter() - started)))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(10)


def trial(mode, jobs, rate, probe_table, probe_engine, *, relay_count=1, actor_seconds=0):
    engine = engine_for()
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--soak-seconds", type=int, default=600)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    ready_sql()
    engine = engine_for()
    md = MetaData()
    table = Table(
        "probe_" + uuid4().hex,
        md,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", Integer),
    )
    md.create_all(engine)
    with engine.begin() as conn:
        conn.execute(insert(table), [dict(id=n, value=0) for n in range(64)])
    report = {
        "scope": "Same 256B no-op, 16 worker threads, 4 burst producers, AOF always, single-node; SQL control and outbox add one business row/task. Native alone is weaker semantics. SQL client events exclude driver pings/setup.",
        "runs": [],
    }
    if args.resume and Path(args.output).exists():
        report = json.loads(Path(args.output).read_text())
    try:
        if "business_baseline" not in report:
            with BusinessProbe(engine, table) as probe:
                time.sleep(2 if args.smoke else 30)
            report["business_baseline"] = {
                "transactions": len(probe.samples),
                "latency_ms": quantiles([ms for _, ms in probe.samples]),
                "errors": probe.errors,
            }
            save(args.output, report)
        specs = []
        rng = random.Random(8675309)
        for repeat in range(args.repeats):
            modes = ["redis", "dual_write", "outbox"]
            rng.shuffle(modes)
            for mode in modes:
                specs.append((mode, 1000, 0, repeat, 1))
        for repeat in range(3):
            modes = ["redis", "dual_write", "outbox"]
            rng.shuffle(modes)
            for mode in modes:
                specs.append((mode, 3000, 100, repeat, 1))
        specs.append(("outbox", args.soak_seconds * 100, 100, 0, 1))
        specs.append(("outbox", 3000, 100, 0, 3))
        if args.smoke:
            specs = [(mode, 100, 0, 0, 1) for mode in ("redis", "dual_write", "outbox")]
        for mode, jobs, rate, repeat, replicas in specs[len(report["runs"]) :]:
            item = trial(mode, jobs, rate, table, engine, relay_count=replicas)
            item.update(repeat=repeat)
            report["runs"].append(item)
            save(args.output, report)
            print(
                json.dumps({k: v for k, v in item.items() if k != "samples"}),
                flush=True,
            )
    finally:
        md.drop_all(engine)
        engine.dispose()


if __name__ == "__main__":
    main()
