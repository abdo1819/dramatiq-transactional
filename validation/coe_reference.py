"""Adapted COE benchmark: 16-thread burst reference with a separate SQL business probe.

Run as a module in a fresh process. The database name must start outbox_bench_.
No business handlers/providers are imported or executed. Application services
must never consume this benchmark's unique Redis queues.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from importlib.metadata import version
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import subprocess
import sys
import threading
import time
import types
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
import pyodbc
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, event, text
import redis
from performance_live import BusinessProbe, container_cpu, quantiles
from live_common import engine_for
from sqlalchemy.engine import make_url
from sqlmodel import Session, SQLModel

ROOT = Path(os.environ["COE_SOURCE_ROOT"]).resolve()
sys.path.insert(0, str(ROOT))


def percentile(values, p):
    values = sorted(values)
    return round(values[max(0, math.ceil(len(values) * p) - 1)], 3) if values else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--jobs", type=int, default=500)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    pyodbc.pooling = False
    url = make_url(os.environ["OUTBOX_BENCHMARK_SQL_URL"])
    redis_url = os.environ["OUTBOX_BENCHMARK_REDIS_URL"]
    if url.get_backend_name() != "mssql" or not re.fullmatch(
        r"outbox_bench_[a-zA-Z0-9_]+", url.database or ""
    ):
        parser.error("Use a disposable SQL Server database named outbox_bench_<suffix>")
    if args.jobs < 1 or args.repeats < 1:
        parser.error("jobs/repeats must be positive")
    if "backend.core" in sys.modules:
        parser.error("Run in a fresh process: do not import the live application first")
    admin = create_engine(
        url.set(database="master"),
        isolation_level="AUTOCOMMIT",
        connect_args={"timeout": 2},
    )
    for attempt in range(60):
        try:
            with admin.connect() as c:
                if c.execute(text("SELECT DB_ID(:db)"), {"db": url.database}).scalar():
                    parser.error("Database already exists; choose a new outbox_bench_<suffix>")
                c.exec_driver_sql(f"CREATE DATABASE [{url.database}]")
                c.exec_driver_sql(f"ALTER DATABASE [{url.database}] SET DELAYED_DURABILITY=DISABLED")
                c.exec_driver_sql(f"ALTER DATABASE [{url.database}] SET READ_COMMITTED_SNAPSHOT ON")
            break
        except Exception:
            if attempt == 59:
                raise
            time.sleep(1)
    engines = [
        create_engine(
            url,
            pool_size=10,
            max_overflow=5,
            pool_pre_ping=True,
            pool_recycle=1800,
            hide_parameters=True,
        )
        for _ in range(3)
    ]
    producer_engine, publisher_engine, worker_engine = engines

    @contextmanager
    def publisher_session():
        with Session(publisher_engine) as session:
            yield session

    # Bypass only package startup and runtime binding, not publisher/service code.
    # Importing backend.core.__init__ would initialize production providers.
    core = types.ModuleType("backend.core")
    core.__path__ = [str(ROOT / "backend/core")]
    database = types.ModuleType("backend.core.database")
    database.get_db_session = publisher_session
    sys.modules["backend.core"] = core
    sys.modules["backend.core.database"] = database
    from backend.domain.entities import JobOutbox, TaskLog
    from backend.core.outbox_publisher import (
        OutboxPublisher,
        POLL_INTERVAL_SECONDS,
        PUBLISH_BATCH_SIZE,
    )
    from backend.services.jobs import enqueue_job, JobType
    from backend.services.jobs.outbox_service import (
        claim_message,
        finalize_owned_delivery,
        database_utcnow,
    )

    SQLModel.metadata.create_all(producer_engine, tables=[TaskLog.__table__, JobOutbox.__table__])
    probe_engine = engine_for(database=url.database)
    probe_metadata = MetaData()
    probe_table = Table(
        "business_probe",
        probe_metadata,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", Integer),
    )
    probe_metadata.create_all(probe_engine)
    with probe_engine.begin() as conn:
        conn.execute(probe_table.insert(), [dict(id=n, value=0) for n in range(64)])
    totals = {"statements": 0, "commits": 0}
    metrics_lock = threading.Lock()

    def statement(*_):
        with metrics_lock:
            totals["statements"] += 1

    def commit(*_):
        with metrics_lock:
            totals["commits"] += 1

    for engine in engines:
        event.listen(engine, "before_cursor_execute", statement)
        event.listen(engine, "commit", commit)

    def trial(*, jobs, threads, publishers=1, rate=0, idle=False):
        with producer_engine.begin() as c:
            c.exec_driver_sql("UPDATE task_logs SET active_message_id=NULL")
            c.exec_driver_sql("DELETE FROM job_outbox")
            c.exec_driver_sql("DELETE FROM task_logs")
        namespace = "outbox_bench_" + uuid4().hex
        broker = RedisBroker(
            client=redis.Redis.from_url(redis_url, socket_timeout=0.75, socket_connect_timeout=0.75),
            namespace=namespace,
        )
        records = {}
        lock = threading.Lock()
        done = threading.Event()
        completed = set()
        duplicates = [0]
        late_observations = [0]

        @dramatiq.actor(broker=broker, queue_name=namespace, max_retries=0)
        def listener(message_id, task_log_id, generation):
            arrived = time.perf_counter()
            with Session(worker_engine) as db:
                claimed = claim_message(db, message_id, task_log_id, generation)
            if not claimed:
                duplicates[0] += 1
                return
            execution_start = time.perf_counter()
            with Session(worker_engine) as db:
                task = db.get(TaskLog, task_log_id)
                task.status = "completed"
                task.completed_at = database_utcnow(db)
                db.add(task)
                db.flush()
                assert finalize_owned_delivery(
                    db,
                    message_id=message_id,
                    task_log_id=task_log_id,
                    generation=generation,
                )
                db.commit()
            finished = time.perf_counter()
            # Producer commit can return after the consumer already sees it.
            # Keep end-to-end times; clamp the observed commit-return boundary.
            record = records[task_log_id]
            assert record["commit_observed"].wait(5)
            with lock:
                record.update(arrived=arrived, execution_start=execution_start, finished=finished)
                if arrived < record["committed"]:
                    late_observations[0] += 1
                completed.add(task_log_id)
                if len(completed) == jobs:
                    done.set()

        fake_worker = types.ModuleType("backend.core.worker")
        fake_worker.business_job_listener = listener
        sys.modules["backend.core.worker"] = fake_worker

        class MeasuredPublisher(OutboxPublisher):
            def _publish(self, message):
                super()._publish(message)
                records[message.task_log_id]["redis_send_returned"] = time.perf_counter()

        relays = [MeasuredPublisher() for _ in range(publishers)]
        # Startup cleanup remains real but is warmed outside measured workload.
        for relay in relays:
            relay.publish_once()
        workers = Worker(broker, worker_threads=threads, worker_timeout=50)
        workers.start()
        relay_threads = [threading.Thread(target=relay.run, daemon=True) for relay in relays]
        for thread in relay_threads:
            thread.start()

        def submit(_):
            task_id = str(uuid4())
            record = {
                "submitted": time.perf_counter(),
                "commit_observed": threading.Event(),
            }
            records[task_id] = record
            with Session(producer_engine) as db:
                task = TaskLog(id=task_id, task_name="outbox_benchmark", status="queued")
                enqueue_job(
                    db,
                    task=task,
                    job_type=JobType.FIGURE_FINALIZE,
                    payload={"file_id": "x" * 256},
                    max_attempts=1,
                )
                db.commit()
            record["committed"] = time.perf_counter()
            record["commit_observed"].set()
            return task_id

        with metrics_lock:
            totals.update(statements=0, commits=0)
        with producer_engine.connect() as c:
            log_before = c.execute(
                text(
                    "SELECT SUM(num_of_bytes_written) FROM sys.dm_io_virtual_file_stats(DB_ID(),NULL) v JOIN sys.database_files f ON v.file_id=f.file_id WHERE f.type=1"
                )
            ).scalar_one()
        before_cpu = container_cpu("sql")
        cpu_started = time.perf_counter()
        probe = BusinessProbe(probe_engine, probe_table)
        probe.__enter__()
        start = time.perf_counter()
        try:
            if idle:
                rng = random.Random(42)
                for n in range(jobs):
                    time.sleep(rng.uniform(1.05, 1.95))
                    task_id = submit(n)
                    deadline = time.monotonic() + 10
                    while task_id not in completed and time.monotonic() < deadline:
                        time.sleep(0.005)
                    assert task_id in completed
            elif rate:
                for n in range(jobs):
                    pause = start + n / rate - time.perf_counter()
                    if pause > 0:
                        time.sleep(pause)
                    submit(n)
            else:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    list(pool.map(submit, range(jobs)))
            producer_finished = time.perf_counter()
            assert done.wait(150), f"Only {len(completed)}/{jobs} completed"
            finish = max(producer_finished, max(r["finished"] for r in records.values()))
            broker.join(namespace, timeout=150000)
            with producer_engine.connect() as c:
                log_after = c.execute(
                    text(
                        "SELECT SUM(num_of_bytes_written) FROM sys.dm_io_virtual_file_stats(DB_ID(),NULL) v JOIN sys.database_files f ON v.file_id=f.file_id WHERE f.type=1"
                    )
                ).scalar_one()
                status = dict(c.execute(text("SELECT status,COUNT(*) FROM job_outbox GROUP BY status")).all())
                assert status == {"completed": jobs}, status
            measured = dict(totals)
            probe.__exit__(None, None, None)
            probe_samples = [ms for when, ms in probe.samples if start <= when <= finish]
            cpu_window = time.perf_counter() - cpu_started
            sql_cpu = (container_cpu("sql") - before_cpu) / 1e6 / cpu_window * 100

            def distribution(key, origin):
                values = [max(0, r[key] - r[origin]) * 1000 for r in records.values()]
                return {
                    "p50": percentile(values, 0.5),
                    "p95": percentile(values, 0.95),
                    "p99": percentile(values, 0.99),
                }

            return dict(
                mode="idle_arrivals" if idle else "sustained" if rate else "burst",
                jobs=jobs,
                worker_threads=threads,
                publishers=publishers,
                target_rate=rate or None,
                seconds=round(finish - start, 3),
                jobs_per_second=round(jobs / (finish - start), 3),
                producer_jobs_per_second=round(jobs / (producer_finished - start), 3),
                enqueue_to_listener_ms=distribution("arrived", "submitted"),
                commit_return_to_listener_ms=distribution("arrived", "committed"),
                enqueue_to_business_start_ms=distribution("execution_start", "submitted"),
                enqueue_to_terminal_commit_ms=distribution("finished", "submitted"),
                samples=[
                    dict(
                        id=key,
                        enqueue_to_listener_ms=max(0, record["arrived"] - record["submitted"]) * 1000,
                        enqueue_to_terminal_commit_ms=(record["finished"] - record["submitted"]) * 1000,
                    )
                    for key, record in records.items()
                ],
                sql=measured,
                business_probe={
                    "transactions": len(probe_samples),
                    "latency_ms": quantiles(probe_samples),
                    "errors": probe.errors,
                },
                sql_container_cpu_percent_of_one_core=sql_cpu,
                cpu_window_seconds=cpu_window,
                sql_log_bytes=log_after - log_before,
                unique_completed=len(completed),
                stale_deliveries=duplicates[0],
                listener_before_producer_commit_return=late_observations[0],
            )
        finally:
            probe.__exit__(None, None, None)
            for relay in relays:
                relay.stop()
            for thread in relay_threads:
                thread.join(timeout=20)
                assert not thread.is_alive()
            workers.stop(timeout=10000)
            broker.flush(namespace)
            broker.close()

    report = {
        "source_commit": subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
        ).strip(),
        "source_sha256": {
            str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [
                ROOT / "backend/core/outbox_publisher.py",
                ROOT / "backend/services/jobs/outbox_service.py",
                ROOT / "backend/services/jobs/contracts.py",
            ]
        },
        "dependencies": {p: version(p) for p in ["dramatiq", "sqlmodel", "SQLAlchemy", "redis", "pyodbc"]},
        "publisher_poll_seconds": POLL_INTERVAL_SECONDS,
        "publish_batch_size": PUBLISH_BATCH_SIZE,
        "scope": "Actual publisher, enqueue_job, claim_message and finalize_owned_delivery; isolated binding and no-op listener. Excludes full business listener wrapper and real domain/provider work.",
        "durability": "SQL delayed durability disabled, Redis AOF appendfsync always; single-node local volumes",
        "runs": [],
    }
    report["harness_note"] = (
        "Adapted original COE no-op benchmark: 16 threads, 50ms worker timeout, explicit Redis timeouts, burst only, concurrent SQL probe. Runtime publisher/services unchanged."
    )
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    def save(result):
        report["runs"].append(result)
        output.write_text(json.dumps(report, indent=2))
        print(json.dumps({k: v for k, v in result.items() if k != "samples"}), flush=True)

    try:
        for repeat in range(args.repeats):
            for threads in (16,):
                result = trial(jobs=args.jobs, threads=threads)
                result["repeat"] = repeat
                save(result)
    finally:
        for engine in engines:
            engine.dispose()
        with admin.connect() as c:
            c.exec_driver_sql(f"ALTER DATABASE [{url.database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            c.exec_driver_sql(f"DROP DATABASE [{url.database}]")
        admin.dispose()
        probe_engine.dispose()


if __name__ == "__main__":
    main()
