"""Real relay SIGKILL/SIGTERM, TCP interruption, service restarts and replica workload."""

import argparse
import json
import os
import sys
import subprocess
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
import signal
import tempfile
import threading
import time
from uuid import uuid4

import dramatiq
from dramatiq import Worker
from dramatiq.brokers.redis import RedisBroker
from sqlalchemy import Column, MetaData, String, Table, func, select

from dramatiq_transactional import RedisTransport, Relay as BaseRelay, TransactionalScheduler
from live_common import (
    TCPGate,
    ready_sql,
    redis_client,
    relay_process as _spawn,
    restart,
    save,
    store_case,
    wait_until,
)


class Relay(BaseRelay):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, publish_concurrency=4, reuse_connection=True, batch_delay=0.02, **kwargs)


def relay_process(*args, **kwargs):
    return _spawn(*args, script="optimized_relay.py", **kwargs)


@contextmanager
def scenario(worker=True):
    namespace = "fault_" + uuid4().hex
    native = RedisBroker(client=redis_client(), namespace=namespace)
    observed = []
    lock = threading.Lock()

    @dramatiq.actor(broker=native, actor_name="observe", queue_name="validation", max_retries=0)
    def observe(identifier):
        with lock:
            observed.append(identifier)

    instance = Worker(native, worker_threads=4, worker_timeout=50)
    if worker:
        instance.start()
    with store_case() as store:
        procs = []
        try:
            yield store, native, observe, observed, instance, procs
        finally:
            for process in procs:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(8)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(5)
            instance.stop(timeout=10000)
            native.flush_all()
            native.client.close()


def enqueue(store, actor, count):
    ids = [str(uuid4()) for _ in range(count)]
    scheduler = TransactionalScheduler(store)
    with store.engine.begin() as conn:
        for key in ids:
            scheduler.send(actor, key, connection=conn)
    return ids


def recover(store, native, ids, observed):
    relay = Relay(
        store,
        RedisTransport(native, durability="operator-declared-aof-always"),
        lease_ms=3000,
        poll_interval=0.02,
        max_poll_interval=0.1,
    )

    def tick():
        relay.run_once()
        return set(ids).issubset(observed) and store.snapshot()["counts"] == {"published": len(ids)}

    try:
        wait_until(tick, 45)
        native.join("validation", timeout=10000)
    finally:
        relay.close()


def result(name, ids, observed, started, **extra):
    counts = Counter(observed)
    assert set(counts) == set(ids), (name, len(counts), len(ids))
    return dict(
        name=name,
        committed=len(ids),
        unique_executed=len(counts),
        lost=0,
        duplicate_executions=sum(v - 1 for v in counts.values()),
        recovery_seconds=round(time.monotonic() - started, 3),
        **extra,
    )


def fault(
    name,
    hold,
    action,
    *,
    sql_proxy=False,
    redis_proxy=False,
    signal_number=None,
    response_loss=False,
):
    with (
        scenario() as (store, native, actor, observed, instance, procs),
        tempfile.TemporaryDirectory() as td,
    ):
        ids = enqueue(store, actor, 12)
        marker = Path(td) / "held"
        release = Path(td) / "release"
        gate = TCPGate(22433 if sql_proxy else 27379) if (sql_proxy or redis_proxy) else None
        try:
            proc = relay_process(
                store,
                native.namespace,
                marker=marker,
                hold=hold,
                release=release,
                sql_port=gate.port if sql_proxy else 22433,
                redis_port=gate.port if redis_proxy else 27379,
            )
            procs.append(proc)
            wait_until(marker.exists, 30)
            started = time.monotonic()
            if action == "kill":
                proc.send_signal(signal.SIGKILL)
                proc.wait(10)
            elif action == "signal":
                proc.send_signal(signal_number)
                proc.wait(10)
                assert proc.returncode == 0
            elif action == "cut":
                if response_loss:
                    gate.drop_responses.set()
                else:
                    gate.cut()
                release.touch()
                if response_loss:
                    wait_until(lambda: bool(observed), 10)
                if sql_proxy:
                    proc.wait(15)
                    assert proc.returncode != 0
                else:

                    def publication_failed():
                        with store.engine.connect() as conn:
                            return (
                                "transport_unknown"
                                in conn.execute(select(store.rows.c.last_error)).scalars().all()
                            )

                    wait_until(publication_failed, 15)
                    proc.terminate()
                    proc.wait(10)
                gate.restore()
                replacement = relay_process(
                    store,
                    native.namespace,
                    sql_port=gate.port if sql_proxy else 22433,
                    redis_port=gate.port if redis_proxy else 27379,
                )
                procs.append(replacement)
                wait_until(
                    lambda: (
                        set(ids).issubset(observed) and store.snapshot()["counts"] == {"published": len(ids)}
                    ),
                    45,
                )
            elif action == "sql_restart":
                restart("sql")
                release.touch()
                # The supervisor may need to replace a failed relay; stop any surviving one.
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(10)
            recover(store, native, ids, observed)
            report = result(name, ids, observed, started, relay_exit_code=proc.returncode)
            if response_loss:
                assert report["duplicate_executions"] >= 1
            if action == "kill" and hold == "after":
                assert report["duplicate_executions"] >= 1
            return report
        finally:
            if gate:
                gate.close()


def producer_crash(phase):
    with (
        scenario() as (store, native, actor, observed, instance, procs),
        tempfile.TemporaryDirectory() as td,
    ):
        key = str(uuid4())
        business = Table(
            "producer_" + uuid4().hex,
            MetaData(),
            Column("id", String(36), primary_key=True),
        )
        business.create(store.engine)
        marker = Path(td) / "transaction"
        try:
            process = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__).with_name("optimized_producer.py")),
                    "--table",
                    store.rows.name,
                    "--business",
                    business.name,
                    "--id",
                    key,
                    "--phase",
                    phase,
                    "--marker",
                    str(marker),
                ],
                env=dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1])),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            procs.append(process)
            wait_until(marker.exists, 30)
            started = time.monotonic()
            process.kill()
            process.wait(10)
            with store.engine.connect() as conn:
                count = conn.execute(select(func.count()).select_from(business)).scalar_one()
            if phase == "before":
                assert count == 0 and store.snapshot()["counts"] == {}
                assert (
                    Relay(
                        store,
                        RedisTransport(native, durability="operator-declared-aof-always"),
                    ).run_once()
                    == 0
                )
                assert observed == []
                return result(
                    "producer_sigkill_before_commit",
                    [],
                    observed,
                    started,
                    rolled_back_intents=1,
                )
            assert count == 1
            recover(store, native, [key], observed)
            return result(
                "producer_sigkill_after_commit_before_publication",
                [key],
                observed,
                started,
            )
        finally:
            business.drop(store.engine)


def redis_restart():
    with scenario(worker=False) as (store, native, actor, observed, instance, procs):
        ids = enqueue(store, actor, 24)
        relay = Relay(store, RedisTransport(native, durability="operator-declared-aof-always"))
        while store.snapshot()["counts"] != {"published": len(ids)}:
            relay.run_once()
        relay.close()
        started = time.monotonic()
        restart("redis")
        instance.start()
        wait_until(lambda: set(ids).issubset(observed), 30)
        native.join("validation", timeout=10000)
        return result("redis_persistent_restart", ids, observed, started)


def rss_bytes(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except FileNotFoundError:
        pass
    return 0


def replicas(seconds, rate):
    with scenario() as (store, native, actor, observed, instance, procs):
        for _ in range(3):
            procs.append(relay_process(store, native.namespace))
        ids = []
        rss = []
        started = time.monotonic()
        next_sample = started
        for n in range(int(seconds * rate)):
            due = started + n / rate
            if due > time.monotonic():
                time.sleep(due - time.monotonic())
            ids.extend(enqueue(store, actor, 1))
            if time.monotonic() >= next_sample:
                rss.append([rss_bytes(p.pid) for p in procs])
                next_sample = time.monotonic() + 0.25
            assert all(p.poll() is None for p in procs), "Relay died during sustained workload"
        producer_finished = time.monotonic()
        wait_until(lambda: set(ids).issubset(observed), 45)
        wait_until(lambda: store.snapshot()["counts"] == {"published": len(ids)}, 30)
        native.join("validation", timeout=10000)
        report = result(
            "three_relay_processes",
            ids,
            observed,
            started,
            offered_rate=rate,
            offered_seconds=seconds,
            admitted_per_second=len(ids) / (producer_finished - started),
            peak_relay_rss_bytes=[max(row[i] for row in rss) for i in range(3)],
            rss_samples=rss,
        )
        assert report["duplicate_executions"] == 0
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--only", nargs="+")
    parser.add_argument("--replica-seconds", type=int, default=60)
    args = parser.parse_args()
    ready_sql()
    report = {
        "scope": "Real OS signals, isolated TCP gates and Docker service restarts; native Redis AOF always; single-node",
        "cases": [],
    }
    if (args.resume or args.only) and Path(args.output).exists():
        report = json.loads(Path(args.output).read_text())
    tests = [
        lambda: producer_crash("before"),
        lambda: producer_crash("after"),
        lambda: fault("sigkill_after_redis_accept_before_sql_settlement", "after", "kill"),
        lambda: fault("sigkill_after_claim_before_publication", "before", "kill"),
        lambda: fault(
            "sigterm_during_publication",
            "after",
            "signal",
            signal_number=signal.SIGTERM,
        ),
        lambda: fault("redis_tcp_interruption", "before", "cut", redis_proxy=True),
        lambda: fault(
            "redis_accept_response_lost",
            "before",
            "cut",
            redis_proxy=True,
            response_loss=True,
        ),
        lambda: fault("sql_tcp_interruption_after_accept", "after", "cut", sql_proxy=True),
        lambda: fault("sql_restart_during_claimed_batch", "before", "sql_restart"),
        redis_restart,
        lambda: replicas(args.replica_seconds, 75),
    ]
    names = [
        "producer_sigkill_before_commit",
        "producer_sigkill_after_commit_before_publication",
        "sigkill_after_redis_accept_before_sql_settlement",
        "sigkill_after_claim_before_publication",
        "sigterm_during_publication",
        "redis_tcp_interruption",
        "redis_accept_response_lost",
        "sql_tcp_interruption_after_accept",
        "sql_restart_during_claimed_batch",
        "redis_persistent_restart",
        "three_relay_processes",
    ]
    if args.only and not set(args.only).issubset(names):
        parser.error("Unknown fault case")
    done = {c["name"] for c in report["cases"]}
    for name, test in zip(names, tests):
        if args.only and name not in args.only:
            continue
        if not args.only and args.resume and name in done:
            continue
        item = test()
        if item["name"] in done:
            report["cases"] = [item if old["name"] == item["name"] else old for old in report["cases"]]
        else:
            report["cases"].append(item)
        save(args.output, report)
        print({k: v for k, v in item.items() if k != "rss_samples"}, flush=True)


if __name__ == "__main__":
    main()
