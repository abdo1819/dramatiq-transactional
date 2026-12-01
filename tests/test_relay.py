from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import threading
import time

import pytest
from sqlalchemy import event, select

from dramatiq_transactional import PermanentPublicationError, Relay
from dramatiq_transactional.types import Outcome
from test_transactions import message


class RecordingTransport:
    def __init__(self):
        self.messages = []

    def publish(self, msg):
        self.messages.append(msg)


def enqueue(storage, scheduler, count=1):
    messages = [message() for _ in range(count)]
    with storage.engine.begin() as conn:
        for msg in messages:
            scheduler.enqueue(msg, connection=conn)
    return messages


def expire(storage):
    with storage.engine.begin() as conn:
        conn.execute(storage.rows.update().values(lease_until=datetime(2000, 1, 1)))


def ready(storage):
    with storage.engine.begin() as conn:
        conn.execute(storage.rows.update().values(available_at=datetime(2000, 1, 1)))


def test_batch_publication_without_worker_sql(storage, scheduler):
    msgs = enqueue(storage, scheduler, 10)
    transport = RecordingTransport()
    relay = Relay(storage, transport)
    assert relay.run_once() == 10
    assert {m.message_id for m in transport.messages} == {m.message_id for m in msgs}
    assert storage.snapshot()["counts"] == {"published": 10}
    assert relay.run_once() == 0
    assert relay.stats.settled == 10


def test_crash_after_acceptance_before_settlement_duplicates(storage, scheduler, monkeypatch):
    msg = enqueue(storage, scheduler)[0]
    transport = RecordingTransport()
    relay = Relay(storage, transport)
    settle = storage.settle
    monkeypatch.setattr(storage, "settle", lambda *_: (_ for _ in ()).throw(RuntimeError("crash")))
    with pytest.raises(RuntimeError, match="crash"):
        relay.run_once()
    assert storage.snapshot()["counts"] == {"leased": 1}
    monkeypatch.setattr(storage, "settle", settle)
    expire(storage)
    relay.run_once()
    assert [m.message_id for m in transport.messages] == [msg.message_id] * 2
    assert storage.snapshot()["counts"] == {"published": 1}


def test_stale_epochs_cannot_settle_or_renew(storage, scheduler):
    enqueue(storage, scheduler)
    old = storage.claim()[0]
    expire(storage)
    assert storage.settle([Outcome(old, "published")]) == 0
    new = storage.claim()[0]
    assert old.token != new.token and new.attempts == 2
    assert storage.renew([old], lease_ms=30_000) == 0
    assert storage.settle([Outcome(old, "published")]) == 0
    assert storage.settle([Outcome(new, "published")]) == 1


def test_unknown_outcome_and_partial_rejection(storage, scheduler):
    msgs = enqueue(storage, scheduler, 3)

    class Ambiguous:
        def publish(self, msg):
            if msg.message_id == msgs[0].message_id:
                raise TimeoutError("secret connection string must never be stored")
            if msg.message_id == msgs[1].message_id:
                raise PermanentPublicationError("invalid destination")

    relay = Relay(storage, Ambiguous())
    relay.run_once()
    assert storage.snapshot()["counts"] == {"pending": 1, "dead": 1, "published": 1}
    with storage.engine.connect() as conn:
        reasons = set(conn.execute(select(storage.rows.c.last_error)).scalars())
    assert reasons == {None, "transport_unknown", "transport_rejected"}
    ready(storage)
    relay.transport = RecordingTransport()
    assert relay.run_once() == 1
    assert storage.snapshot()["counts"] == {"dead": 1, "published": 2}


def test_multiple_relay_claims_are_disjoint(storage, scheduler):
    enqueue(storage, scheduler, 32)
    with ThreadPoolExecutor(max_workers=4) as pool:
        batches = list(pool.map(lambda _: storage.claim(limit=8), range(4)))
    ids = [claim.intent_id for batch in batches for claim in batch]
    assert len(ids) == len(set(ids))
    # READPAST may skip locked index ranges and return a short batch under contention.
    for _ in range(4):
        ids.extend(claim.intent_id for claim in storage.claim(limit=8))
    assert len(ids) == len(set(ids)) == 32


def test_shutdown_leaves_unsent_claim_recoverable(storage, scheduler):
    enqueue(storage, scheduler, 2)
    stop = threading.Event()

    class Stopping(RecordingTransport):
        def publish(self, msg):
            super().publish(msg)
            stop.set()

    transport = Stopping()
    relay = Relay(storage, transport)
    relay.run_once(stop=stop)
    assert len(transport.messages) == 1
    assert storage.snapshot()["counts"] == {"leased": 1, "published": 1}
    expire(storage)
    assert relay.run_once() == 1
    assert storage.snapshot()["counts"] == {"published": 2}


def test_heartbeat_preserves_claim_during_slow_publish(storage, scheduler):
    if not storage.mssql:
        pytest.skip("SQLite second-resolution reference clock is not a lease timing oracle")
    enqueue(storage, scheduler)
    during = []

    class Slow:
        def publish(self, msg):
            time.sleep(0.8)
            during.extend(storage.claim(lease_ms=600))

    relay = Relay(storage, Slow(), lease_ms=600)
    relay.run_once()
    assert during == []
    assert storage.snapshot()["counts"] == {"published": 1}


def test_byte_bound_and_no_sql_transaction_around_publish(storage, scheduler):
    enqueue(storage, scheduler, 3)
    active = []

    def began(conn):
        active.append(conn)

    def ended(conn):
        if conn in active:
            active.remove(conn)

    class Inspecting:
        def publish(self, msg):
            assert not active

    event.listen(storage.engine, "begin", began)
    event.listen(storage.engine, "commit", ended)
    event.listen(storage.engine, "rollback", ended)
    try:
        relay = Relay(storage, Inspecting(), max_inflight_bytes=storage.max_payload_bytes)
        assert relay.run_once() == 1
        assert relay.stats.accepted == 1
    finally:
        event.remove(storage.engine, "begin", began)
        event.remove(storage.engine, "commit", ended)
        event.remove(storage.engine, "rollback", ended)


def test_poison_envelope_and_retention(storage, scheduler):
    enqueue(storage, scheduler, 2)
    with storage.engine.begin() as conn:
        first = conn.execute(select(storage.rows.c.position).limit(1)).scalar_one()
        conn.execute(storage.rows.update().where(storage.rows.c.position == first).values(payload=b"bad"))
    relay = Relay(storage, RecordingTransport())
    relay.run_once()
    with storage.engine.begin() as conn:
        conn.execute(
            storage.rows.update()
            .where(storage.rows.c.status == "published")
            .values(published_at=datetime(2000, 1, 1))
        )
    assert storage.cleanup(retention_seconds=1) == 1
    assert storage.snapshot()["counts"] == {"dead": 1}


def test_sql_commits_are_batched(storage, scheduler):
    enqueue(storage, scheduler, 10)
    commits = []

    def committed(conn):
        commits.append(True)

    event.listen(storage.engine, "commit", committed)
    try:
        Relay(storage, RecordingTransport()).run_once()
    finally:
        event.remove(storage.engine, "commit", committed)
    assert len(commits) == 2  # One claim and one settlement, rather than one commit/message.


def test_lost_lease_stops_further_publication(storage, scheduler, monkeypatch):
    enqueue(storage, scheduler, 2)
    renewal_attempted = threading.Event()

    def fail_renewal(*args, **kwargs):
        renewal_attempted.set()
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(storage, "renew", fail_renewal)

    class Waiting(RecordingTransport):
        def publish(self, msg):
            super().publish(msg)
            assert renewal_attempted.wait(5)

    transport = Waiting()
    relay = Relay(storage, transport, lease_ms=3_000)
    relay.run_once()
    assert len(transport.messages) == 1
    assert relay.stats.lease_errors == 1
    assert storage.snapshot()["counts"] == {"published": 1, "leased": 1}


def test_drop_with_retained_intents_is_rejected(storage, scheduler):
    from dramatiq_transactional import SchemaError

    enqueue(storage, scheduler)
    with pytest.raises(SchemaError):
        storage.drop_empty_schema()
