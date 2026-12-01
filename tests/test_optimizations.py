from concurrent.futures import ThreadPoolExecutor
import threading
import time

import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from dramatiq_transactional import PermanentPublicationError, Relay
from test_transactions import message


def populate(storage, scheduler, count):
    messages = [message() for _ in range(count)]
    with storage.engine.begin() as conn:
        scheduler.enqueue_many(messages, connection=conn)
    return messages


def test_batch_rolls_back_its_own_savepoint_preserving_caller_work(storage, scheduler):
    first, second = message(), message()
    with storage.engine.begin() as conn:
        scheduler.enqueue(first, connection=conn)
        with pytest.raises(IntegrityError):
            scheduler.enqueue_many([second, first], connection=conn)
        assert conn.in_transaction()
        assert conn.execute(select(storage.rows.c.intent_id)).scalars().all() == [first.message_id]
    assert [c.intent_id for c in storage.claim()] == [first.message_id]


def test_batch_outer_rollback_and_delays(storage, scheduler):
    msgs = [message(), message()]
    with pytest.raises(RuntimeError):
        with storage.engine.begin() as conn:
            receipts = scheduler.enqueue_many(msgs, connection=conn)
            assert [r.intent_id for r in receipts] == [m.message_id for m in msgs]
            raise RuntimeError("rollback caller")
    assert storage.claim() == []
    with storage.engine.begin() as conn:
        scheduler.enqueue_many(msgs, connection=conn, delay=10000)
    assert storage.claim() == []


def test_batch_prevalidates_before_inserting(storage, scheduler):
    with storage.engine.begin() as conn:
        with pytest.raises(TypeError):
            scheduler.enqueue_many([message(), object()], connection=conn)
        with pytest.raises(ValueError):
            scheduler.enqueue_many((message() for _ in range(257)), connection=conn)
        assert conn.execute(select(storage.rows.c.position)).all() == []


def test_batch_accepts_session_and_keeps_native_envelope(storage, scheduler):
    msgs = [message(options={"retries": n}) for n in range(3)]
    with Session(storage.engine) as session:
        with session.begin():
            scheduler.enqueue_many(msgs, session=session)
    from dramatiq import Message

    assert {Message.decode(c.payload).message_id for c in storage.claim()} == {m.message_id for m in msgs}


def test_parallel_calls_are_bounded_and_partial_results_survive(storage, scheduler):
    msgs = populate(storage, scheduler, 20)
    active = peak = 0
    lock = threading.Lock()

    class Transport:
        def publish(self, msg):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                time.sleep(0.02)
                if msg.message_id == msgs[0].message_id:
                    raise TimeoutError("ambiguous")
                if msg.message_id == msgs[1].message_id:
                    raise PermanentPublicationError("poison")
            finally:
                with lock:
                    active -= 1

    relay = Relay(
        storage, Transport(), publish_concurrency=4, max_inflight_bytes=32 * storage.max_payload_bytes
    )
    try:
        relay.run_once()
    finally:
        relay.close()
    assert 1 < peak <= 4
    assert storage.snapshot()["counts"] == {"published": 18, "pending": 1, "dead": 1}
    assert relay.stats.accepted == 18 and relay.stats.unknown == 1


def test_parallel_shutdown_does_not_fill_an_unbounded_executor_queue(storage, scheduler):
    populate(storage, scheduler, 20)
    stop = threading.Event()
    seen = []
    lock = threading.Lock()

    class Transport:
        def publish(self, msg):
            with lock:
                seen.append(msg.message_id)
            stop.set()
            time.sleep(0.02)

    relay = Relay(
        storage, Transport(), publish_concurrency=4, max_inflight_bytes=32 * storage.max_payload_bytes
    )
    try:
        relay.run_once(stop=stop)
    finally:
        relay.close()
    assert 1 <= len(seen) <= 4
    assert storage.snapshot()["counts"] == {"published": len(seen), "leased": 20 - len(seen)}


def test_connection_reuse_is_private_and_never_holds_sql_transaction(storage, scheduler):
    populate(storage, scheduler, 8)
    checkouts = []
    transactions = set()

    def checkout(*_):
        checkouts.append(True)

    def begin(conn):
        transactions.add(id(conn))

    def end(conn):
        transactions.discard(id(conn))

    event.listen(storage.engine, "checkout", checkout)
    event.listen(storage.engine, "begin", begin)
    event.listen(storage.engine, "commit", end)
    event.listen(storage.engine, "rollback", end)

    class Transport:
        def publish(self, msg):
            assert not transactions

    relay = Relay(storage, Transport(), publish_concurrency=4, reuse_connection=True)
    try:
        relay.run_once()
        assert len(checkouts) == 1
    finally:
        relay.close()
        for name, fn in [("checkout", checkout), ("begin", begin), ("commit", end), ("rollback", end)]:
            event.remove(storage.engine, name, fn)


def test_connection_scope_does_not_share_with_another_thread(storage):
    with storage.connection_scope() as first:
        with storage.connection_scope() as nested:
            assert nested is first

        def another():
            with storage.connection_scope() as second:
                assert second is not first
                return id(second.connection.driver_connection)

        with ThreadPoolExecutor(max_workers=1) as pool:
            assert pool.submit(another).result() != id(first.connection.driver_connection)
        assert not first.in_transaction()
    assert first.closed


def test_commit_hint_wakes_slow_polling_and_stop_is_responsive(storage, scheduler):
    waiting = threading.Event()
    published = threading.Event()
    stop = threading.Event()
    original = storage.claim

    def claim(**kwargs):
        result = original(**kwargs)
        if not result:
            waiting.set()
        return result

    storage.claim = claim

    class Transport:
        def publish(self, msg):
            published.set()

    relay = Relay(storage, Transport(), poll_interval=3, max_poll_interval=10, reuse_connection=True)
    errors = []

    def run():
        try:
            relay.run(stop=stop)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert waiting.wait(3)
        populate(storage, scheduler, 1)
        relay.wake()
        assert published.wait(2)  # First fallback poll would still be three seconds away.
    finally:
        stop.set()
        thread.join(3)
        storage.claim = original
    assert not thread.is_alive() and not errors


def test_owned_scope_restores_driver_timeout_before_return_to_shared_pool(storage):
    if not storage.mssql:
        pytest.skip("ODBC query timeout property")
    from sqlalchemy import create_engine
    from dramatiq_transactional import SQLAlchemyStorage

    engine = create_engine(storage.engine.url, hide_parameters=True, pool_size=1, max_overflow=0)
    try:
        with engine.connect() as conn:
            conn.connection.driver_connection.timeout = 17
        owned = SQLAlchemyStorage(engine, table=storage.rows.name, query_timeout=2)
        with owned.connection_scope() as conn:
            assert conn.connection.driver_connection.timeout == 2
        with engine.connect() as conn:
            assert conn.connection.driver_connection.timeout == 17
    finally:
        engine.dispose()


def test_batch_savepoint_does_not_flush_pending_orm_objects(storage, scheduler):
    from sqlalchemy import Column, Integer, MetaData, Table
    from sqlalchemy.orm import registry
    from uuid import uuid4

    mapping = registry()
    table = Table("pending_batch_" + uuid4().hex, MetaData(), Column("id", Integer, primary_key=True))

    class Record:
        pass

    mapping.map_imperatively(Record, table)
    table.create(storage.engine)
    try:
        with Session(storage.engine) as session:
            with session.begin():
                row = Record()
                row.id = 1
                session.add(row)
                scheduler.enqueue_many([message(), message()], session=session)
                assert row in session.new
    finally:
        table.drop(storage.engine)
        mapping.dispose()


def test_batch_encoded_byte_cap_prevents_partial_insertion(storage):
    from dramatiq_transactional import SQLAlchemyStorage, TransactionalScheduler

    bounded = SQLAlchemyStorage(
        storage.engine, table=storage.rows.name, max_batch_bytes=storage.max_payload_bytes
    )
    payload = "x" * (storage.max_payload_bytes // 2)
    with storage.engine.begin() as conn:
        with pytest.raises(ValueError, match="max_batch_bytes"):
            TransactionalScheduler(bounded).enqueue_many(
                [message(args=(payload,)), message(args=(payload,))], connection=conn
            )
        assert conn.execute(select(storage.rows.c.position)).all() == []
