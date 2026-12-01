from uuid import uuid4

import pytest
from dramatiq import Message
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, event, insert, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, registry

from dramatiq_transactional import SQLAlchemyStorage, SchemaError


def message(**changes):
    values = dict(queue_name="default", actor_name="analyze", args=(123,), kwargs={}, options={})
    values.update(changes)
    return Message(**values)


def test_business_commit_and_rollback(storage, scheduler):
    business = Table("biz_" + uuid4().hex, MetaData(), Column("id", Integer, primary_key=True))
    business.create(storage.engine)
    try:
        committed, rolled_back = message(), message()
        with storage.engine.begin() as conn:
            conn.execute(insert(business).values(id=1))
            receipt = scheduler.enqueue(committed, connection=conn)
            assert receipt.intent_id == committed.message_id
        with pytest.raises(RuntimeError):
            with storage.engine.begin() as conn:
                conn.execute(insert(business).values(id=2))
                scheduler.enqueue(rolled_back, connection=conn)
                raise RuntimeError("crash before commit")
        assert [c.intent_id for c in storage.claim()] == [committed.message_id]
        with storage.engine.connect() as conn:
            assert conn.execute(select(business.c.id)).scalars().all() == [1]
    finally:
        business.drop(storage.engine)


def test_session_and_savepoint_scope(storage, scheduler):
    a, b, c = message(), message(), message()
    with Session(storage.engine) as session:
        with session.begin():
            scheduler.enqueue(a, session=session)
            with session.begin_nested():
                scheduler.enqueue(b, session=session)
            nested = session.begin_nested()
            scheduler.enqueue(c, session=session)
            nested.rollback()
        assert not session.in_transaction()
    assert {claim.intent_id for claim in storage.claim()} == {a.message_id, b.message_id}


def test_enqueue_does_not_commit_close_or_run_native_hooks(storage, scheduler):
    with storage.engine.connect() as conn:
        tx = conn.begin()
        scheduler.enqueue(message(), connection=conn)
        assert tx.is_active and not conn.closed
        tx.rollback()
    assert storage.claim() == []


def test_reject_inactive_autocommit_and_other_engine(storage, scheduler):
    with storage.engine.connect() as conn:
        with pytest.raises(ValueError):
            scheduler.enqueue(message(), connection=conn)
    with storage.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        with conn.begin():
            with pytest.raises(ValueError, match="utocommit"):
                scheduler.enqueue(message(), connection=conn)
    with Session(storage.engine) as session:
        with pytest.raises(ValueError):
            scheduler.enqueue(message(), session=session)
    other = create_engine("sqlite:///:memory:")
    try:
        with other.begin() as conn:
            with pytest.raises(ValueError, match="storage engine"):
                scheduler.enqueue(message(), connection=conn)
    finally:
        other.dispose()


def test_no_implicit_flush(storage, scheduler):
    mapping = registry()
    table = Table("pending_" + uuid4().hex, mapping.metadata, Column("id", Integer, primary_key=True))

    class Record:
        pass

    mapping.map_imperatively(Record, table)
    table.create(storage.engine)
    flushes = []
    try:
        with Session(storage.engine) as session:
            event.listen(session, "before_flush", lambda *_: flushes.append(True))
            with session.begin():
                row = Record()
                row.id = 1
                session.add(row)
                scheduler.enqueue(message(), session=session)
                assert row in session.new
                assert flushes == []
            assert flushes == [True]  # The caller's commit, rather than scheduling, flushes.
    finally:
        table.drop(storage.engine)
        mapping.dispose()


def test_duplicate_id_requires_caller_rollback(storage, scheduler):
    msg = message()
    with pytest.raises(IntegrityError):
        with storage.engine.begin() as conn:
            scheduler.enqueue(msg, connection=conn)
            scheduler.enqueue(msg, connection=conn)
    assert storage.claim() == []


def test_payload_and_delay_validation(storage, scheduler):
    with storage.engine.begin() as conn:
        for delay in (-1, True, 2**31):
            with pytest.raises(ValueError):
                scheduler.enqueue(message(), connection=conn, delay=delay)
        with pytest.raises(ValueError, match="payload"):
            scheduler.enqueue(message(args=("x" * storage.max_payload_bytes,)), connection=conn)
    assert storage.claim() == []


def test_scheduling_keeps_timestamp_and_options(storage, scheduler):
    msg = message(options={"retries": 2, "time_limit": 500})
    with storage.engine.begin() as conn:
        scheduler.enqueue(msg, connection=conn, delay=10_000)
    assert storage.claim() == []
    with storage.engine.begin() as conn:
        conn.execute(storage.rows.update().values(available_at=text("'2000-01-01'")))
    assert Message.decode(storage.claim()[0].payload) == msg


def test_explicit_schema_lifecycle(storage):
    storage.initialize()
    storage.check_schema()
    storage.drop_empty_schema()
    with pytest.raises(SchemaError):
        storage.check_schema()
    storage.initialize()
    storage.check_schema()
    with storage.engine.begin() as conn:
        conn.execute(storage.versions.update().values(version=99))
    with pytest.raises(SchemaError):
        storage.initialize()


def test_no_automatic_ddl(storage):
    other = SQLAlchemyStorage(storage.engine, table="missing_" + uuid4().hex)
    with pytest.raises(SchemaError):
        other.check_schema()


def test_session_borrowing_connection_preserves_outer_rollback(storage, scheduler):
    with storage.engine.connect() as conn:
        outer = conn.begin()
        with Session(conn) as session:
            with session.begin():
                scheduler.enqueue(message(), session=session)
        assert outer.is_active
        outer.rollback()
    assert storage.claim() == []


def test_mixed_default_and_table_bind_rejected(storage, scheduler):
    other = create_engine("sqlite:///:memory:")
    routed_table = Table("routed", MetaData(), Column("id", Integer, primary_key=True))
    try:
        with Session(bind=storage.engine, binds={routed_table: other}) as session:
            with session.begin():
                with pytest.raises(ValueError, match="Multi-bind"):
                    scheduler.enqueue(message(), session=session)
    finally:
        other.dispose()
    assert storage.claim() == []
