"""Caller-owned inserts and SQL Server batch publication operations.

SQLite is a local reference for transaction/API tests, not a supported production transport.
"""

from contextlib import contextmanager
from datetime import timedelta
import json
import os
import re
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
    Unicode,
    UniqueConstraint,
    and_,
    delete,
    func,
    insert,
    inspect,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.mssql import DATETIME2, VARBINARY
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from .types import Claim, IntentReceipt, SchemaError, StorageError

VERSION = 1
MAX_DELAY_MS = 2_147_483_647


def integer(value, name, low, high):
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"{name} must be an integer between {low} and {high}")
    return value


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,47}", value):
        raise ValueError("Identifiers must have 1-48 ASCII letters, digits or underscores")
    return value


class SQLAlchemyStorage:
    def __init__(
        self,
        engine,
        *,
        table="dramatiq_outbox",
        schema=None,
        namespace="default",
        max_payload_bytes=1_048_576,
        query_timeout=10,
    ):
        if engine.dialect.name not in {"mssql", "sqlite"}:
            raise ValueError("This prototype supports MSSQL; SQLite is for reference tests only")
        identifier(table)
        if schema is not None:
            identifier(schema)
        if not isinstance(namespace, str) or not 1 <= len(namespace) <= 100:
            raise ValueError("namespace must contain 1-100 characters")
        self.engine, self.namespace = engine, namespace
        self.max_payload_bytes = integer(max_payload_bytes, "max_payload_bytes", 1, 16_777_216)
        self.query_timeout = integer(query_timeout, "query_timeout", 1, 120)
        self._pid = os.getpid()
        self.mssql = engine.dialect.name == "mssql"
        schema = (schema or "dbo") if self.mssql else schema
        md = MetaData(schema=schema)
        label = Unicode(128).with_variant(Unicode(128, collation="Latin1_General_100_BIN2"), "mssql")
        timestamp = DateTime().with_variant(DATETIME2(), "mssql")
        now = text("SYSUTCDATETIME()") if self.mssql else func.current_timestamp()
        self.rows = Table(
            table,
            md,
            Column("position", BigInteger().with_variant(Integer, "sqlite"), primary_key=True),
            Column("namespace", label, nullable=False),
            Column("intent_id", label, nullable=False),
            Column("queue_name", label, nullable=False),
            Column("payload", LargeBinary().with_variant(VARBINARY(None), "mssql"), nullable=False),
            Column("status", String(16), nullable=False, server_default="pending"),
            Column("available_at", timestamp, nullable=False, server_default=now),
            Column("created_at", timestamp, nullable=False, server_default=now),
            Column("token", String(36)),
            Column("lease_until", timestamp),
            Column("attempts", Integer, nullable=False, server_default="0"),
            Column("published_at", timestamp),
            Column("failed_at", timestamp),
            Column("last_error", String(64)),
            UniqueConstraint("namespace", "intent_id", name=f"{table}_intent_uq"),
            CheckConstraint("status IN ('pending','leased','published','dead')", name=f"{table}_state_ck"),
        )
        Index(f"{table}_ready_ix", self.rows.c.namespace, self.rows.c.status, self.rows.c.available_at)
        Index(f"{table}_lease_ix", self.rows.c.namespace, self.rows.c.status, self.rows.c.lease_until)
        self.versions = Table(
            f"{table}_version", md, Column("version", Integer, primary_key=True, autoincrement=False)
        )
        self.metadata = md
        quote = engine.dialect.identifier_preparer.quote
        self.sql_table = ".".join(quote(x) for x in (schema, table) if x)

    @contextmanager
    def transaction(self):
        if os.getpid() != self._pid:
            self.engine.dispose(close=False)
            self._pid = os.getpid()
        try:
            with self.engine.connect() as conn:
                if self.mssql:
                    conn = conn.execution_options(isolation_level="READ COMMITTED")
                    conn.connection.driver_connection.timeout = self.query_timeout
                with conn.begin():
                    yield conn
        except DBAPIError:
            raise StorageError("Database operation failed; transaction outcome may be unknown") from None

    def initialize(self):
        """Explicit migration 0 -> 1. Never called by a producer or relay."""
        with self.transaction() as conn:
            if self.mssql:
                result = conn.execute(
                    text("""DECLARE @r int;
EXEC @r=sys.sp_getapplock @Resource=:resource,@LockMode='Exclusive',
 @LockOwner='Transaction',@LockTimeout=10000; SELECT @r;"""),
                    {"resource": f"dramatiq-transactional:{self.sql_table}"},
                ).scalar_one()
                if result < 0:
                    raise SchemaError("Could not obtain schema migration lock")
            inspector = inspect(conn)
            exists = inspector.has_table(self.rows.name, schema=self.rows.schema)
            versioned = inspector.has_table(self.versions.name, schema=self.versions.schema)
            if exists != versioned:
                raise SchemaError("Unversioned or incomplete schema; refusing to stamp it")
            if exists:
                self._check_schema(conn)
                return
            self.metadata.create_all(conn)
            conn.execute(insert(self.versions).values(version=VERSION))

    def _check_schema(self, conn):
        if list(conn.execute(select(self.versions.c.version)).scalars()) != [VERSION]:
            raise SchemaError("Incompatible outbox schema version")

    def check_schema(self):
        with self.transaction() as conn:
            inspector = inspect(conn)
            if not all(inspector.has_table(t.name, schema=t.schema) for t in (self.rows, self.versions)):
                raise SchemaError("Run explicit outbox initialization before use")
            self._check_schema(conn)

    def drop_empty_schema(self):
        """Explicit development downgrade 1 -> 0, only with no retained intents."""
        with self.transaction() as conn:
            self._check_schema(conn)
            if conn.execute(select(self.rows.c.position).limit(1)).first():
                raise SchemaError("Cannot downgrade an outbox containing intents")
            self.metadata.drop_all(conn)

    def _caller_connection(self, connection, session):
        if (connection is None) == (session is None):
            raise ValueError("Supply exactly one active connection or session")
        if session is not None:
            if not isinstance(session, Session) or not session.in_transaction():
                raise ValueError("An active synchronous Session transaction is required")
            # SQLAlchemy 2.0 has no public per-Session bind enumeration. Fail closed if
            # this compatibility guard changes; mixed default/mapper binds are unsafe.
            bindings = getattr(session, "_Session__binds", None)
            if bindings is None or bindings:
                raise ValueError("Multi-bind or unsupported Session requires explicit connection=")
            bind = session.get_bind()
            if bind is not self.engine and not (isinstance(bind, Connection) and bind.engine is self.engine):
                raise ValueError("Session must use the storage engine")
            connection = session.connection()
        if (
            not isinstance(connection, Connection)
            or connection.closed
            or connection.invalidated
            or not connection.in_transaction()
        ):
            raise ValueError("An active SQLAlchemy Connection transaction is required")
        if connection.engine is not self.engine:
            raise ValueError("Caller connection must use the storage engine")
        if connection.get_execution_options().get("isolation_level") == "AUTOCOMMIT":
            raise ValueError("Autocommit cannot provide transactional publication")
        if getattr(connection.connection.driver_connection, "autocommit", False) is True:
            raise ValueError("Driver autocommit cannot provide transactional publication")
        return connection

    def _now(self, conn):
        return conn.execute(select(func.current_timestamp())).scalar_one()

    def enqueue(self, message, *, connection=None, session=None, delay=0):
        integer(delay, "delay", 0, MAX_DELAY_MS)
        if not isinstance(message.message_id, str) or not 1 <= len(message.message_id) <= 128:
            raise ValueError("message_id must contain 1-128 characters")
        if not isinstance(message.queue_name, str) or not 1 <= len(message.queue_name) <= 128:
            raise ValueError("queue_name must contain 1-128 characters")
        payload = message.encode()
        if len(payload) > self.max_payload_bytes:
            raise ValueError("Encoded message exceeds max_payload_bytes")
        conn = self._caller_connection(connection, session)
        values = dict(
            namespace=self.namespace,
            intent_id=message.message_id,
            queue_name=message.queue_name,
            payload=payload,
        )
        if self.mssql:
            values["available_at"] = func.dateadd(text("millisecond"), delay, func.sysutcdatetime())
        elif delay:
            values["available_at"] = self._now(conn) + timedelta(milliseconds=delay)
        # No transaction ownership or implicit Session flush; no external enqueue hooks.
        conn.execute(insert(self.rows).values(**values))
        return IntentReceipt(self.namespace, message.message_id)

    def claim(self, *, limit=64, lease_ms=60_000):
        integer(limit, "limit", 1, 256)
        integer(lease_ms, "lease_ms", 100, MAX_DELAY_MS)
        with self.transaction() as conn:
            if self.mssql:
                rows = conn.execute(
                    text(f""";WITH batch AS (
 SELECT TOP (:limit) * FROM {self.sql_table} WITH (UPDLOCK,READPAST,READCOMMITTEDLOCK)
 WHERE namespace=:ns AND ((status='pending' AND available_at<=SYSUTCDATETIME())
 OR (status='leased' AND lease_until<=SYSUTCDATETIME())) ORDER BY available_at,position
)
UPDATE batch SET status='leased', token=CONVERT(varchar(36),NEWID()),
 lease_until=DATEADD(millisecond,:lease_ms,SYSUTCDATETIME()), attempts=attempts+1
OUTPUT inserted.intent_id,inserted.token,inserted.payload,inserted.attempts;"""),
                    dict(limit=limit, lease_ms=lease_ms, ns=self.namespace),
                ).all()
            else:
                now = self._now(conn)
                eligible = and_(
                    self.rows.c.namespace == self.namespace,
                    or_(
                        and_(self.rows.c.status == "pending", self.rows.c.available_at <= now),
                        and_(self.rows.c.status == "leased", self.rows.c.lease_until <= now),
                    ),
                )
                ids = (
                    select(self.rows.c.position)
                    .where(eligible)
                    .order_by(self.rows.c.available_at, self.rows.c.position)
                    .limit(limit)
                )
                rows = conn.execute(
                    update(self.rows)
                    .where(self.rows.c.position.in_(ids))
                    .values(
                        status="leased",
                        token=str(uuid4()),
                        lease_until=now + timedelta(milliseconds=lease_ms),
                        attempts=self.rows.c.attempts + 1,
                    )
                    .returning(
                        self.rows.c.intent_id, self.rows.c.token, self.rows.c.payload, self.rows.c.attempts
                    )
                ).all()
            return [Claim(row[0], row[1], bytes(row[2]), row[3]) for row in rows]

    def _owned(self, claim, now):
        return and_(
            self.rows.c.namespace == self.namespace,
            self.rows.c.intent_id == claim.intent_id,
            self.rows.c.token == claim.token,
            self.rows.c.status == "leased",
            self.rows.c.lease_until > now,
        )

    def renew(self, claims, *, lease_ms):
        if not claims:
            return 0
        integer(lease_ms, "lease_ms", 100, MAX_DELAY_MS)
        if len(claims) > 256:
            raise ValueError("Renewal batch cannot exceed 256")
        with self.transaction() as conn:
            if self.mssql:
                data = json.dumps([dict(intent_id=c.intent_id, token=c.token) for c in claims])
                return len(
                    conn.execute(
                        text(f"""UPDATE target
SET lease_until=DATEADD(millisecond,:lease_ms,SYSUTCDATETIME())
OUTPUT inserted.intent_id FROM {self.sql_table} target
JOIN OPENJSON(:claims) WITH (intent_id nvarchar(128),token varchar(36)) source
 ON target.intent_id=source.intent_id COLLATE Latin1_General_100_BIN2 AND target.token=source.token
WHERE target.namespace=:ns AND target.status='leased' AND target.lease_until>SYSUTCDATETIME();"""),
                        dict(claims=data, lease_ms=lease_ms, ns=self.namespace),
                    ).all()
                )
            now = self._now(conn)
            result = conn.execute(
                update(self.rows)
                .where(or_(*(self._owned(c, now) for c in claims)))
                .values(lease_until=now + timedelta(milliseconds=lease_ms))
            )
            return result.rowcount

    def settle(self, outcomes):
        if not outcomes:
            return 0
        if len(outcomes) > 256 or len({o.claim.intent_id for o in outcomes}) != len(outcomes):
            raise ValueError("Settlement requires at most 256 distinct intents")
        for outcome in outcomes:
            if outcome.status not in {"published", "pending", "dead"}:
                raise ValueError("Invalid publication outcome")
            integer(outcome.delay_ms, "delay_ms", 0, MAX_DELAY_MS)
            if outcome.reason not in {None, "transport_unknown", "transport_rejected", "invalid_envelope"}:
                raise ValueError("Use a sanitized publication error code")
        with self.transaction() as conn:
            if self.mssql:
                data = json.dumps(
                    [
                        dict(
                            intent_id=o.claim.intent_id,
                            token=o.claim.token,
                            status=o.status,
                            delay_ms=o.delay_ms,
                            reason=o.reason,
                        )
                        for o in outcomes
                    ]
                )
                return len(
                    conn.execute(
                        text(f"""UPDATE target SET status=source.status,
 available_at=CASE WHEN source.status='pending' THEN DATEADD(millisecond,source.delay_ms,SYSUTCDATETIME()) ELSE target.available_at END,
 published_at=CASE WHEN source.status='published' THEN SYSUTCDATETIME() ELSE NULL END,
 failed_at=CASE WHEN source.status='dead' THEN SYSUTCDATETIME() ELSE NULL END,
 last_error=source.reason, token=NULL,lease_until=NULL
OUTPUT inserted.intent_id FROM {self.sql_table} target
JOIN OPENJSON(:outcomes) WITH (intent_id nvarchar(128),token varchar(36),status varchar(16),delay_ms int,reason varchar(64)) source
 ON target.intent_id=source.intent_id COLLATE Latin1_General_100_BIN2 AND target.token=source.token
WHERE target.namespace=:ns AND target.status='leased' AND target.lease_until>SYSUTCDATETIME();"""),
                        dict(outcomes=data, ns=self.namespace),
                    ).all()
                )
            now = self._now(conn)
            count = 0
            for o in outcomes:
                count += conn.execute(
                    update(self.rows)
                    .where(self._owned(o.claim, now))
                    .values(
                        status=o.status,
                        token=None,
                        lease_until=None,
                        last_error=o.reason,
                        available_at=now + timedelta(milliseconds=o.delay_ms),
                        published_at=now if o.status == "published" else None,
                        failed_at=now if o.status == "dead" else None,
                    )
                ).rowcount
            return count

    def snapshot(self):
        with self.transaction() as conn:
            counts = dict(
                conn.execute(
                    select(self.rows.c.status, func.count())
                    .where(self.rows.c.namespace == self.namespace)
                    .group_by(self.rows.c.status)
                ).all()
            )
            oldest = conn.execute(
                select(func.min(self.rows.c.created_at)).where(
                    self.rows.c.namespace == self.namespace, self.rows.c.status.in_(["pending", "leased"])
                )
            ).scalar()
            return {"counts": counts, "oldest_unpublished_at": oldest}

    def cleanup(self, *, retention_seconds=604800, limit=256):
        integer(retention_seconds, "retention_seconds", 1, MAX_DELAY_MS // 1000)
        integer(limit, "limit", 1, 256)
        with self.transaction() as conn:
            if self.mssql:
                result = conn.execute(
                    text(f"""DELETE TOP (:limit) FROM {self.sql_table}
WHERE namespace=:ns AND status='published'
AND published_at<DATEADD(second,-:retention,SYSUTCDATETIME());"""),
                    dict(limit=limit, ns=self.namespace, retention=retention_seconds),
                )
            else:
                cutoff = self._now(conn) - timedelta(seconds=retention_seconds)
                ids = (
                    select(self.rows.c.position)
                    .where(
                        self.rows.c.namespace == self.namespace,
                        self.rows.c.status == "published",
                        self.rows.c.published_at < cutoff,
                    )
                    .limit(limit)
                )
                result = conn.execute(delete(self.rows).where(self.rows.c.position.in_(ids)))
            return result.rowcount
