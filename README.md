# dramatiq-transactional

An **alpha library** for transactional task publication through native Dramatiq Redis. SQL Server stores task intentions in the same transaction as business data; a bounded relay publishes committed intentions. Native Dramatiq workers handle execution and retries.

This implements publication-only Mode B from the architecture investigation. It does not implement recoverable execution, exactly-once effects, PostgreSQL, RabbitMQ, async SQLAlchemy, or transparent actor `.send()` capture. The existing `dramatiq-mssql` direct SQL broker remains a separate package.

## Optimization follow-up

[Alpha 2 optimization results](https://github.com/abdo1819/dramatiq-transactional/blob/main/validation/OPTIMIZATION_REPORT.md) compare matched concurrency, connection reuse and bulk-insert candidates. The opt-in SQL-efficient profile completed 60,000 tasks at 100/s in ten minutes without accumulating backlog, with P95/P99 pickup around 113/139 ms. The earlier baseline also varied with host conditions; use the matched comparisons rather than attributing the entire historical difference to code.

Idle scanning can be reduced from about one query/s to one per ten seconds with explicit same-process commit hints for responsive pickup. Missed hints retain the polling latency trade-off. Defaults and COE runtime remain unchanged; this package is still an alpha.

## Historical live validation follow-up

The [live validation report](https://github.com/abdo1819/dramatiq-transactional/blob/main/validation/LIVE_REPORT.md) records real producer/relay process death, TCP interruptions, SQL/Redis restarts, a multi-process relay workload, and comparisons against AOF Redis and COE's richer lifecycle. Raw observations, SQL/CPU/log counters, backlog and reproduction scripts are retained.

All 60,000 tasks completed in the long test, but **one relay did not sustain 100 jobs/s**: it accumulated roughly a two-minute pickup tail. A short three-relay comparison improved latency at additional SQL cost. These findings are reasons to keep the package an alpha and profile bounded publication concurrency before deployment. COE's existing execution safeguards remain necessary.

## Install locally

Python 3.10+ is targeted; validation currently covers Python 3.13 with Dramatiq 2.0.0, SQLAlchemy 2.0.45 and pyodbc 5.3.0. Other Python versions are unverified. Dramatiq and SQLAlchemy are conservatively restricted to 2.0.x pending compatibility testing.

```bash
python -m pip install -e '.[mssql,redis]'
```

Install Microsoft ODBC Driver 18 separately. SQL Server 2022 is tested. Azure SQL Database is an architectural target; it has not been deployed or validated there. SQL compatibility level 130+ is required for `OPENJSON`. SQLite is a development reference for transaction tests, not a supported production backend.

## Schedule inside your existing transaction

```python
import dramatiq
from dramatiq.brokers.redis import RedisBroker
import redis
from sqlalchemy import create_engine, text
from dramatiq_transactional import (
    RedisTransport, Relay, SQLAlchemyStorage, TransactionalScheduler,
)

engine = create_engine(database_url, pool_pre_ping=True, hide_parameters=True)
native = RedisBroker(client=redis.Redis.from_url(
    redis_url, socket_timeout=5, socket_connect_timeout=5,
))
dramatiq.set_broker(native)  # Configure before actor declarations.
storage = SQLAlchemyStorage(engine)
scheduler = TransactionalScheduler(storage)

@dramatiq.actor(max_retries=3)
def analyze_document(document_id):
    ...

storage.check_schema()  # Startup check; provision separately first.
with engine.begin() as connection:
    connection.execute(
        text("UPDATE documents SET status=:status WHERE id=:id"),
        {"status": "queued", "id": 42},
    )
    receipt = scheduler.send(analyze_document, 42, connection=connection)
```

A receipt identifies an inserted intent, provisional until the caller commits. Rollback removes it. There is no external publication inside this transaction. `analyze_document.send(42)` still publishes immediately through the native broker and is **not transactional**.

For SQLAlchemy Sessions:

```python
from sqlalchemy.orm import Session

with Session(engine) as session:
    with session.begin():
        session.add(document)
        session.flush()  # Caller explicitly obtains the document ID.
        scheduler.send(analyze_document, document.id, session=session)
```

The Session/Connection must use the exact engine supplied to storage in this prototype. Sessions bound to an existing Connection are supported. Multi-bind Sessions need an explicit connection, including Sessions with both default and mapper-specific binds. The guard relies on SQLAlchemy 2.0’s bind registry and fails closed if it is unavailable; custom routing Sessions should pass an explicit connection. Supply exactly one active synchronous transaction; autocommit is rejected. The library never commits, rolls back, closes, changes isolation or automatically retries the caller transaction. It does not implicitly flush a Session. Nested savepoint rollback behaves normally. After a single-enqueue INSERT error, the caller must roll back; single enqueue has no library savepoint; use the explicit batch API below for a locally atomic group.

For actor options, construct a standard `actor.message_with_options(...)` and pass it to `scheduler.enqueue(message, connection=..., delay=milliseconds)`. `send` reserves `connection`, `session` and `delay`; use the message API if the actor needs keywords with those names. Initial delays remain in SQL until due. Native execution retries and their delays stay in Redis. Message timestamps and logical IDs are preserved. Producer, relay and worker must use the same Dramatiq encoder configuration; this version does not negotiate codecs.

## Bounded publication and producer batches

The new APIs remain opt-in; the default remains one publication call at a time.

```python
relay = Relay(storage, RedisTransport(native, durability="operator-declared-aof-always"),
              publish_concurrency=4, reuse_connection=True, batch_delay=0.02)

with engine.begin() as connection:
    # Business changes belong in this same transaction.
    scheduler.enqueue_many([
        analyze_document.message(42),
        analyze_document.message(43),
    ], connection=connection)
# Optional same-process latency hint, strictly after the outer commit:
relay.wake()
```

`enqueue_many` accepts at most 256 messages and enforces `max_batch_bytes` (16 MiB by default, encoded payloads). It validates the whole input before SQL and uses a caller-owned connection savepoint. MSSQL inserts the batch through one typed OPENJSON statement, so parameter count does not grow with message count. The library does not flush a Session or commit the outer transaction. If SQL Server invalidates the entire transaction, the caller must still roll it back. Batch delay is shared by all messages in the producer batch. Separate business transactions are never silently combined.

`publish_concurrency` caps simultaneous native calls and the executor queue. Custom transports and enqueue middleware must support concurrent calls; retain the default of one otherwise. Pool threads persist across batches. `relay.run` closes them on exit; users calling `run_once` with concurrency must call `relay.close()` after stopping. Construct a new relay after forking if publisher threads have already started. Parallel publication adds no ordering or exactly-once guarantee.

`reuse_connection=True` keeps a private SQL connection in the relay's owning thread while committing each claim/settlement separately. It does not keep a SQL transaction open during publication. Heartbeats use a separate connection, and caller Sessions/Connections are never shared with publication threads. This reserves a pool slot; size the application pool for producers plus relay and heartbeat demand. Owned query timeouts are restored before return to the pool. A disconnect exits the relay for supervisor recovery; an ambiguous operation is not blindly retried.

`batch_delay=0.02` waits after a short successful batch before the next claim, allowing arrivals to accumulate. Full batches are drained immediately. This can reduce SQL churn at the price of pickup latency; it is not a universal low-latency setting.

For lower idle discovery load, increase `max_poll_interval` (for example, 10 seconds). `wake()` is a best-effort same-process hint; it is neither a distributed notification nor a durable scheduling mechanism. Missed hints and separate processes still depend on polling, so first pickup and scheduled-task lateness can approach the maximum polling interval. No after-commit hooks or savepoint callbacks are installed automatically. Shutdown observes its stop flag within approximately 100 ms while idle; in-flight native calls still require bounded client timeouts.

SQLAlchemy Engines and Redis clients provide pools. Sharing individual SQL Connections/Sessions or Redis Pipeline objects between threads is not an optimization supported by this library. Native Redis publication still runs through Dramatiq's broker implementation.

## Provision and run

Set `TRANSACTIONAL_DATABASE_URL` in the environment; never commit credentials. Use encrypted verified SQL connections in deployment. The test compose file deliberately uses disposable local credentials and certificate trust, not a production connection recipe.

```bash
dramatiq-transactional init
```

This explicitly applies schema version 1 using a deployment principal with DDL privileges. Runtime scheduling never creates tables. Producers need INSERT permission; relays need SELECT/UPDATE/DELETE on the outbox and SELECT on its version table. Startup schema inspection may also require metadata visibility. Custom schemas must already exist. Do not run production workers as the provisioning user.

Use the [example actor module](https://github.com/abdo1819/dramatiq-transactional/blob/main/examples/tasks.py) and set `REDIS_URL`:

```bash
# Run in separate processes, with this repository on PYTHONPATH.
dramatiq examples.tasks
dramatiq-transactional relay examples.tasks:make_relay
```

The factory returns a `Relay` using the same store and native broker configuration. Importing an actor module should not start an application server. In Dramatiq 2.0, timeout keywords alongside `RedisBroker(url=...)` do not configure the URL-created pool; an explicit Redis client avoids that trap. `RedisTransport` requires positive finite socket/connect timeouts.

`durability="operator-declared-aof-always"` records an operator assertion, **not configuration verification or a replicated durability guarantee**. Configure AOF `appendfsync always` and no eviction yourself. `"command-accepted"` is the explicitly weaker alternative. The adapter invokes native enqueue; it does not reimplement Redis scripts or add replication acknowledgments.

## Guarantees and failure behavior

- Committed intentions remain discoverable until transport acceptance or an explicit terminal publication failure. Progress assumes SQL/Redis recover, fair polling and sufficient capacity.
- Claims use short SQL transactions; network publication happens outside them. SQL Server uses atomic `UPDATE ... OUTPUT`, database-clock leases, fresh ownership tokens and stale-owner guards.
- A crash after Redis accepts but before SQL settlement can publish the same logical message again. Redis assigns private delivery identities; the logical ID does not deduplicate actor execution. Make effects idempotent.
- After SQL records `published`, Redis owns delivery. Losing accepted Redis data can lose the task; this mode does not reconstruct it from SQL. The retained row is publication history, not execution state.
- Native workers have no library SQL operations. Native middleware controls actor retry exhaustion and dead letters. Publication poison rows are a separate `dead` state.
- Unknown publication outcomes retry with exponential jittered backoff and no arbitrary attempt cap. Ordinary transport errors remain retryable. Custom transport adapters may raise `PermanentPublicationError` only for definitive rejections.
- Ordering is not guaranteed across relays, queues, retries or worker threads. A transaction containing two tasks creates no execution dependency.

The relay claims at most 256 items, bounded further by `max_inflight_bytes // max_payload_bytes`. The byte bound concerns encoded payloads from correctly configured producers; it is not a process RSS bound or protection against arbitrary direct SQL corruption. Use the same payload configuration across producers and relays. Batch settlement and renewal use SQL Server JSON sets, avoiding per-message commits and the 2,100-parameter limit. Publication remains one native call per message.

A heartbeat renews the claimed batch during publication. Loss of ownership stops further sends where observable; any ambiguous in-flight send can still duplicate. On SIGINT/SIGTERM the relay stops claiming, finishes the current native call and settles known outcomes. Unsent claims recover by lease expiry. Finite socket/query timeouts are required; Python cannot forcibly cancel arbitrary blocking third-party transport code. SQL connection-establishment timeouts must also be configured in the SQLAlchemy engine/driver. Database failures exit the main loop for supervisor restart. Long outages accumulate durable rows: monitor backlog and disk/log space and apply admission limits at the application boundary.

## Operations and limits

`storage.snapshot()` exposes state counts and the oldest unpublished timestamp. `relay.stats` contains claimed/accepted/unknown/rejected/settled/stale counts, lease errors and the last progress monotonic time. These are process-local diagnostics, not a production metrics exporter. Distinguish process liveness from SQL/Redis readiness and queue progress.

Inspect retained rows with restricted administrative access. Only bounded error codes are persisted by the relay; it does not store exception messages. Caller-owned SQL exceptions follow the application's engine/logging configuration; use `hide_parameters=True` and avoid logging sensitive payloads. There is no HTTP health server or administrative replay command yet.

`storage.cleanup(retention_seconds=..., limit=...)` deletes a bounded batch of old published rows. Dead rows are retained for investigation. Automatic retention scheduling is not implemented. Development downgrade uses `drop_empty_schema()` and refuses retained intents. Stop all producers/relays before downgrade; it is not a live rolling migration mechanism. This is a new version-1 schema with no upgrade path from another project's outbox.

This alpha has no deduplication-key API, tenant fairness, broker circuit breaker, HA certification, package release workflow or COE integration. Those remain explicit follow-up work. It is not production ready.

## Validate

```bash
python -m pytest tests -q  # Reference tests; service tests skip without URLs.
docker compose -p dramatiq-transactional-validation -f validation/compose.yml up -d
python validation/run.py --junitxml=validation/results-rcsi-off.xml
python validation/run.py --rcsi --junitxml=validation/results-rcsi-on.xml
docker compose -p dramatiq-transactional-validation -f validation/compose.yml down -v
```

`validation/run.py` creates only a dedicated local test database on port 22433 and uses isolated Redis on port 27379. Each test has unique tables/namespaces. It never flushes COE Redis or connects to COE SQL. For independently provisioned services, set `MSSQL_TEST_URL` and `REDIS_TEST_URL` and use `pytest --require-services`.

See [VALIDATION.md](https://github.com/abdo1819/dramatiq-transactional/blob/main/VALIDATION.md) for observed results and remaining gates, and [DESIGN.md](https://github.com/abdo1819/dramatiq-transactional/blob/main/DESIGN.md) for the implemented protocol and next steps.

Release preparation and PyPI trusted publishing are documented in [RELEASING.md](https://github.com/abdo1819/dramatiq-transactional/blob/main/RELEASING.md). Pushes never publish packages; the manual workflow defaults to verification only.
