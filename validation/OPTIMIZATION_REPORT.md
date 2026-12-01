# Optimization results

This campaign compares the frozen `ef8c735` sequential implementation with opt-in concurrency, connection reuse and producer batching. All profiles use SQL delayed durability disabled, RCSI ON, Redis AOF appendfsync always, the same 256-byte task argument, 16 native worker threads and a concurrent 20/s SQL business probe. The shared WSL host is not a controlled benchmark appliance.

## Matched burst trials

Three randomized trials per configuration, 1,024 jobs each. Tables show medians of throughput and per-trial quantiles. These are burst observations, not maximum sustainable capacity.

| Configuration | Jobs/s | P95 pickup ms | SQL statements/task | SQL commits/task |
| --- | ---: | ---: | ---: | ---: |
| sequential | 279.9 | 833.18 | 2.040 | 1.039 |
| parallel4 | 326.7 | 132.16 | 2.101 | 1.100 |
| reuse | 313.5 | 93.97 | 2.151 | 1.150 |
| coalesce | 341.1 | 199.55 | 2.063 | 1.062 |
| producer_batch64 | 612.1 | 1493.15 | 0.098 | 0.050 |
| no_pre_ping | 363.6 | 124.14 | 2.087 | 1.086 |

`parallel4` only changes bounded native publication concurrency. `reuse` additionally reserves a private SQL connection for the relay thread. `coalesce` additionally waits 20 ms after a short successful batch before claiming again; full batches drain immediately. `producer_batch64` schedules 64 intents and business rows per caller transaction using one savepoint-protected intent INSERT. It changes transaction grouping and arrival shape, so it is a bulk-workload option rather than a transparent optimization for independent requests. Its faster admission can increase burst queueing latency. `no_pre_ping` disables SQL pool pre-ping as an experiment, not a new library default.

## Connections and hidden round trips

| Burst configuration | DBAPI ping calls | DBAPI isolation SET calls |
| --- | ---: | ---: |
| sequential | 1066 | 82 |
| parallel4 | 1128 | 206 |
| reuse | 1026 | 2 |
| coalesce | 1026 | 2 |
| producer_batch64 | 18 | 2 |
| no_pre_ping | 0 | 178 |

DBAPI tracing includes ping, isolation setup, commit and rollback calls normally hidden from SQLAlchemy statement events. Only categories and timings are stored, never SQL parameters or connection strings. Cumulative durations overlap across threads and must not be read as CPU percentages. Relay statistics also include the 100-message warmup; DBAPI metrics are reset before measured work.

Engine pooling already reuses physical connections. The new scope reduces checkout/reset/setup traffic by retaining one connection privately in the relay thread, while committing each operation separately. It reserves a pool slot and does not share a Connection or Session with producer/publisher/heartbeat threads. Heartbeats borrow their own connection. Query timeout settings are restored before return to the shared pool. Connection reuse is opt-in; measured throughput gains are not uniform.

SQLAlchemy documents that individual Connections are not thread safe and explains the cost and disconnect protection of pre-ping. redis-py permits sharing pooled clients, but not Pipeline or PubSub objects across threads. See [SQLAlchemy connections](https://docs.sqlalchemy.org/en/20/core/connections.html), [pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html) and [redis-py threading](https://redis.readthedocs.io/en/stable/advanced_features.html#a-note-about-threading).

## Paced workload

Two 30-second repetitions at requested 100/s, four bounded producer threads. Each job retains an independent business transaction in these profiles.

| Configuration | Completed/s | P95 pickup ms | Commits/task |
| --- | ---: | ---: | ---: |
| sequential | 99.98 | 55.47 | 2.447 |
| parallel4 | 99.93 | 41.77 | 2.534 |
| coalesce | 99.91 | 73.69 | 1.586 |

The optimized single-relay `coalesce` run offered 60,000 tasks at 100/s. Observed admission was 100.00/s and completion including drain was 99.99/s over 600.07s. P95/P99 pickup: 112.60/139.12 ms. Peak sampled committed unfinished work: 11. No tasks were lost or duplicated in the measured normal workloads.

The earlier historical campaign had a much slower single-relay result, but even the frozen implementation performed differently on this campaign’s host. Do not attribute the entire historical difference to these changes. Use the matched trials above; one sustained point does not establish universal capacity or production readiness.

## Idle SQL load and hint latency

| Profile | Claims/s | All measured driver calls/s | Process CPU % of one core | Post-commit discovery ms |
| --- | ---: | ---: | ---: | --- |
| baseline | 1.000 | 6.000 | 0.118 | 603.3–603.3 |
| reuse | 1.000 | 2.000 | 0.129 | 638.8–638.8 |
| slow | 0.100 | 0.200 | 0.067 | 2192.7–2192.7 |
| hinted | 0.100 | 0.200 | 0.090 | 33.0–110.7 |

Idle counts are measured over 30 seconds after backoff warmup, without a business probe. Discovery latency uses a recording transport to isolate SQL pickup, not a Redis worker. `baseline` uses the old one-second maximum; `reuse` keeps that maximum with private reuse; `slow` and `hinted` use ten seconds and reuse. Only `hinted` calls wake() after commit. Hints are same-process and best effort; missed hints, other processes and delayed tasks still rely on the polling cap. Fewer SQL polls do not mean zero idle activity or an eliminated latency trade-off.

## Correctness and operational limits

The optimized fault pass exercised 11 scenarios and 4,609 committed tasks. Lost: 0; duplicate executions under intentional ambiguity: 17. Concurrent calls increase the number of accepted but unsettled messages that may replay; this does not provide exactly-once effects.

Concurrency remains opt-in (default one). Custom transports and enqueue hooks must be thread safe. Work submission and claimed bytes remain bounded. The heartbeat covers all claimed work until settlement; stale-token guards and database-clock leases remain. Native calls finish before executor shutdown. SQL failures exit for supervisor recovery, with no retry of caller-owned transactions. No SQL transaction is held during native publication. A repeated Redis-interruption diagnostic also observed one SQL communication failure (08S01) during termination; the relay exited and its claims recovered through replacement. The sanitized diagnostic is retained rather than treating every exit as graceful. No root cause beyond that SQLSTATE is asserted.

Producer batches prevalidate at most 256 messages and the encoded byte budget, then use a Connection savepoint. Session.begin_nested is deliberately avoided because it flushes ORM state. A failed batch does not commit or roll back the caller transaction; SQL Server can still invalidate the outer transaction, in which case the caller must roll it back. OPENJSON uses max-width intermediate string fields to avoid silent truncation before table constraints apply. Hex encoding increases wire/memory use; large payloads need separate measurement. [Microsoft OPENJSON documentation](https://learn.microsoft.com/en-us/sql/t-sql/functions/openjson-transact-sql?view=sql-server-ver16).

Not adopted: one SQL Connection shared between threads; disabling transaction cleanup or durability; an automatic after-commit send; a Redis pipeline that bypasses native Dramatiq hooks/IDs; new indexes without a measured query-plan need; and a combined settle/claim protocol before evidence warrants its additional failure-state complexity. A native upstream bulk-publication API remains a possible future extension.

Keep COE’s execution ownership and generation checks. This work optimizes publication-only Mode B and does not migrate COE, implement tracked execution, validate Azure SQL/HA/power-loss behavior, or publish a release.

## Reproduce and inspect

See [OPTIMIZATION_README.md](OPTIMIZATION_README.md) for commands and configuration, [summary](optimization-results/summary.json), [manifest](optimization-results/manifest.json), [faults](optimization-results/faults.json), and compressed per-trial reports in optimization-results. Unit/integration reports cover both RCSI settings. Historical manifests remain snapshots of their recorded commits rather than checksums of the evolving working tree.
