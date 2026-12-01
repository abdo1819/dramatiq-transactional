# Publication-only protocol

This alpha implements the first useful part of the transactional-delivery RFC reviewed in the sibling `dramatiq-mssql` repository. It is a separate library with no dependency on COE or `dramatiq-mssql`. The broader source review and full future benchmark plan remain research artifacts there.

## Transaction boundary

Producer state: no intent -> INSERT pending -> caller commit makes it visible, or caller rollback removes it. Session savepoints follow normal database semantics. The intent carries the native encoded message and stable logical ID. Scheduling neither invokes native enqueue nor emits native broker hooks. The relay invokes those hooks during actual publication, potentially more than once.

Exactly one caller-owned synchronous SQLAlchemy Connection/Session is required and it must use the storage engine. This restrictive engine identity rule is intentional for the prototype: it avoids silently writing an intent through a connection aimed at another database. Relaxing it safely needs an explicit database/namespace binding contract. There is no cross-database atomicity or automatic caller transaction retry.

## Relay state machine

| Current state | Event | Result |
| --- | --- | --- |
| pending, due | Atomic claim transaction commits | leased, fresh token and expiry, attempts incremented |
| leased, expired | Another relay claims | leased with a new token and expiry |
| leased, current unexpired token | Native publication returns | published, after settlement commits |
| leased, current unexpired token | Publication outcome unknown | pending with delayed retry, after settlement commits |
| leased, current unexpired token | Invalid envelope/definitive rejection | dead, after settlement commits |
| leased with stale/expired token | Renewal or settlement | No change |
| published | Retention cleanup | Deleted; no execution-state guarantee |

The relay holds no SQL transaction while invoking native Redis publication. Claims and settlements normally require two owned commits per batch; heartbeat renewals, initialization and administrative scans are additional work. SQL Server renewal and settlement use one JSON-set operation each. This is not a claim of native Redis throughput or zero SQL writes per task.

Ambiguity between Redis acceptance and SQL settlement is unavoidable here. Crash recovery may republish the same logical ID; native Redis assigns a new private delivery identity. Fencing protects SQL state, not arbitrary external side effects. A lost publication response is treated as unknown, never as proof that Redis rejected the message.

Each Relay instance runs one loop and holds at most one bounded claimed batch, with sequential native publication by default and optional bounded concurrent calls. Multiple relay processes coordinate through SQL claims. READPAST may return short or empty batches under contention; discovery retries through polling. There is no global FIFO or guaranteed fairness between tenants in this version.

Shutdown stops claiming/sending additional messages after the stop flag is observed. Known outcomes settle; unattempted and uncertain claims remain recoverable by expiry. An outstanding native call cannot be forcibly interrupted by this library. Timeouts and a supervisor are part of deployment.

## Why execution state is absent

Published means transport acceptance under the declared Redis profile. It does not mean actor completion. Native Dramatiq owns retries, delays after execution failure, acknowledgment and dead letters. The library never queries SQL from a native worker. Losing accepted Redis data is outside this mode's recovery guarantee, even though SQL retains publication history.

A later execution ledger would require a proven durable-before-ack mechanism and one authoritative retry policy. Ordinary Dramatiq after-hooks swallow exceptions, so an `after_process_message` SQL writer is insufficient. Retrying external effects still requires application idempotency. Do not retrofit execution semantics by scanning old published rows and replaying them indiscriminately.

## Migration and adoption

The version table records schema format 1. Initialization creates a fresh schema explicitly under a SQL Server application lock and refuses partial/unversioned schemas. There is no in-place migration from COE's TaskLog/outbox or another package's queue. Runtime actors/producers do not create tables.

COE must retain its generation ownership, execution recovery and chat replay policies. This prototype does not replace its current publication path or introduce a second publishing owner. Pilot only publication-only workloads or build a tested compatibility adapter before any COE cutover.

## Next gates

1. Extend the [completed local live fault tests](validation/LIVE_REPORT.md) to HA/failover and broader transaction boundaries. Producer/relay SIGKILL, SIGTERM, TCP loss and SQL/Redis restarts now have direct evidence.
2. Improve paced throughput and choose an explicit latency SLO. The live comparison now includes latency/backlog, SQL operations, physical log writes and a concurrent business probe; one relay did not sustain the tested 100/s load.
3. Harden schema evolution, inspect/replay tooling, payload configuration consistency, metrics, backlog admission policy and relay fairness.
4. Validate actual Azure SQL Database and supported Python/Dramatiq versions, then add PostgreSQL and confirmed RabbitMQ adapters.
5. Add async SQLAlchemy only with an awaited API and cancellation tests. Investigate scoped send capture and tracked execution separately.

These gates determine release readiness. The existence of a wheel does not imply the library is ready for production or PyPI publication.

## Alpha 2 optimization boundary

Bounded native publication, savepoint-protected producer batches, optional private connection reuse and explicit wake hints now have measured evidence in validation/OPTIMIZATION_REPORT.md. These optimize Mode B without adding SQL worker ownership or changing COE. The low-SQL profile trades a small batching delay for fewer transactions; low-latency and bulk profiles are separate choices. Defaults remain conservative.
