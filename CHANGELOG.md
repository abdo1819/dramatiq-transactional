# Changelog

## 0.1.0a2 — prepared alpha

- Explicit transactional scheduling using caller-owned SQLAlchemy Connections and Sessions.
- SQL Server outbox with fenced batch claims, database-clock leases, renewal and set-based settlement; native Dramatiq Redis delivery.
- Opt-in bounded concurrent publication, private relay connection reuse and short-batch coalescing.
- Savepoint-protected enqueue_many with message-count and byte limits.
- Explicit local post-commit wake hints and configurable idle backoff.
- Owned ODBC timeout restoration and SQLite reference transaction fix.
- Real process/network/restart fault validation, matched optimization measurements and reproducible raw observations in the repository.

This release provides publication guarantees only. It does not provide SQL-authoritative execution recovery, exactly-once effects, PostgreSQL/RabbitMQ adapters, async SQLAlchemy or a COE cutover. SQL Server and local single-node Redis were exercised; Azure SQL and HA remain unverified. Keep idempotent actor effects and existing application execution safeguards.

## 0.1.0a1 — local prototype, not published

Initial explicit SQL outbox API, bounded relay, native Redis adapter, schema provisioning and CLI.
