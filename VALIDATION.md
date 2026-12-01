The [alpha 2 optimization campaign](validation/OPTIMIZATION_REPORT.md) adds new APIs, matched before/after measurements, optimized fault recovery and expanded tests. Historical manifests below identify their recorded source commits and are not expected to match newer runtime files.

# Alpha validation record

Date: 2026-12-01. This section records the initial alpha correctness suite. A subsequent [live failure/performance campaign](validation/LIVE_REPORT.md) adds direct process/network/restart tests and measured performance. The library remains an unpublished alpha, not production certified.

## Environment

The [environment snapshot](validation/environment.json) records Python 3.13.2, Dramatiq 2.0.0, SQLAlchemy 2.0.45, pyodbc 5.3.0, redis-py 6.4.0 and pytest 9.0.2. SQL Server 2022 Developer Edition reported version 16.0.4250.1. Redis 7.4.5 reported AOF enabled, `appendfsync always` and `noeviction`.

Services ran in dedicated containers using [pinned images](validation/compose.yml), on separate ports and volumes from COE. Every test used new SQL tables and a unique Redis namespace. The harness created two disposable databases: one with RCSI OFF and one with RCSI ON. No COE database, Redis namespace, worker or application source was changed.

## Observed results

| Run | Result | Artifact |
| --- | --- | --- |
| SQL Server RCSI OFF + AOF Redis + SQLite reference | 52 passed, 1 skipped | [JUnit](validation/results-rcsi-off.xml) |
| SQL Server RCSI ON + AOF Redis + SQLite reference | 52 passed, 1 skipped | [JUnit](validation/results-rcsi-on.xml) |
| Ruff lint and formatting | Passed | Reproduce with commands below |
| Source distribution and wheel build | Passed using installed setuptools build backend | Local `dist/` artifacts |
| Import and CLI from built wheel | Passed | CLI help invoked directly from wheel |

These are repeated runs of the same cases, not 104 unique tests. The intentional skip is SQLite subsecond lease-renewal timing: its second-resolution reference clock is not used as an oracle for SQL Server leases. The corresponding SQL Server test passed in both isolation configurations.

The [source manifest](validation/manifest.json) hashes the tested implementation, tests, validation scripts and evidence. Hosted CI and other Python versions have not run. A reference CI workflow is provided, but its presence is not evidence of a successful hosted run.

## Exercised guarantees

- Business-row mutation and intent INSERT commit together; rollback removes both.
- Session savepoint release and rollback preserve the correct intent scope.
- A Session borrowing an existing Connection does not take ownership of the outer transaction.
- Autocommit, inactive transactions, mismatched engines and mixed default/table Session binds are rejected.
- Scheduling does not flush pending ORM objects, commit or close the caller connection.
- Duplicate message IDs cause an insertion error and require caller rollback; no implicit deduplication is claimed.
- Initial delays stay in SQL; serialized message timestamps and options survive publication storage.
- Explicit schema initialization is idempotent; incompatible versions are rejected. Empty downgrade/re-upgrade succeeds; retained intents block downgrade.
- Four concurrent claimants get disjoint ownership; short batches caused by READPAST contention converge on later scans.
- Expired/stale ownership cannot renew or settle a newer claim. A slow publication retains ownership through batch heartbeat renewal.
- A simulated failure after acceptance but before settlement leaves a leased row; recovery republishes the stable logical ID. Duplicate publication is expected.
- Partial outcomes distinguish accepted, unknown/retryable, definitive rejection and malformed envelopes, storing bounded error codes.
- Unsent work remains recoverable after shutdown; renewal failure stops additional publication where observable.
- A ten-message batch uses two SQL commits: one claim and one settlement, excluding producer work and heartbeat operations.
- Native Redis workers execute a committed task, exclude rolled-back work and perform no library SQL operations. The test rejects SQL use during native execution.
- Destroying the test's Redis namespace after publication does not cause B to republish. This deliberately demonstrates the limit of publication-only recovery.
- Retention cleanup removes old published rows while leaving publication poison for inspection.

## Not established

The initial suite above used simulated interrupted settlement and namespace deletion. The subsequent live campaign adds actual producer/relay SIGKILL, SIGTERM, one-way Redis response loss, TCP interruption, persistent service restarts, a 60,000-task offered-load run and a COE reference. See its separate report and source/evidence manifest; these are not retroactively counted as initial-suite tests.

Host power loss, HA failover, Azure SQL deployment, cross-host performance and worker process death during an actor remain unverified. Initial two-commits-per-batch evidence is not a promised fixed per-task cost; the follow-up measures batch utilization and database interference. Its richer COE lifecycle reference is explicitly separated from native transport measurements.

PostgreSQL, RabbitMQ, async SQLAlchemy, execution recovery, transparent actor capture, middleware/version matrices and production migration tooling remain future gates. SQL Server validation does not prove Azure SQL behavior. The private SQLAlchemy 2.0 Session-bind guard is deliberately fail-closed and needs compatibility validation before widening the dependency range.

## Reproduce

Use an isolated virtual environment and install `.[mssql,redis,test]` with ODBC Driver 18 installed. Do not point failure/cleanup tests at shared services.

```bash
ruff check .
ruff format --check .
docker compose -p dramatiq-transactional-validation -f validation/compose.yml up -d
python validation/run.py --junitxml=validation/results-rcsi-off.xml
python validation/run.py --rcsi --junitxml=validation/results-rcsi-on.xml
python validation/describe_services.py
docker compose -p dramatiq-transactional-validation -f validation/compose.yml down -v
python -m build
python -m twine check dist/*
```

`python -m build`/Twine are the documented release checks and reference CI commands. Locally the installed setuptools backend was invoked directly because build/Twine were not installed in the shared COE environment; wheel metadata/import were checked without altering that environment. This new prototype has not been published to PyPI.
