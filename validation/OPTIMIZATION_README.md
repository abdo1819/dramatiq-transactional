# Reproduce the optimization campaign

Use the pinned direct dependencies and isolated Compose services described in LIVE_README.md. No COE runtime code is changed. This campaign keeps AOF appendfsync always, RCSI ON and SQL delayed durability disabled.

```bash
git worktree add --detach /tmp/dramatiq-before ef8c735
python -m pip install -r validation/requirements-live.txt
python -m pip install -c validation/requirements-live.txt -e '.[mssql,redis,test]'
docker compose -p dramatiq-transactional-validation -f validation/compose.yml up -d
export PYTHONPATH="$PWD"
python validation/optimization_live.py --baseline /tmp/dramatiq-before --output validation/optimization-results
python validation/optimized_faults.py --output validation/optimization-results/faults.json
```

Run these sequentially after the loaded runs:

```bash
PYTHONPATH=/tmp/dramatiq-before:$PWD python validation/optimization_idle.py --profile baseline --output validation/optimization-results/idle-baseline.json
python validation/optimization_idle.py --profile reuse --output validation/optimization-results/idle-reuse.json
python validation/optimization_idle.py --profile slow --output validation/optimization-results/idle-slow.json
python validation/optimization_idle.py --profile hinted --output validation/optimization-results/idle-hinted.json
python validation/optimization_report.py --results-dir validation/optimization-results --output validation/OPTIMIZATION_REPORT.md
python validation/run.py --junitxml=validation/optimization-results/tests-rcsi-off.xml
python validation/run.py --rcsi --junitxml=validation/optimization-results/tests-rcsi-on.xml
docker compose -p dramatiq-transactional-validation -f validation/compose.yml down -v
```

`optimization_post.py` can wait for the sustained result and then run failure/idle cases sequentially. Use explicit --baseline and --results-dir paths. It does not run the final unit suite or generate the report automatically.

The performance source has four bounded producers (at most 128 pending futures), 16 native worker threads, 256-byte actor arguments and a 20/s indexed read/update SQL probe. It runs three randomized burst repetitions per candidate, two paced repetitions per selected profile, and one ten-minute 100/s optimized run. The old package is imported from the detached source folder for sequential baseline subprocesses; optimized subprocesses import the current source. Both use identical DBAPI tracing and workload code.

Candidate profiles: sequential; four publishers; four publishers plus private connection reuse; that configuration plus a 20 ms pause after short batches; producer batches of 64; and a no-pre-ping control. The bulk producer profile groups business rows and task intentions into the same transaction. It cannot represent independent requests without changing their transaction boundaries. Do not compare its pickup latency as if all modes had the same arrival shape.

DBAPI tracing stores category/call-count/timing aggregates only. It never persists SQL parameters, connection strings or complete SQL. It sees isolation SET, ping, commit and rollback work omitted by ordinary SQLAlchemy statement events. Operation durations overlap across threads; they are not CPU percentages. Relay timing counters include warmup; the DBAPI trace is reset before the measured workload. CPU/log counters still include the concurrent probe and service background work.

Idle tests use a recording transport and isolate SQL discovery rather than Redis worker latency. Thirty seconds are measured after backoff warmup. Slow polling uses a ten-second cap; same-process wake hints are explicit calls after caller commit. Missed hints and separate processes still use polling. Idle process CPU includes the measurement process and relay thread, not just server work.

The optimized fault runner uses four bounded native calls and private SQL reuse. Its file barriers cover every concurrent call at the selected boundary. Producer kill tests use enqueue_many in an already active business transaction. Replayed tasks under ambiguous outcomes are expected; native workers still need idempotent effects. No exactly-once or execution-ledger semantics were added.

The initial new SQLite batch test exposed its legacy SAVEPOINT-without-BEGIN behavior. That reference path now starts the physical transaction before the savepoint. A shared-pool test verifies that owned ODBC timeouts are restored. Tests also cover byte/count caps, no implicit ORM flush, stale ownership, partial concurrent outcomes and shutdown bounds.

Raw per-trial samples are retained as compressed JSON. The report distinguishes this matched campaign from the historical campaign on the same shared WSL host. Host/storage conditions changed, so the entire historical throughput difference cannot be attributed to code. No maximum capacity, cloud-service, HA, power-loss or production-readiness claim follows from these experiments.
