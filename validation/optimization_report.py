"""Summarize optimization observations without mixing historical host conditions."""

import argparse
import gzip
import json
from pathlib import Path
import statistics

from summarize_live import backlog


def load(path):
    if path.exists():
        return json.loads(path.read_text())
    with gzip.open(str(path) + ".gz", "rt") as stream:
        return json.load(stream)


def med(rows, key):
    return statistics.median(key(r) for r in rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    root = Path(args.results_dir)

    def rows(prefix):
        return [
            load(p)
            for p in sorted(
                {
                    Path(str(p).removesuffix(".gz"))
                    for p in list(root.glob(prefix + "*.json")) + list(root.glob(prefix + "*.json.gz"))
                }
            )
        ]

    profiles = ["sequential", "parallel4", "reuse", "coalesce", "producer_batch64", "no_pre_ping"]
    burst = {name: rows("burst-" + name + "-") for name in profiles}
    paced = {name: rows("paced-" + name + "-") for name in ("sequential", "parallel4", "coalesce")}
    long = load(root / "sustained-coalesce.json")
    faults = load(root / "faults.json")
    idles = [load(root / f"idle-{n}.json") for n in ("baseline", "reuse", "slow", "hinted")]
    points = backlog(long)
    all_runs = (
        [r for group in burst.values() for r in group]
        + [r for group in paced.values() for r in group]
        + [long]
    )
    for run in all_runs:
        assert len(run["samples"]) == len({s["id"] for s in run["samples"]}) == run["jobs"]
        assert run["lost"] == run["duplicate_executions"] == 0
    summary = {
        "performance_jobs": sum(r["jobs"] for r in all_runs),
        "performance_trials": len(all_runs),
        "fault_cases": len(faults["cases"]),
        "fault_committed": sum(c["committed"] for c in faults["cases"]),
        "fault_duplicates": sum(c["duplicate_executions"] for c in faults["cases"]),
        "fault_lost": sum(c["lost"] for c in faults["cases"]),
        "backlog": points,
        "sustained": {k: v for k, v in long.items() if k != "samples"},
        "idle": idles,
        "burst": {},
        "paced": {},
    }
    lines = [
        "# Optimization results",
        "",
        "This campaign compares the frozen `ef8c735` sequential implementation with opt-in concurrency, connection reuse and producer batching. All profiles use SQL delayed durability disabled, RCSI ON, Redis AOF appendfsync always, the same 256-byte task argument, 16 native worker threads and a concurrent 20/s SQL business probe. The shared WSL host is not a controlled benchmark appliance.",
        "",
        "## Matched burst trials",
        "",
        "Three randomized trials per configuration, 1,024 jobs each. Tables show medians of throughput and per-trial quantiles. These are burst observations, not maximum sustainable capacity.",
        "",
        "| Configuration | Jobs/s | P95 pickup ms | SQL statements/task | SQL commits/task |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for name, group in burst.items():
        result = dict(
            jobs_per_second=med(group, lambda r: r["jobs_per_second"]),
            p95_ms=med(group, lambda r: r["enqueue_to_start_ms"]["p95"]),
            statements_per_task=med(group, lambda r: r["sql"]["statements"] / r["jobs"]),
            commits_per_task=med(group, lambda r: r["sql"]["commits"] / r["jobs"]),
            ping_calls=med(group, lambda r: r["dbapi"].get("ping", {}).get("calls", 0)),
            isolation_calls=med(group, lambda r: r["dbapi"].get("set_isolation", {}).get("calls", 0)),
        )
        summary["burst"][name] = result
        lines.append(
            f"| {name} | {result['jobs_per_second']:.1f} | {result['p95_ms']:.2f} | {result['statements_per_task']:.3f} | {result['commits_per_task']:.3f} |"
        )
    lines += [
        "",
        "`parallel4` only changes bounded native publication concurrency. `reuse` additionally reserves a private SQL connection for the relay thread. `coalesce` additionally waits 20 ms after a short successful batch before claiming again; full batches drain immediately. `producer_batch64` schedules 64 intents and business rows per caller transaction using one savepoint-protected intent INSERT. It changes transaction grouping and arrival shape, so it is a bulk-workload option rather than a transparent optimization for independent requests. Its faster admission can increase burst queueing latency. `no_pre_ping` disables SQL pool pre-ping as an experiment, not a new library default.",
        "",
        "## Connections and hidden round trips",
        "",
        "| Burst configuration | DBAPI ping calls | DBAPI isolation SET calls |",
        "| --- | ---: | ---: |",
    ]
    for name in profiles:
        s = summary["burst"][name]
        lines.append(f"| {name} | {s['ping_calls']:.0f} | {s['isolation_calls']:.0f} |")
    lines += [
        "",
        "DBAPI tracing includes ping, isolation setup, commit and rollback calls normally hidden from SQLAlchemy statement events. Only categories and timings are stored, never SQL parameters or connection strings. Cumulative durations overlap across threads and must not be read as CPU percentages. Relay statistics also include the 100-message warmup; DBAPI metrics are reset before measured work.",
        "",
        "Engine pooling already reuses physical connections. The new scope reduces checkout/reset/setup traffic by retaining one connection privately in the relay thread, while committing each operation separately. It reserves a pool slot and does not share a Connection or Session with producer/publisher/heartbeat threads. Heartbeats borrow their own connection. Query timeout settings are restored before return to the shared pool. Connection reuse is opt-in; measured throughput gains are not uniform.",
        "",
        "SQLAlchemy documents that individual Connections are not thread safe and explains the cost and disconnect protection of pre-ping. redis-py permits sharing pooled clients, but not Pipeline or PubSub objects across threads. See [SQLAlchemy connections](https://docs.sqlalchemy.org/en/20/core/connections.html), [pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html) and [redis-py threading](https://redis.readthedocs.io/en/stable/advanced_features.html#a-note-about-threading).",
        "",
        "## Paced workload",
        "",
        "Two 30-second repetitions at requested 100/s, four bounded producer threads. Each job retains an independent business transaction in these profiles.",
        "",
        "| Configuration | Completed/s | P95 pickup ms | Commits/task |",
        "| --- | ---: | ---: | ---: |",
    ]
    for name, group in paced.items():
        s = dict(
            completed_per_second=med(group, lambda r: r["jobs_per_second"]),
            p95_ms=med(group, lambda r: r["enqueue_to_start_ms"]["p95"]),
            commits_per_task=med(group, lambda r: r["sql"]["commits"] / r["jobs"]),
        )
        summary["paced"][name] = s
        lines.append(
            f"| {name} | {s['completed_per_second']:.2f} | {s['p95_ms']:.2f} | {s['commits_per_task']:.3f} |"
        )
    lines += [
        "",
        f"The optimized single-relay `coalesce` run offered {long['jobs']:,} tasks at 100/s. Observed admission was {long['admitted_per_second']:.2f}/s and completion including drain was {long['jobs_per_second']:.2f}/s over {long['observation_seconds']:.2f}s. P95/P99 pickup: {long['enqueue_to_start_ms']['p95']:.2f}/{long['enqueue_to_start_ms']['p99']:.2f} ms. Peak sampled committed unfinished work: {max(p['committed_unfinished'] for p in points):,}. No tasks were lost or duplicated in the measured normal workloads.",
        "",
        "The earlier historical campaign had a much slower single-relay result, but even the frozen implementation performed differently on this campaign’s host. Do not attribute the entire historical difference to these changes. Use the matched trials above; one sustained point does not establish universal capacity or production readiness.",
        "",
        "## Idle SQL load and hint latency",
        "",
        "| Profile | Claims/s | All measured driver calls/s | Process CPU % of one core | Post-commit discovery ms |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for r in idles:
        lat = r["post_commit_to_publish_ms"]
        lines.append(
            f"| {r['profile']} | {r['idle_claims_per_second']:.3f} | {r['driver_calls_per_second']:.3f} | {r['process_cpu_percent_one_core']:.3f} | {min(lat):.1f}–{max(lat):.1f} |"
        )
    lines += [
        "",
        "Idle counts are measured over 30 seconds after backoff warmup, without a business probe. Discovery latency uses a recording transport to isolate SQL pickup, not a Redis worker. `baseline` uses the old one-second maximum; `reuse` keeps that maximum with private reuse; `slow` and `hinted` use ten seconds and reuse. Only `hinted` calls wake() after commit. Hints are same-process and best effort; missed hints, other processes and delayed tasks still rely on the polling cap. Fewer SQL polls do not mean zero idle activity or an eliminated latency trade-off.",
        "",
        "## Correctness and operational limits",
        "",
        f"The optimized fault pass exercised {summary['fault_cases']} scenarios and {summary['fault_committed']:,} committed tasks. Lost: {summary['fault_lost']}; duplicate executions under intentional ambiguity: {summary['fault_duplicates']}. Concurrent calls increase the number of accepted but unsettled messages that may replay; this does not provide exactly-once effects.",
        "",
        "Concurrency remains opt-in (default one). Custom transports and enqueue hooks must be thread safe. Work submission and claimed bytes remain bounded. The heartbeat covers all claimed work until settlement; stale-token guards and database-clock leases remain. Native calls finish before executor shutdown. SQL failures exit for supervisor recovery, with no retry of caller-owned transactions. No SQL transaction is held during native publication. A repeated Redis-interruption diagnostic also observed one SQL communication failure (08S01) during termination; the relay exited and its claims recovered through replacement. The sanitized diagnostic is retained rather than treating every exit as graceful. No root cause beyond that SQLSTATE is asserted.",
        "",
        "Producer batches prevalidate at most 256 messages and the encoded byte budget, then use a Connection savepoint. Session.begin_nested is deliberately avoided because it flushes ORM state. A failed batch does not commit or roll back the caller transaction; SQL Server can still invalidate the outer transaction, in which case the caller must roll it back. OPENJSON uses max-width intermediate string fields to avoid silent truncation before table constraints apply. Hex encoding increases wire/memory use; large payloads need separate measurement. [Microsoft OPENJSON documentation](https://learn.microsoft.com/en-us/sql/t-sql/functions/openjson-transact-sql?view=sql-server-ver16).",
        "",
        "Not adopted: one SQL Connection shared between threads; disabling transaction cleanup or durability; an automatic after-commit send; a Redis pipeline that bypasses native Dramatiq hooks/IDs; new indexes without a measured query-plan need; and a combined settle/claim protocol before evidence warrants its additional failure-state complexity. A native upstream bulk-publication API remains a possible future extension.",
        "",
        "Keep COE’s execution ownership and generation checks. This work optimizes publication-only Mode B and does not migrate COE, implement tracked execution, validate Azure SQL/HA/power-loss behavior, or publish a release.",
        "",
        "## Reproduce and inspect",
        "",
        "See [OPTIMIZATION_README.md](OPTIMIZATION_README.md) for commands and configuration, [summary](optimization-results/summary.json), [manifest](optimization-results/manifest.json), [faults](optimization-results/faults.json), and compressed per-trial reports in optimization-results. Unit/integration reports cover both RCSI settings. Historical manifests remain snapshots of their recorded commits rather than checksums of the evolving working tree.",
        "",
    ]
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    Path(args.output).write_text("\n".join(lines))


if __name__ == "__main__":
    main()
