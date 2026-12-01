"""Write an engineering report from saved raw observations; no external data sources."""

import argparse
from pathlib import Path
import statistics

from summarize_live import load


def median(runs, key):
    return statistics.median(key(r) for r in runs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    root = Path(args.results_dir)
    perf = load(root / "performance.json")
    coe = load(root / "coe.json")
    faults = load(root / "faults.json")
    summary = load(root / "summary.json")
    extra = load(root / "extra.json")
    lines = [
        "# Live failure and performance validation",
        "",
        "Measured 2026-12-01 against the local alpha runtime at commit `6200bf2`. Runtime code was unchanged during this validation. This is single-host development evidence, not production certification.",
        "",
        "The relay recovered committed publication intentions through process death, network faults and service restarts. Ambiguous outcomes produced duplicate execution, as expected. Mode B still has meaningful publication overhead and is not a substitute for COE’s execution ownership and recovery policy.",
        "",
        "## Real failure tests",
        "",
        "| Scenario | Committed IDs | Lost | Duplicate executions | Recovery seconds |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for case in faults["cases"]:
        name = case["name"]
        lines.append(
            f"| {name} | {case['committed']} | {case['lost']} | {case['duplicate_executions']} | {case['recovery_seconds']:.3f} |"
        )
    replicas = next(c for c in faults["cases"] if c["name"] == "three_relay_processes")
    lines += [
        "",
        f"The three-process case targeted {replicas['offered_rate']} tasks/s for {replicas['offered_seconds']} seconds; observed admission was {replicas['admitted_per_second']:.2f}/s. Peak relay RSS was {', '.join(f'{n / 2**20:.1f} MiB' for n in replicas['peak_relay_rss_bytes'])}. This measures separate relay processes; benchmark relay counts below are loops in a shared measurement process.",
        "",
        "The response-loss case forwards the Redis request but suppresses its response. The worker observes execution before the relay records an unknown outcome; supervised recovery reconnects through the restored TCP gate. SQL response/connection interruption after publication can replay an entire accepted batch. Stable logical IDs do not deduplicate native worker execution. The fault relay clients disable inner Redis retries so unknown outcomes reach the outbox promptly; benchmark clients retain their native defaults. These tests count executions of a no-op observation actor, not irreversible external provider effects.",
        "",
        "## Burst comparison",
        "",
        "Five randomized-order trials per native/control/Mode B profile; five separate COE reference trials. Each trial submits 1,000 jobs using four producers and 16 worker threads. Throughput is the median and range across trials. Latency columns are medians of per-trial end-to-end quantiles, not pooled quantiles. Raw samples and a separately computed pooled tail are retained.",
        "",
        "| Profile | Jobs/s median (range) | P50 ms | P95 ms | P99 ms | SQL statements/task | Commits/task |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    labels = {
        "redis": "Native Redis, transport only",
        "dual_write": "SQL business row then Redis, non-atomic control",
        "outbox": "Transactional Mode B, one relay",
    }
    for mode in ("redis", "dual_write", "outbox"):
        runs = [r for r in perf["runs"] if r["mode"] == mode and not r["offered_rate"]]
        q = [median(runs, lambda r, p=p: r["end_to_end_ms"][p]) for p in ("p50", "p95", "p99")]
        throughput = median(runs, lambda r: r["jobs_per_second"])
        interval = [
            min(r["jobs_per_second"] for r in runs),
            max(r["jobs_per_second"] for r in runs),
        ]
        lines.append(
            f"| {labels[mode]} | {throughput:.1f} ({interval[0]:.1f}–{interval[1]:.1f}) | {q[0]:.2f} | {q[1]:.2f} | {q[2]:.2f} | {median(runs, lambda r: r['sql']['statements'] / r['jobs']):.3f} | {median(runs, lambda r: r['sql']['commits'] / r['jobs']):.3f} |"
        )
    runs = coe["runs"]
    q = [median(runs, lambda r, p=p: r["enqueue_to_terminal_commit_ms"][p]) for p in ("p50", "p95", "p99")]
    lines.append(
        f"| COE core outbox lifecycle, richer work | {median(runs, lambda r: r['jobs_per_second']):.1f} ({
            min(r['jobs_per_second'] for r in runs):.1f}–{max(r['jobs_per_second'] for r in runs):.1f}) | {
            q[0]:.2f} | {q[1]:.2f} | {q[2]:.2f} | {
            median(runs, lambda r: r['sql']['statements'] / r['jobs']):.3f} | {
            median(runs, lambda r: r['sql']['commits'] / r['jobs']):.3f} |"
    )
    lines += [
        "",
        "Mode B and the non-atomic control each write the same simple business row; Mode B also inserts the intent in that transaction. The native-only profile omits that business write. The control has a dual-write crash gap, so its speed is not an equivalent reliability result.",
        "",
        "The COE reference invokes the real enqueue_job, publisher, claim_message and finalize_owned_delivery code with isolated session bindings and a no-op listener. It includes TaskLog/outbox execution transitions; it excludes the full business listener wrapper and providers. Its business payload is 256 bytes in SQL while its Redis envelope carries IDs; the other profiles carry a 256-byte argument. COE is a richer lifecycle reference, not an equivalent transport benchmark. The adapted harness uses the same 50 ms worker timeout and finite Redis timeouts as the other profiles.",
        "",
        "## Paced arrivals and long run",
        "",
        "Paced sources use four producer threads and at most 128 pending futures. Intended arrival times, actual submissions, commit-return observations and actor completion are retained. Initial single-producer diagnostics did not maintain their requested rate and are archived separately, excluded from this comparison.",
        "",
        "| Profile at requested 100/s | Trials | Completed/s median | Admitted/s median | P95 enqueue-to-start ms median |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for mode, relays in (("redis", 0), ("dual_write", 0), ("outbox", 1), ("outbox", 3)):
        runs = [
            r
            for r in perf["runs"]
            if r["mode"] == mode and r["relay_count"] == relays and r["offered_rate"] and r["jobs"] < 10000
        ]
        lines.append(
            f"| {mode}, {relays} relay(s) | {len(runs)} | {
                median(runs, lambda r: r['jobs_per_second']):.2f} | {
                median(runs, lambda r: r['admitted_per_second']):.2f} | {
                median(runs, lambda r: r['enqueue_to_start_ms']['p95']):.2f} |"
        )
    soak = summary["soak"]
    peak = max(p["committed_unfinished"] for p in summary["backlog"])
    lines += [
        "",
        f"The long run offered {soak['jobs']:,} tasks at {soak['offered_rate']}/s using {soak['relay_count']} relay. Observed admission was {soak['admitted_per_second']:.2f}/s; all completed in {soak['observation_seconds']:.2f} seconds, including drain. P95/P99 enqueue-to-start were {soak['enqueue_to_start_ms']['p95']:.2f}/{soak['enqueue_to_start_ms']['p99']:.2f} ms. The peak sampled committed-but-unfinished count was {peak:,}. See summary.json for 10-second backlog points and per-minute scheduled-arrival latency.",
        "",
        "**The single relay did not sustain the tested 100/s load.** A completed drain does not establish sustainable capacity. Backlog growth and latency through the offered interval determine whether the requested load was sustained. No universal maximum throughput or production latency SLO is claimed.",
        "",
        "![Backlog and arrival-cohort latency for the long run](live-results/soak-backlog.png)",
        "",
        "## Database impact",
        "",
        f"The concurrent probe performs an indexed read, update and commit against a separate 64-row table, capped at 20 transactions/s. Its business-only baseline P95 was {perf['business_baseline']['latency_ms']['p95']:.2f} ms ({perf['business_baseline']['transactions']} samples). This is a synthetic interference test, not a full COE business workload.",
        "",
        "| Burst profile | SQL container CPU, % of one core | Physical log writes/task, KiB | Business probe P95 ms |",
        "| --- | ---: | ---: | ---: |",
    ]
    for mode in ("redis", "dual_write", "outbox"):
        runs = [r for r in perf["runs"] if r["mode"] == mode and not r["offered_rate"]]
        lines.append(
            f"| {mode} | {median(runs, lambda r: r['sql_container_cpu_percent_of_one_core']):.2f} | {
                median(runs, lambda r: r['sql_log_bytes'] / r['jobs']) / 1024:.2f} | {
                median(runs, lambda r: r['business_probe']['latency_ms']['p95']):.2f} |"
        )
    runs = coe["runs"]
    lines.append(
        f"| COE richer lifecycle | {
            median(runs, lambda r: r['sql_container_cpu_percent_of_one_core']):.2f} | {
            median(runs, lambda r: r['sql_log_bytes'] / r['jobs']) / 1024:.2f} | {
            median(runs, lambda r: r['business_probe']['latency_ms']['p95']):.2f} |"
    )
    lines += [
        "",
        "Client SQL statement/commit counts exclude the probe engine and driver setup/ping traffic, but include any measured snapshot/audit queries. Physical log-write counters and container CPU include probe and background database work. Log values are disk writes, not exact logical log-record bytes attributable to each task. Docker CPU counters use a separate observation window through final settlement/drain; short burst CPU estimates have limited precision. Treat the ranges and sustained profiles as stronger evidence than a single burst CPU percentage.",
        "",
        "## Idle load and long actors",
        "",
        "| Idle relay loops, 16 worker threads | Seconds | SQL statements/s | SQL CPU, % of one core |",
        "| --- | ---: | ---: | ---: |",
    ]
    for r in extra["idle"]:
        lines.append(
            f"| {r['relay_count']} | {r['seconds']:.2f} | {r['sql_statements_per_second']:.3f} | {r['sql_container_cpu_percent_of_one_core']:.2f} |"
        )
    lines += [
        "",
        "Idle measurement starts after five seconds of backoff warmup and has no concurrent business probe. Native workers add no library SQL. Increasing relay count increases empty SQL discovery work. Idle CPU was non-monotonic because these short samples include background service work; query counts are the stronger signal for topology scaling.",
        "",
        "| 64 one-second sleep actors, 16 threads | Jobs/s | P95 end-to-end ms |",
        "| --- | ---: | ---: |",
    ]
    for r in extra["one_second_actors"]:
        lines.append(f"| {r['mode']} | {r['jobs_per_second']:.2f} | {r['end_to_end_ms']['p95']:.2f} |")
    lines += [
        "",
        "## Implications and remaining limits",
        "",
        "Keep this an alpha and keep COE’s existing execution safeguards. Mode B removes worker-side library SQL and amortizes relay commits, but every intent still creates SQL row/index/log work. Batch utilization depends on arrival rate; two commits per batch is not a fixed per-task cost.",
        "",
        "Profile the sequential native publication path before tuning. Bounded concurrent publication or additional relay processes are candidates; compare them under the same durability, load source and database probe. The observed data does not identify fsync, polling, SQL round trips or host scheduling as a sole root cause. Add backlog admission controls and choose an explicit latency SLO before deployment.",
        "",
        "The run uses the alpha’s 64-message batches, 64 KiB configured payload maximum and a 16 MiB encoded in-flight bound. Failure subprocesses use eight-message batches and three-second leases to expose recovery quickly. Redis uses AOF appendfsync always and no eviction; SQL delayed durability is disabled and RCSI is on. There are no actual external API calls, Azure SQL tests, power-loss tests, HA/quorum comparisons or production rollouts. Worker process death during an actor is also untested here. The WSL development host also runs unrelated COE services, so host/storage contention and variability remain material limitations.",
        "",
        "## Evidence and reproduction",
        "",
        "See the [manifest](live-results/manifest.json), [environment](live-results/environment.json), [run journal](live-results/run-journal.json), [derived metrics](live-results/summary.json), [raw performance data](live-results/performance.json.gz), [COE data](live-results/coe.json.gz) and [fault results](live-results/faults.json). Run the commands in [LIVE_README.md](LIVE_README.md) against the dedicated compose services. Preliminary single-producer diagnostics and methodology adjustments are retained separately; aborted partial runs are not presented as completed correctness or performance trials.",
        "",
    ]
    Path(args.output).write_text("\n".join(lines))


if __name__ == "__main__":
    main()
