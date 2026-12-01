"""Summarize raw observations without conflating durability profiles or trial quantiles."""

import argparse
from bisect import bisect_right
from collections import defaultdict
import gzip
import json
import math
from pathlib import Path
import statistics


def load(path):
    path = Path(path)
    if path.exists():
        return json.loads(path.read_text())
    with gzip.open(str(path) + ".gz", "rt") as source:
        return json.load(source)


def quantile(values, percent):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * percent / 100) - 1)] if values else None


def backlog(run, step=10):
    """Separate intended arrivals, observed commit returns and actor completions."""
    samples = run["samples"]
    arrivals = sorted(s.get("intended_at", s["submitted_at"]) for s in samples)
    commits = sorted(s.get("committed_at", s["submitted_at"]) for s in samples)
    finishes = sorted(s["finished_at"] for s in samples)
    points = []
    times = list(range(0, math.ceil(run["observation_seconds"]), step)) + [run["observation_seconds"]]
    for t in times:
        offered, committed, completed = (bisect_right(values, t) for values in (arrivals, commits, finishes))
        points.append(
            dict(
                seconds=round(t, 3),
                offered=offered,
                commit_returns=committed,
                completed=completed,
                offered_unfinished=max(0, offered - completed),
                committed_unfinished=max(0, committed - completed),
            )
        )
    return points


def grouped(runs):
    groups = defaultdict(list)
    for run in runs:
        groups[(run["mode"], run["offered_rate"], run["relay_count"])].append(run)
    result = []
    for (mode, rate, relays), items in groups.items():
        result.append(
            dict(
                mode=mode,
                paced=bool(rate),
                offered_rate=rate,
                relays=relays,
                trials=len(items),
                median_jobs_per_second=statistics.median(r["jobs_per_second"] for r in items),
                throughput_range=[
                    min(r["jobs_per_second"] for r in items),
                    max(r["jobs_per_second"] for r in items),
                ],
                median_trial_p95_ms=statistics.median(r["enqueue_to_start_ms"]["p95"] for r in items),
                pooled_p95_ms=quantile([s["enqueue_to_start_ms"] for r in items for s in r["samples"]], 95),
                median_statements_per_task=statistics.median(
                    r["sql"]["statements"] / r["jobs"] for r in items
                ),
                median_commits_per_task=statistics.median(r["sql"]["commits"] / r["jobs"] for r in items),
                median_log_disk_bytes_per_task=statistics.median(
                    r["sql_log_bytes"] / r["jobs"] for r in items
                ),
                median_sql_cpu_percent_one_core=statistics.median(
                    r["sql_container_cpu_percent_of_one_core"] for r in items
                ),
                median_business_probe_p95_ms=statistics.median(
                    r["business_probe"]["latency_ms"]["p95"] for r in items
                ),
            )
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", required=True)
    args = parser.parse_args()
    root = Path(args.results_dir)
    data = load(root / "performance.json")
    ordinary = [r for r in data["runs"] if r["jobs"] < 10000]
    soak = next(r for r in data["runs"] if r["jobs"] >= 10000)
    faults = load(root / "faults.json")
    coe = load(root / "coe.json")
    extra = load(root / "extra.json")
    for run in data["runs"]:
        assert len(run["samples"]) == run["jobs"]
        assert len({s["id"] for s in run["samples"]}) == run["jobs"]
        assert run["lost"] == run["duplicate_executions"] == 0
    windows = defaultdict(list)
    for sample in soak["samples"]:
        windows[int(sample["intended_at"] // 60)].append(sample["offered_to_start_ms"])
    summary = {
        "groups": grouped(ordinary),
        "business_baseline": data["business_baseline"],
        "soak": {k: v for k, v in soak.items() if k != "samples"},
        "backlog": backlog(soak),
        "soak_minute_windows": [
            dict(
                minute=k,
                count=len(v),
                offered_to_start_p95_ms=quantile(v, 95),
                offered_to_start_p99_ms=quantile(v, 99),
            )
            for k, v in sorted(windows.items())
        ],
        "fault_committed": sum(c["committed"] for c in faults["cases"]),
        "fault_duplicate_executions": sum(c["duplicate_executions"] for c in faults["cases"]),
        "fault_lost": sum(c["lost"] for c in faults["cases"]),
        "coe": {
            "trials": len(coe["runs"]),
            "median_jobs_per_second": statistics.median(r["jobs_per_second"] for r in coe["runs"]),
            "throughput_range": [
                min(r["jobs_per_second"] for r in coe["runs"]),
                max(r["jobs_per_second"] for r in coe["runs"]),
            ],
            "median_trial_p95_listener_ms": statistics.median(
                r["enqueue_to_listener_ms"]["p95"] for r in coe["runs"]
            ),
            "median_trial_p95_terminal_ms": statistics.median(
                r["enqueue_to_terminal_commit_ms"]["p95"] for r in coe["runs"]
            ),
            "median_statements_per_task": statistics.median(
                r["sql"]["statements"] / r["jobs"] for r in coe["runs"]
            ),
            "median_commits_per_task": statistics.median(
                r["sql"]["commits"] / r["jobs"] for r in coe["runs"]
            ),
            "median_business_probe_p95_ms": statistics.median(
                r["business_probe"]["latency_ms"]["p95"] for r in coe["runs"]
            ),
            "median_log_disk_bytes_per_task": statistics.median(
                r["sql_log_bytes"] / r["jobs"] for r in coe["runs"]
            ),
            "median_sql_cpu_percent_one_core": statistics.median(
                r["sql_container_cpu_percent_of_one_core"] for r in coe["runs"]
            ),
        },
        "extra": extra,
    }
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(
        json.dumps(
            {k: v for k, v in summary.items() if k not in {"extra", "backlog"}},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
