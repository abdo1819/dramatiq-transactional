# Live failure and performance validation

Measured 2026-12-01 against the local alpha runtime at commit `6200bf2`. Runtime code was unchanged during this validation. This is single-host development evidence, not production certification.

The relay recovered committed publication intentions through process death, network faults and service restarts. Ambiguous outcomes produced duplicate execution, as expected. Mode B still has meaningful publication overhead and is not a substitute for COE’s execution ownership and recovery policy.

## Real failure tests

| Scenario | Committed IDs | Lost | Duplicate executions | Recovery seconds |
| --- | ---: | ---: | ---: | ---: |
| producer_sigkill_before_commit | 0 | 0 | 0 | 0.019 |
| producer_sigkill_after_commit_before_publication | 1 | 0 | 0 | 0.050 |
| sigkill_after_redis_accept_before_sql_settlement | 12 | 0 | 1 | 3.010 |
| sigkill_after_claim_before_publication | 12 | 0 | 0 | 3.056 |
| sigterm_during_publication | 12 | 0 | 0 | 3.103 |
| redis_tcp_interruption | 12 | 0 | 0 | 0.537 |
| redis_accept_response_lost | 12 | 0 | 1 | 9.095 |
| sql_tcp_interruption_after_accept | 12 | 0 | 8 | 3.116 |
| sql_restart_during_claimed_batch | 12 | 0 | 1 | 9.034 |
| redis_persistent_restart | 24 | 0 | 0 | 2.962 |
| three_relay_processes | 4500 | 0 | 0 | 60.274 |

The three-process case targeted 75 tasks/s for 60 seconds; observed admission was 74.80/s. Peak relay RSS was 62.7 MiB, 62.8 MiB, 62.8 MiB. This measures separate relay processes; benchmark relay counts below are loops in a shared measurement process.

The response-loss case forwards the Redis request but suppresses its response. The worker observes execution before the relay records an unknown outcome; supervised recovery reconnects through the restored TCP gate. SQL response/connection interruption after publication can replay an entire accepted batch. Stable logical IDs do not deduplicate native worker execution. The fault relay clients disable inner Redis retries so unknown outcomes reach the outbox promptly; benchmark clients retain their native defaults. These tests count executions of a no-op observation actor, not irreversible external provider effects.

## Burst comparison

Five randomized-order trials per native/control/Mode B profile; five separate COE reference trials. Each trial submits 1,000 jobs using four producers and 16 worker threads. Throughput is the median and range across trials. Latency columns are medians of per-trial end-to-end quantiles, not pooled quantiles. Raw samples and a separately computed pooled tail are retained.

| Profile | Jobs/s median (range) | P50 ms | P95 ms | P99 ms | SQL statements/task | Commits/task |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Native Redis, transport only | 1034.1 (473.5–1207.2) | 5.48 | 12.30 | 18.33 | 0.000 | 0.000 |
| SQL business row then Redis, non-atomic control | 421.9 (197.5–449.8) | 14.33 | 22.68 | 30.11 | 1.000 | 1.000 |
| Transactional Mode B, one relay | 136.9 (109.5–278.2) | 3052.80 | 3846.27 | 3895.42 | 2.036 | 1.035 |
| COE core outbox lifecycle, richer work | 24.7 (24.4–40.0) | 18643.56 | 31763.66 | 32871.08 | 23.047 | 5.000 |

Mode B and the non-atomic control each write the same simple business row; Mode B also inserts the intent in that transaction. The native-only profile omits that business write. The control has a dual-write crash gap, so its speed is not an equivalent reliability result.

The COE reference invokes the real enqueue_job, publisher, claim_message and finalize_owned_delivery code with isolated session bindings and a no-op listener. It includes TaskLog/outbox execution transitions; it excludes the full business listener wrapper and providers. Its business payload is 256 bytes in SQL while its Redis envelope carries IDs; the other profiles carry a 256-byte argument. COE is a richer lifecycle reference, not an equivalent transport benchmark. The adapted harness uses the same 50 ms worker timeout and finite Redis timeouts as the other profiles.

## Paced arrivals and long run

Paced sources use four producer threads and at most 128 pending futures. Intended arrival times, actual submissions, commit-return observations and actor completion are retained. Initial single-producer diagnostics did not maintain their requested rate and are archived separately, excluded from this comparison.

| Profile at requested 100/s | Trials | Completed/s median | Admitted/s median | P95 enqueue-to-start ms median |
| --- | ---: | ---: | ---: | ---: |
| redis, 0 relay(s) | 3 | 99.99 | 100.00 | 22.43 |
| dual_write, 0 relay(s) | 3 | 99.95 | 99.96 | 44.18 |
| outbox, 1 relay(s) | 3 | 81.69 | 99.97 | 6470.86 |
| outbox, 3 relay(s) | 1 | 99.96 | 100.01 | 54.13 |

The long run offered 60,000 tasks at 100/s using 1 relay. Observed admission was 100.00/s; all completed in 719.36 seconds, including drain. P95/P99 enqueue-to-start were 118359.84/119357.20 ms. The peak sampled committed-but-unfinished count was 11,455. See summary.json for 10-second backlog points and per-minute scheduled-arrival latency.

**The single relay did not sustain the tested 100/s load.** A completed drain does not establish sustainable capacity. Backlog growth and latency through the offered interval determine whether the requested load was sustained. No universal maximum throughput or production latency SLO is claimed.

![Backlog and arrival-cohort latency for the long run](live-results/soak-backlog.png)

## Database impact

The concurrent probe performs an indexed read, update and commit against a separate 64-row table, capped at 20 transactions/s. Its business-only baseline P95 was 11.16 ms (596 samples). This is a synthetic interference test, not a full COE business workload.

| Burst profile | SQL container CPU, % of one core | Physical log writes/task, KiB | Business probe P95 ms |
| --- | ---: | ---: | ---: |
| redis | 6.71 | 0.09 | 18.80 |
| dual_write | 66.53 | 3.51 | 14.54 |
| outbox | 35.25 | 8.30 | 19.98 |
| COE richer lifecycle | 56.58 | 31.53 | 21.41 |

Client SQL statement/commit counts exclude the probe engine and driver setup/ping traffic, but include any measured snapshot/audit queries. Physical log-write counters and container CPU include probe and background database work. Log values are disk writes, not exact logical log-record bytes attributable to each task. Docker CPU counters use a separate observation window through final settlement/drain; short burst CPU estimates have limited precision. Treat the ranges and sustained profiles as stronger evidence than a single burst CPU percentage.

## Idle load and long actors

| Idle relay loops, 16 worker threads | Seconds | SQL statements/s | SQL CPU, % of one core |
| --- | ---: | ---: | ---: |
| 0 | 30.00 | 0.000 | 1.19 |
| 1 | 30.00 | 0.967 | 9.70 |
| 3 | 30.00 | 2.967 | 3.08 |

Idle measurement starts after five seconds of backoff warmup and has no concurrent business probe. Native workers add no library SQL. Increasing relay count increases empty SQL discovery work. Idle CPU was non-monotonic because these short samples include background service work; query counts are the stronger signal for topology scaling.

| 64 one-second sleep actors, 16 threads | Jobs/s | P95 end-to-end ms |
| --- | ---: | ---: |
| redis | 15.77 | 4021.95 |
| outbox | 14.70 | 4255.92 |

## Implications and remaining limits

Keep this an alpha and keep COE’s existing execution safeguards. Mode B removes worker-side library SQL and amortizes relay commits, but every intent still creates SQL row/index/log work. Batch utilization depends on arrival rate; two commits per batch is not a fixed per-task cost.

Profile the sequential native publication path before tuning. Bounded concurrent publication or additional relay processes are candidates; compare them under the same durability, load source and database probe. The observed data does not identify fsync, polling, SQL round trips or host scheduling as a sole root cause. Add backlog admission controls and choose an explicit latency SLO before deployment.

The run uses the alpha’s 64-message batches, 64 KiB configured payload maximum and a 16 MiB encoded in-flight bound. Failure subprocesses use eight-message batches and three-second leases to expose recovery quickly. Redis uses AOF appendfsync always and no eviction; SQL delayed durability is disabled and RCSI is on. There are no actual external API calls, Azure SQL tests, power-loss tests, HA/quorum comparisons or production rollouts. Worker process death during an actor is also untested here. The WSL development host also runs unrelated COE services, so host/storage contention and variability remain material limitations.

## Evidence and reproduction

See the [manifest](live-results/manifest.json), [environment](live-results/environment.json), [run journal](live-results/run-journal.json), [derived metrics](live-results/summary.json), [raw performance data](live-results/performance.json.gz), [COE data](live-results/coe.json.gz) and [fault results](live-results/faults.json). Run the commands in [LIVE_README.md](LIVE_README.md) against the dedicated compose services. Preliminary single-producer diagnostics and methodology adjustments are retained separately; aborted partial runs are not presented as completed correctness or performance trials.
