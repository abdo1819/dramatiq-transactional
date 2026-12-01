# Reproduce the live campaign

These scripts deliberately use the dedicated `dramatiq-transactional-validation` Docker Compose project, SQL port 22433 and Redis port 27379. Service labels and loopback mappings are checked before live work. They create and destroy disposable tables/databases, send OS signals, interrupt TCP streams and restart those containers. Never adapt them to a shared application service. COE services are not targets.

Use Python 3.13 and the recorded package versions in `live-results/environment.json`. The COE reference additionally needs a reviewed COE checkout and its dependencies; run that command using its configured environment. It stubs only process-local database/worker bindings and executes real publication/ownership service functions with synthetic data. No provider calls or application deployment is involved.

```bash
python -m pip install -r validation/requirements-live.txt
python -m pip install -c validation/requirements-live.txt -e '.[mssql,redis,test]'
docker compose -p dramatiq-transactional-validation -f validation/compose.yml up -d
export PYTHONPATH="$PWD"

python validation/faults_live.py --output validation/live-results/faults.json
python validation/performance_live.py --output validation/live-results/performance.json
python validation/coe_run.py --coe-root /path/to/COE-CORE --output validation/live-results/coe.json
python validation/extra_live.py --output validation/live-results/extra.json
python validation/summarize_live.py --results-dir validation/live-results
python validation/write_live_report.py --results-dir validation/live-results --output validation/LIVE_REPORT.md
python validation/environment_live.py
python validation/plot_live.py --results-dir validation/live-results

docker compose -p dramatiq-transactional-validation -f validation/compose.yml down -v
```

Run the workloads sequentially. `post_live.py` can wait for the main comparison's 26 saved trials, then execute the final fault pass, COE reference, idle/long-actor tests and aggregation in order. Its result directory and COE root must be explicit. It assumes the main comparison succeeds; stop it if that comparison is intentionally aborted.

`performance_live.py --resume` continues after saved complete trials. `--smoke` is a small instrumentation preflight, not headline performance evidence. `faults_live.py --only <case names>` repeats selected cases and replaces their saved observations; `--resume` skips completed cases. A final fault run without either option gives one consistent fresh pass through all cases.

The default performance plan includes five randomized burst repetitions per profile, three 30-second paced repetitions per profile, a 60,000-task offered 100/s run, and a 30-second three-relay comparison. Completion drain is allowed separately from the offered interval. The source uses four producer threads with at most 128 pending futures and retains scheduled-arrival times. Native/control/Mode B paths share the same no-op actor and 256-byte argument. The COE lifecycle performs additional SQL work and carries IDs in Redis; treat it separately.

The SQL interference probe uses a separate engine and 64-row table at up to 20 transactions/s. Task client counters exclude that engine and driver setup/ping work. Physical log writes and container CPU cover the whole test database/container, including the probe. CPU estimates for subsecond bursts have limited precision. The idle test disables the probe and warms backoff first. Relay-loop counts in the performance harness are threads in one measurement process; the fault workload separately measures three OS relay processes and their RSS.

Fault subprocesses use eight-message batches, three-second leases, 750 ms Redis timeouts, and no inner Redis retries, so unknown outcomes are exposed to the outbox. Normal benchmark clients retain native retry defaults. Response-loss injection warms connection/Lua discovery, forwards the publication request and suppresses its response; it verifies worker observation before recovery. Network restoration is tested through the restored gate with a replacement relay.

Per-task samples are kept in compressed JSON reports after the campaign. `summarize_live.py` reads either `.json` or `.json.gz`; decompress to inspect raw records. Quantiles use nearest rank. Tables report medians across trial quantiles and label that explicitly; pooled tails are separate fields. Backlog separates intended arrivals, observed commit returns and actor completions.

The initial single-producer campaign did not maintain its requested rate. Its completed results and exact source snapshot are archived as diagnostics. An incomplete paced trial and a short prefix of the first long-run attempt were interrupted while correcting the source and drain allowance; they are excluded from completed-trial totals. Earlier TCP-gate synchronization and CPU-collector preflight failures were harness issues, corrected before the final campaign. These adjustments are recorded in `methodology-adjustments.json` rather than hidden as discarded outliers.

This is a shared WSL development host, not a controlled benchmark appliance. Results do not establish HA durability, Azure SQL behavior, a universal maximum sustainable throughput, exactly-once effects or production readiness. The existing COE execution guards must remain in place.
