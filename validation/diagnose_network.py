import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
import optimized_faults as f
from live_common import ensure_isolated

root = Path(__file__).resolve().parents[1]

ensure_isolated()
logs = []


def spawn(store, namespace, *, marker=None, hold=None, release=None, sql_port=22433, redis_port=27379):
    logfile = tempfile.NamedTemporaryFile(prefix="outbox-relay-error-", delete=False)
    logs.append(Path(logfile.name))
    args = [
        sys.executable,
        str(root / "validation/optimized_relay.py"),
        "--table",
        store.rows.name,
        "--namespace",
        namespace,
        "--sql-port",
        str(sql_port),
        "--redis-port",
        str(redis_port),
    ]
    if marker:
        args += ["--marker", str(marker), "--hold", hold, "--release", str(release)]
    process = subprocess.Popen(
        args, env=dict(os.environ, PYTHONPATH=str(root)), stdout=subprocess.DEVNULL, stderr=logfile
    )
    logfile.close()
    return process


f.relay_process = spawn
rows = []
for _ in range(5):
    row = f.fault("redis_tcp_diagnostic", "before", "cut", redis_proxy=True)
    rows.append(row)
    print(row, flush=True)
errors = []
for path in logs:
    for line in path.read_text().splitlines():
        if line.startswith('{"relay_error_type"'):
            errors.append(json.loads(line))
    path.unlink()
(root / "validation/optimization-results/network-diagnostics.json").write_text(
    json.dumps(dict(cases=rows, errors=errors), indent=2) + "\n"
)
