"""Run the opt-in COE reference only on the dedicated validation SQL/Redis services."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from live_common import ensure_isolated, sql_url

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--coe-root", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
ensure_isolated()
root = Path(args.coe_root).resolve()
if not (root / "backend/core/outbox_publisher.py").is_file():
    parser.error("COE checkout is required")
env = dict(
    os.environ,
    COE_SOURCE_ROOT=str(root),
    OUTBOX_BENCHMARK_SQL_URL=sql_url("outbox_bench_live_" + uuid4().hex).render_as_string(
        hide_password=False
    ),
    OUTBOX_BENCHMARK_REDIS_URL="redis://127.0.0.1:27379/0",
)
raise SystemExit(
    subprocess.call(
        [
            sys.executable,
            str(Path(__file__).with_name("coe_reference.py")),
            "--jobs",
            "1000",
            "--repeats",
            "5",
            "--output",
            args.output,
        ],
        env=env,
    )
)
