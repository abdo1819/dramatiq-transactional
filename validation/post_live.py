"""Serialize post-benchmark validation so faults and benchmarks cannot overlap."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--coe-root", required=True)
parser.add_argument("--results-dir", required=True)
args = parser.parse_args()
root = Path(__file__).resolve().parent
results = Path(args.results_dir)
while True:
    try:
        performance = json.loads((results / "performance.json").read_text())
        if len(performance["runs"]) == 26:
            break
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    time.sleep(0.5)
time.sleep(3)  # Main measurements are saved before its final unmeasured schema cleanup.
if (results / "faults.json").exists():
    (results / "faults-initial.json").write_bytes((results / "faults.json").read_bytes())
commands = [
    [
        sys.executable,
        str(root / "faults_live.py"),
        "--output",
        str(results / "faults.json"),
    ],
    [
        sys.executable,
        str(root / "coe_run.py"),
        "--coe-root",
        args.coe_root,
        "--output",
        str(results / "coe.json"),
    ],
    [
        sys.executable,
        str(root / "extra_live.py"),
        "--output",
        str(results / "extra.json"),
    ],
    [sys.executable, str(root / "summarize_live.py"), "--results-dir", str(results)],
]
journal = []
for command in commands:
    print(json.dumps({"starting": Path(command[1]).name}), flush=True)
    started = time.monotonic()
    result = subprocess.run(command)
    journal.append(
        dict(
            script=Path(command[1]).name,
            seconds=round(time.monotonic() - started, 3),
            exit_code=result.returncode,
        )
    )
    (results / "run-journal.json").write_text(json.dumps(journal, indent=2) + "\n")
    if result.returncode:
        raise SystemExit(result.returncode)
