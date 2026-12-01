"""Serialize failure and idle validation after the optimization load campaign."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--results-dir", required=True)
parser.add_argument("--baseline", required=True)
args = parser.parse_args()
root = Path(__file__).resolve().parent
results = Path(args.results_dir)
package = root.parent
while not (results / "sustained-coalesce.json").exists():
    time.sleep(0.5)
time.sleep(3)
commands = [
    (None, [sys.executable, str(root / "optimized_faults.py"), "--output", str(results / "faults.json")])
]
for profile in ("baseline", "reuse", "slow", "hinted"):
    paths = [args.baseline, str(package)] if profile == "baseline" else [str(package)]
    commands.append(
        (
            os.pathsep.join(paths),
            [
                sys.executable,
                str(root / "optimization_idle.py"),
                "--profile",
                profile,
                "--output",
                str(results / f"idle-{profile}.json"),
            ],
        )
    )
for pythonpath, command in commands:
    print("Starting " + Path(command[1]).name, flush=True)
    result = subprocess.run(command, env=dict(os.environ, PYTHONPATH=pythonpath or str(package)))
    if result.returncode:
        raise SystemExit(result.returncode)
