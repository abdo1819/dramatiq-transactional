"""Static backlog/latency figure from saved observations; no live service access."""

import argparse
import os
import tempfile
import json
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", str(Path(tempfile.gettempdir()) / "dramatiq-transactional-mpl"))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--results-dir", required=True)
args = parser.parse_args()
root = Path(args.results_dir)
data = json.loads((root / "summary.json").read_text())
points = data["backlog"]
windows = data["soak_minute_windows"]
fig, axes = plt.subplots(2, 1, figsize=(9, 6.5), constrained_layout=True)
x = [p["seconds"] / 60 for p in points]
y = [p["committed_unfinished"] for p in points]
axes[0].fill_between(x, y, color="#36658e", alpha=0.25)
axes[0].plot(x, y, color="#24577f", linewidth=2)
axes[0].axvline(10, color="#9e403d", linestyle="--", label="Offered interval ends")
axes[0].set(
    xlabel="Elapsed minutes, including drain",
    ylabel="Committed tasks unfinished",
    title="One relay: 100 jobs/s admitted; backlog grows",
)
axes[0].legend(frameon=False)
for key, label, color in [
    ("offered_to_start_p95_ms", "P95", "#24577f"),
    ("offered_to_start_p99_ms", "P99", "#b65d32"),
]:
    axes[1].plot(
        [w["minute"] + 1 for w in windows],
        [w[key] / 1000 for w in windows],
        marker="o",
        label=label,
        color=color,
    )
axes[1].set(
    xlabel="Minute of intended arrival",
    ylabel="Scheduled arrival to actor start (s)",
    title="Latency by arrival-minute cohort",
)
axes[1].legend(frameon=False)
for ax in axes:
    ax.grid(alpha=0.2)
    ax.spines[["top", "right"]].set_visible(False)
fig.suptitle("Mode B — 60,000 tasks, AOF always, single-node development host", fontsize=12)
fig.savefig(root / "soak-backlog.png", dpi=160)
fig.savefig(root / "soak-backlog.svg")
svg = root / "soak-backlog.svg"
svg.write_text("\n".join(line.rstrip() for line in svg.read_text().splitlines()) + "\n")
plt.close(fig)
