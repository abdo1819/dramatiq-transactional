"""Capture sanitized actual validation configuration, never connection strings or container env."""

from datetime import datetime, timezone
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import subprocess

import pyodbc

from live_common import (
    COMPOSE,
    PROJECT,
    engine_for,
    ensure_isolated,
    redis_client,
    save,
)

ensure_isolated()
engine = engine_for()
with engine.connect() as conn:
    sql = dict(
        conn.exec_driver_sql(
            "SELECT CAST(SERVERPROPERTY('ProductVersion') AS varchar(40)) AS version,CAST(SERVERPROPERTY('Edition') AS varchar(100)) AS edition,compatibility_level,is_read_committed_snapshot_on,delayed_durability_desc FROM sys.databases WHERE database_id=DB_ID()"
        )
        .mappings()
        .one()
    )
    driver = conn.connection.driver_connection.getinfo(pyodbc.SQL_DRIVER_VER)
engine.dispose()
client = redis_client()
redis_config = {
    (k.decode() if isinstance(k, bytes) else k): v.decode() if isinstance(v, bytes) else v
    for k, v in client.config_get("appendonly", "appendfsync", "maxmemory-policy", "maxmemory").items()
}
redis_config["version"] = client.info("server")["redis_version"]
client.close()
containers = {}
for service in ("sql", "redis"):
    key = subprocess.check_output(
        ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE), "ps", "-q", service],
        text=True,
    ).strip()
    info = json.loads(subprocess.check_output(["docker", "inspect", key], text=True))[0]
    containers[service] = {
        "image": info["Config"]["Image"],
        "cpu_quota_cores": info["HostConfig"]["NanoCpus"] / 1e9,
        "memory_limit_bytes": info["HostConfig"]["Memory"],
        "persistent_mounts": [dict(type=m["Type"], destination=m["Destination"]) for m in info["Mounts"]],
    }
report = dict(
    recorded_at=datetime.now(timezone.utc).isoformat(),
    python=platform.python_version(),
    packages={
        n: version(n)
        for n in ("dramatiq", "SQLAlchemy", "redis", "pyodbc", "sqlmodel", "pytest", "matplotlib")
    },
    host=dict(
        system=platform.system(),
        release=platform.release(),
        logical_cpus=os.cpu_count(),
        note="Shared WSL development host; unrelated COE services remained running",
    ),
    sql_server=sql,
    odbc_driver_version=driver,
    redis=redis_config,
    containers=containers,
)
save(Path(__file__).with_name("live-results") / "environment.json", report)
print(json.dumps(report, indent=2))
