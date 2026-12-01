"""Describe only the dedicated local test services; print no connection credentials."""

from importlib.metadata import version
import json
import platform
from pathlib import Path

import redis
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

url = URL.create(
    "mssql+pyodbc",
    username="sa",
    password="Disposable_transactional_83!",
    host="127.0.0.1",
    port=22433,
    database="master",
    query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
)
engine = create_engine(url, hide_parameters=True)
with engine.connect() as conn:
    sql = (
        conn.execute(
            text(
                "SELECT CAST(SERVERPROPERTY('ProductVersion') AS varchar(40)) AS version, CAST(SERVERPROPERTY('Edition') AS varchar(100)) AS edition"
            )
        )
        .mappings()
        .one()
    )
    rcsi = dict(
        conn.execute(
            text(
                "SELECT name,is_read_committed_snapshot_on FROM sys.databases WHERE name IN ('dramatiq_transactional_test','dramatiq_transactional_test_rcsi')"
            )
        ).all()
    )
engine.dispose()
client = redis.Redis(host="127.0.0.1", port=27379, socket_timeout=2, decode_responses=True)
report = {
    "python": platform.python_version(),
    "packages": {n: version(n) for n in ("dramatiq", "SQLAlchemy", "pyodbc", "redis", "pytest")},
    "sql_server": dict(sql),
    "rcsi": rcsi,
    "redis": {
        "version": client.info("server")["redis_version"],
        **client.config_get("appendonly"),
        **client.config_get("appendfsync"),
        **client.config_get("maxmemory-policy"),
    },
}
client.close()
Path(__file__).with_name("environment.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
