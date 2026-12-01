"""Run against compose.yml's dedicated local services; never connect to COE services."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

import pyodbc
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--rcsi", action="store_true", help="Use a separate RCSI-enabled test database")
args, pytest_args = parser.parse_known_args()
database = "dramatiq_transactional_test_rcsi" if args.rcsi else "dramatiq_transactional_test"
pyodbc.pooling = False
url = URL.create(
    "mssql+pyodbc",
    username="sa",
    password="Disposable_transactional_83!",
    host="127.0.0.1",
    port=22433,
    database="master",
    query={"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"},
)
engine = create_engine(url, isolation_level="AUTOCOMMIT", hide_parameters=True, connect_args={"timeout": 2})
deadline = time.monotonic() + 60
while True:
    try:
        with engine.connect() as conn:
            conn.execute(text(f"IF DB_ID('{database}') IS NULL CREATE DATABASE {database}"))
            if args.rcsi:
                conn.execute(
                    text(f"ALTER DATABASE {database} SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE")
                )
        break
    except Exception:
        if time.monotonic() >= deadline:
            raise RuntimeError("Isolated SQL test service did not become ready") from None
        time.sleep(0.5)
engine.dispose()
root = Path(__file__).resolve().parents[1]
env = dict(
    os.environ,
    MSSQL_TEST_URL=url.set(database=database).render_as_string(hide_password=False),
    REDIS_TEST_URL="redis://127.0.0.1:27379/0",
    PYTHONPATH=str(root),
)
raise SystemExit(
    subprocess.call(
        [sys.executable, "-m", "pytest", str(root / "tests"), "--require-services", "-q", *pytest_args],
        env=env,
    )
)
