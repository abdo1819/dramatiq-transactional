"""Bounded DBAPI timings include commands hidden from SQLAlchemy event counters.

Only statement categories are retained. Never record connection strings, SQL text or parameters.
"""

from collections import defaultdict
import threading
import time

import pyodbc
from sqlalchemy import create_engine
from sqlalchemy.dialects.mssql.pyodbc import MSDialect_pyodbc

from live_common import sql_url


class Timings:
    def __init__(self):
        self.lock = threading.Lock()
        self.values = defaultdict(lambda: dict(calls=0, seconds=0.0, max_seconds=0.0))

    def record(self, key, started):
        elapsed = time.perf_counter() - started
        with self.lock:
            value = self.values[key]
            value["calls"] += 1
            value["seconds"] += elapsed
            value["max_seconds"] = max(value["max_seconds"], elapsed)

    def reset(self):
        with self.lock:
            self.values.clear()

    def snapshot(self):
        with self.lock:
            return {k: dict(v) for k, v in self.values.items()}


def category(statement):
    sql = statement.strip().upper()
    if sql == "SELECT 1":
        return "ping"
    if sql.startswith("SET TRANSACTION ISOLATION"):
        return "set_isolation"
    if "SAVE TRANSACTION" in sql or sql.startswith("SAVEPOINT"):
        return "savepoint"
    if sql.startswith("ROLLBACK TRANSACTION"):
        return "savepoint_rollback"
    if sql.startswith("INSERT"):
        return "insert"
    if sql.startswith(";WITH BATCH"):
        return "claim"
    if sql.startswith("UPDATE TARGET"):
        return "renew" if "SET LEASE_UNTIL" in sql else "settle"
    return "other"


class Cursor:
    def __init__(self, raw, metrics):
        object.__setattr__(self, "_raw", raw)
        object.__setattr__(self, "_metrics", metrics)

    def __getattr__(self, key):
        return getattr(self._raw, key)

    def __setattr__(self, key, value):
        setattr(self._raw, key, value)

    def execute(self, statement, *args):
        started = time.perf_counter()
        try:
            self._raw.execute(statement, *args)
            return self
        finally:
            self._metrics.record(category(statement), started)

    def executemany(self, statement, *args):
        started = time.perf_counter()
        try:
            self._raw.executemany(statement, *args)
            return self
        finally:
            self._metrics.record("executemany_" + category(statement), started)


class Connection:
    def __init__(self, raw, metrics):
        object.__setattr__(self, "_raw", raw)
        object.__setattr__(self, "_metrics", metrics)

    def __getattr__(self, key):
        return getattr(self._raw, key)

    def __setattr__(self, key, value):
        setattr(self._raw, key, value)

    def cursor(self):
        return Cursor(self._raw.cursor(), self._metrics)

    def commit(self):
        started = time.perf_counter()
        try:
            return self._raw.commit()
        finally:
            self._metrics.record("commit", started)

    def rollback(self):
        started = time.perf_counter()
        try:
            return self._raw.rollback()
        finally:
            self._metrics.record("rollback", started)


def traced_engine(metrics, *, pre_ping=True):
    args, kwargs = MSDialect_pyodbc().create_connect_args(sql_url())

    def connect():
        started = time.perf_counter()
        try:
            return Connection(pyodbc.connect(*args, **dict(kwargs, timeout=2)), metrics)
        finally:
            metrics.record("connect", started)

    return create_engine(
        sql_url(), creator=connect, hide_parameters=True, pool_pre_ping=pre_ping, pool_size=8, max_overflow=8
    )
