import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from dramatiq_transactional import SQLAlchemyStorage, TransactionalScheduler


def pytest_addoption(parser):
    parser.addoption("--require-services", action="store_true", help="Fail if integration URLs are absent")


def pytest_configure(config):
    if config.getoption("--require-services") and not all(
        os.environ.get(key) for key in ("MSSQL_TEST_URL", "REDIS_TEST_URL")
    ):
        raise pytest.UsageError("MSSQL_TEST_URL and REDIS_TEST_URL must point to isolated test services")


@pytest.fixture(params=["sqlite", "mssql"])
def storage(request, tmp_path):
    if request.param == "mssql":
        url = os.environ.get("MSSQL_TEST_URL")
        if not url:
            pytest.skip("MSSQL_TEST_URL is not configured")
        import pyodbc

        pyodbc.pooling = False
        engine = create_engine(url, pool_pre_ping=True, hide_parameters=True, poolclass=NullPool)
    else:
        engine = create_engine(f"sqlite:///{tmp_path / 'reference.db'}", hide_parameters=True)
    store = SQLAlchemyStorage(engine, table="tx_" + uuid4().hex, query_timeout=5)
    store.initialize()
    try:
        yield store
    finally:
        with engine.begin() as conn:
            store.metadata.drop_all(conn)
        engine.dispose()


@pytest.fixture
def scheduler(storage):
    return TransactionalScheduler(storage)
