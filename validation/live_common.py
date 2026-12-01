"""Dedicated local validation services. Never use application connection settings."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
from uuid import uuid4

import pyodbc
import redis
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from dramatiq_transactional import SQLAlchemyStorage

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "validation/compose.yml"
PROJECT = "dramatiq-transactional-validation"
pyodbc.pooling = False


def sql_url(database="transactional_live_validation", port=22433):
    return URL.create(
        "mssql+pyodbc",
        username="sa",
        password="Disposable_transactional_83!",
        host="127.0.0.1",
        port=port,
        database=database,
        query={
            "driver": "ODBC Driver 18 for SQL Server",
            "TrustServerCertificate": "yes",
        },
    )


def engine_for(database="transactional_live_validation", port=22433):
    return create_engine(
        sql_url(database, port),
        hide_parameters=True,
        pool_pre_ping=True,
        connect_args={"timeout": 2},
        pool_size=8,
        max_overflow=8,
    )


def wait_until(predicate, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError("Validation condition did not converge")


def ensure_isolated():
    for service, internal, external in (
        ("sql", "1433/tcp", "22433"),
        ("redis", "6379/tcp", "27379"),
    ):
        container = subprocess.check_output(
            [
                "docker",
                "compose",
                "-p",
                PROJECT,
                "-f",
                str(COMPOSE),
                "ps",
                "-q",
                service,
            ],
            text=True,
        ).strip()
        if not container:
            raise RuntimeError("Dedicated validation services must be running")
        info = json.loads(subprocess.check_output(["docker", "inspect", container], text=True))[0]
        ports = info["NetworkSettings"]["Ports"].get(internal) or []
        if (
            not info["State"]["Running"]
            or info["Config"]["Labels"].get("com.docker.compose.project") != PROJECT
            or not any(p["HostIp"] == "127.0.0.1" and p["HostPort"] == external for p in ports)
        ):
            raise RuntimeError(
                "Refusing services that do not match the isolated validation project and ports"
            )


def ready_sql():
    ensure_isolated()
    engine = create_engine(
        sql_url("master"),
        hide_parameters=True,
        isolation_level="AUTOCOMMIT",
        connect_args={"timeout": 2},
    )
    try:

        def check():
            with engine.connect() as conn:
                conn.execute(
                    text(
                        "IF DB_ID('transactional_live_validation') IS NULL CREATE DATABASE transactional_live_validation"
                    )
                )
                conn.execute(
                    text(
                        "ALTER DATABASE transactional_live_validation SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE"
                    )
                )
                conn.execute(
                    text("ALTER DATABASE transactional_live_validation SET DELAYED_DURABILITY=DISABLED")
                )
            return True

        wait_until(check, 60)
    finally:
        engine.dispose()


def redis_client(port=27379):
    return redis.Redis(host="127.0.0.1", port=port, socket_timeout=0.75, socket_connect_timeout=0.75)


def restart(service):
    if service not in {"sql", "redis"}:
        raise ValueError("Only isolated services can be restarted")
    subprocess.run(
        ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE), "restart", service],
        check=True,
        capture_output=True,
        timeout=60,
    )
    if service == "sql":
        ready_sql()
    else:
        client = redis_client()
        try:
            wait_until(client.ping, 30)
        finally:
            client.close()


@contextmanager
def store_case():
    engine = engine_for()
    store = SQLAlchemyStorage(engine, table="live_" + uuid4().hex, query_timeout=2, max_payload_bytes=65536)
    store.initialize()
    try:
        yield store
    finally:
        with engine.begin() as conn:
            store.metadata.drop_all(conn)
        engine.dispose()


def save(path, data):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(data, indent=2) + "\n")


class TCPGate:
    """TCP forwarder that cuts established streams and rejects new connections when disabled."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.drop_responses = threading.Event()
        self.allowed = threading.Event()
        self.allowed.set()
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.sockets = set()
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()

    def _accept(self):
        while not self.stop.is_set():
            try:
                client, _ = self.listener.accept()
            except (OSError, socket.timeout):
                continue
            if not self.allowed.is_set():
                client.close()
                continue
            try:
                upstream = socket.create_connection(("127.0.0.1", self.target_port), timeout=2)
            except OSError:
                client.close()
                continue
            upstream.settimeout(None)
            with self.lock:
                self.sockets.update((client, upstream))
            for source, dest in ((client, upstream), (upstream, client)):
                threading.Thread(
                    target=self._pump,
                    args=(source, dest, source is upstream),
                    daemon=True,
                ).start()

    def _pump(self, source, dest, response_stream):
        try:
            while self.allowed.is_set() and not self.stop.is_set():
                data = source.recv(65536)
                if not data:
                    break
                if response_stream and self.drop_responses.is_set():
                    continue
                dest.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (source, dest):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                sock.close()
                with self.lock:
                    self.sockets.discard(sock)

    def cut(self):
        self.allowed.clear()
        with self.lock:
            for sock in list(self.sockets):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                sock.close()

    def restore(self):
        self.drop_responses.clear()
        self.allowed.set()

    def close(self):
        self.stop.set()
        self.cut()
        self.listener.close()
        self.thread.join(1)


def relay_process(
    store,
    namespace,
    *,
    marker=None,
    hold=None,
    release=None,
    sql_port=22433,
    redis_port=27379,
    script="live_relay.py",
):
    if script not in {"live_relay.py", "optimized_relay.py"}:
        raise ValueError("Unknown validation relay")
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    args = [
        os.sys.executable,
        str(ROOT / "validation" / script),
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
    return subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
