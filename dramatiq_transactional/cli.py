"""Explicit provisioning and supervisor-friendly relay entry points."""

import argparse
import importlib
import os
import signal
import threading

from sqlalchemy import create_engine

from .relay import Relay
from .storage import SQLAlchemyStorage


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init", help="Provision version 1 using TRANSACTIONAL_DATABASE_URL")
    init.add_argument("--table", default="dramatiq_outbox")
    init.add_argument("--schema", default=None)
    run = sub.add_parser("relay", help="Run a module:function factory returning a configured Relay")
    run.add_argument("factory")
    args = parser.parse_args()
    if args.command == "init":
        url = os.environ.get("TRANSACTIONAL_DATABASE_URL")
        if not url:
            parser.error("TRANSACTIONAL_DATABASE_URL is required")
        engine = create_engine(url, hide_parameters=True, pool_pre_ping=True)
        try:
            SQLAlchemyStorage(engine, table=args.table, schema=args.schema).initialize()
        finally:
            engine.dispose()
        print("Outbox schema version 1 initialized")
        return
    module, separator, name = args.factory.partition(":")
    if not separator or not module or not name:
        parser.error("factory must be module:function")
    relay = getattr(importlib.import_module(module), name)()
    if not isinstance(relay, Relay):
        parser.error("factory must return a Relay")
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    relay.run(stop=stop)


if __name__ == "__main__":
    main()
