"""Producer subprocess killed before or after the actual caller-owned commit."""

import argparse
from pathlib import Path
import time

from dramatiq import Message
from sqlalchemy import MetaData, Table

from dramatiq_transactional import SQLAlchemyStorage
from live_common import engine_for

parser = argparse.ArgumentParser()
parser.add_argument("--table", required=True)
parser.add_argument("--business", required=True)
parser.add_argument("--id", required=True)
parser.add_argument("--phase", choices=["before", "after"], required=True)
parser.add_argument("--marker", required=True)
args = parser.parse_args()
engine = engine_for()
store = SQLAlchemyStorage(engine, table=args.table, max_payload_bytes=65536, query_timeout=2)
business = Table(args.business, MetaData(), autoload_with=engine)
with engine.connect() as conn:
    tx = conn.begin()
    conn.execute(business.insert().values(id=args.id))
    store.enqueue_many(
        [
            Message(
                queue_name="validation",
                actor_name="observe",
                args=(args.id,),
                kwargs={},
                options={},
            ),
        ],
        connection=conn,
    )
    if args.phase == "after":
        tx.commit()
    Path(args.marker).write_text(args.phase)
    while True:
        time.sleep(0.1)
