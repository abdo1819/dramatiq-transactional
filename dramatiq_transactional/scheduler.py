"""Explicit scheduling leaves native actor send and middleware behavior unchanged."""

from dramatiq import Message


class TransactionalScheduler:
    def __init__(self, storage):
        self.storage = storage

    def enqueue(self, message, *, connection=None, session=None, delay=0):
        if not isinstance(message, Message):
            raise TypeError("enqueue requires a Dramatiq Message")
        return self.storage.enqueue(message, connection=connection, session=session, delay=delay)

    def enqueue_many(self, messages, *, connection=None, session=None, delay=0):
        return self.storage.enqueue_many(messages, connection=connection, session=session, delay=delay)

    def send(self, actor, *args, connection=None, session=None, delay=0, **kwargs):
        return self.enqueue(
            actor.message(*args, **kwargs), connection=connection, session=session, delay=delay
        )
