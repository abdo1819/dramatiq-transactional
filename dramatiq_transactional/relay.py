"""Bounded concurrent publication outside SQL transactions."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import nullcontext
from dataclasses import dataclass
import math
import os
import random
import threading
import time

from dramatiq import Message

from .storage import MAX_DELAY_MS, integer
from .types import Outcome, PermanentPublicationError, StorageError


@dataclass
class RelayStats:
    claimed: int = 0
    accepted: int = 0
    unknown: int = 0
    rejected: int = 0
    settled: int = 0
    stale: int = 0
    lease_errors: int = 0
    last_progress_monotonic: float | None = None
    claim_seconds: float = 0
    publish_seconds: float = 0  # Sum of call durations, not wall time under concurrency.
    settle_seconds: float = 0
    batches: int = 0


class Relay:
    def __init__(
        self,
        storage,
        transport,
        *,
        batch_size=64,
        max_inflight_bytes=16_777_216,
        lease_ms=60_000,
        poll_interval=0.05,
        max_poll_interval=1.0,
        retry_base_ms=1_000,
        retry_max_ms=300_000,
        publish_concurrency=1,
        reuse_connection=False,
        batch_delay=0,
    ):
        integer(batch_size, "batch_size", 1, 256)
        integer(max_inflight_bytes, "max_inflight_bytes", storage.max_payload_bytes, 1_073_741_824)
        integer(lease_ms, "lease_ms", 300, MAX_DELAY_MS)
        integer(retry_base_ms, "retry_base_ms", 1, MAX_DELAY_MS)
        integer(retry_max_ms, "retry_max_ms", retry_base_ms, MAX_DELAY_MS)
        integer(publish_concurrency, "publish_concurrency", 1, 32)
        for value in (poll_interval, max_poll_interval):
            if isinstance(value, bool) or not isinstance(value, (float, int)) or not 0 < value <= 60:
                raise ValueError("Polling intervals must be positive, finite and at most 60 seconds")
        if max_poll_interval < poll_interval:
            raise ValueError("max_poll_interval must be at least poll_interval")
        if (
            isinstance(batch_delay, bool)
            or not isinstance(batch_delay, (int, float))
            or not math.isfinite(batch_delay)
            or not 0 <= batch_delay <= 1
        ):
            raise ValueError("batch_delay must be finite and between zero and one second")
        if not isinstance(reuse_connection, bool):
            raise ValueError("reuse_connection must be boolean")
        self.storage, self.transport = storage, transport
        self.batch_size = min(batch_size, max_inflight_bytes // storage.max_payload_bytes)
        self.lease_ms = lease_ms
        self.poll_interval, self.max_poll_interval = poll_interval, max_poll_interval
        self.retry_base_ms, self.retry_max_ms = retry_base_ms, retry_max_ms
        self.publish_concurrency, self.reuse_connection = publish_concurrency, reuse_connection
        self.batch_delay = batch_delay
        self.stats = RelayStats()
        self._running = threading.Lock()
        self._executor = None
        self._pid = os.getpid()
        self._wakeup = threading.Event()

    def wake(self):
        """Best-effort same-process hint. Call after the producer transaction commits."""
        self._wakeup.set()

    def close(self):
        """Release publisher threads after the loop stops. Never closes caller engines/brokers."""
        if not self._running.acquire(blocking=False):
            raise RuntimeError("Stop the relay before closing it")
        try:
            if self._executor is not None:
                self._executor.shutdown(wait=True, cancel_futures=True)
                self._executor = None
        finally:
            self._running.release()

    def _retry_delay(self, attempts):
        delay = min(self.retry_max_ms, self.retry_base_ms * 2 ** min(attempts - 1, 30))
        return min(self.retry_max_ms, max(1, int(delay * random.uniform(0.8, 1.2))))

    def _publish(self, claim):
        started = time.monotonic()
        try:
            message = Message.decode(claim.payload)
        except Exception:
            return Outcome(claim, "dead", reason="invalid_envelope"), time.monotonic() - started
        try:
            self.transport.publish(message)
        except PermanentPublicationError:
            outcome = Outcome(claim, "dead", reason="transport_rejected")
        except Exception:
            outcome = Outcome(claim, "pending", self._retry_delay(claim.attempts), "transport_unknown")
        else:
            outcome = Outcome(claim, "published")
        return outcome, time.monotonic() - started

    def _publish_batch(self, claims, stop, uncertain):
        def stopping():
            return uncertain.is_set() or (stop is not None and stop.is_set())

        if self.publish_concurrency == 1:
            for claim in claims:
                if stopping():
                    break
                yield self._publish(claim)
            return
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=self.publish_concurrency, thread_name_prefix="outbox-publish"
            )
        iterator = iter(claims)
        pending = set()
        while pending or not stopping():
            while len(pending) < self.publish_concurrency and not stopping():
                claim = next(iterator, None)
                if claim is None:
                    break
                pending.add(self._executor.submit(self._publish, claim))
            if not pending:
                break
            done, pending = wait(pending, timeout=0.05, return_when=FIRST_COMPLETED)
            for future in done:
                yield future.result()
        # No unbounded executor queue: at most publish_concurrency calls exist.

    def run_once(self, *, stop=None):
        if not self._running.acquire(blocking=False):
            raise RuntimeError("A Relay instance supports one publication loop")
        try:
            if self._pid != os.getpid():
                if self._executor is not None:
                    raise RuntimeError("Construct the relay after fork when publisher threads have started")
                self._pid = os.getpid()
            scope = self.storage.connection_scope() if self.reuse_connection else nullcontext()
            with scope:
                return self._run_once(stop=stop)
        finally:
            self._running.release()

    def _run_once(self, *, stop):
        started = time.monotonic()
        claims = self.storage.claim(limit=self.batch_size, lease_ms=self.lease_ms)
        self.stats.claim_seconds += time.monotonic() - started
        if not claims:
            return 0
        self.stats.claimed += len(claims)
        self.stats.batches += 1
        finished, ownership_uncertain, settling = threading.Event(), threading.Event(), threading.Event()

        def heartbeat():
            while not finished.wait(self.lease_ms / 3000):
                try:
                    renewed = self.storage.renew(claims, lease_ms=self.lease_ms)
                    if renewed != len(claims):
                        if settling.is_set():
                            return
                        ownership_uncertain.set()
                        self.stats.lease_errors += 1
                        return
                except Exception:
                    ownership_uncertain.set()
                    self.stats.lease_errors += 1
                    return

        renewer = threading.Thread(target=heartbeat, name="transactional-outbox-renew", daemon=True)
        renewer.start()
        outcomes = []
        try:
            for outcome, elapsed in self._publish_batch(claims, stop, ownership_uncertain):
                outcomes.append(outcome)
                self.stats.publish_seconds += elapsed
                if outcome.status == "published":
                    self.stats.accepted += 1
                elif outcome.status == "pending":
                    self.stats.unknown += 1
                else:
                    self.stats.rejected += 1
            settling.set()
            started = time.monotonic()
            settled = self.storage.settle(outcomes)
            self.stats.settle_seconds += time.monotonic() - started
            self.stats.settled += settled
            self.stats.stale += len(outcomes) - settled
            if settled:
                self.stats.last_progress_monotonic = time.monotonic()
            return len(claims)
        finally:
            finished.set()
            renewer.join(timeout=self.storage.query_timeout + 1)
            if renewer.is_alive():
                raise StorageError("Lease renewal did not stop; stop this relay process")

    def _idle_wait(self, stop, interval):
        deadline = time.monotonic() + interval
        while not stop.is_set():
            if self._wakeup.is_set():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            # Event has no wait-any primitive. Stop remains responsive within 100 ms.
            stop.wait(min(remaining, 0.1))

    def run(self, *, stop):
        """Check schema once; SQL failure exits for supervisor restart. Thread resources close on exit."""
        scope = self.storage.connection_scope() if self.reuse_connection else nullcontext()
        try:
            with scope:
                self.storage.check_schema()
                interval = self.poll_interval
                while not stop.is_set():
                    # Clear before scanning: any earlier committed hint is covered by this query.
                    self._wakeup.clear()
                    count = self.run_once(stop=stop)
                    if count:
                        interval = self.poll_interval
                        if count < self.batch_size and self.batch_delay:
                            stop.wait(self.batch_delay)
                    else:
                        self._idle_wait(stop, interval * random.uniform(0.8, 1.2))
                        interval = min(self.max_poll_interval, interval * 2)
        finally:
            self.close()
