"""Bounded publication outside SQL transactions; ambiguous outcomes remain retryable."""

from dataclasses import dataclass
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
    ):
        integer(batch_size, "batch_size", 1, 256)
        integer(max_inflight_bytes, "max_inflight_bytes", storage.max_payload_bytes, 1_073_741_824)
        integer(lease_ms, "lease_ms", 300, MAX_DELAY_MS)
        integer(retry_base_ms, "retry_base_ms", 1, MAX_DELAY_MS)
        integer(retry_max_ms, "retry_max_ms", retry_base_ms, MAX_DELAY_MS)
        for value in (poll_interval, max_poll_interval):
            if not isinstance(value, (float, int)) or isinstance(value, bool) or not 0 < value <= 60:
                raise ValueError("Polling intervals must be positive, finite and at most 60 seconds")
        if max_poll_interval < poll_interval:
            raise ValueError("max_poll_interval must be at least poll_interval")
        self.storage, self.transport = storage, transport
        # Conservative byte bound: one batch fits even when every payload is at its maximum.
        self.batch_size = min(batch_size, max_inflight_bytes // storage.max_payload_bytes)
        self.lease_ms = lease_ms
        self.poll_interval, self.max_poll_interval = poll_interval, max_poll_interval
        self.retry_base_ms, self.retry_max_ms = retry_base_ms, retry_max_ms
        self.stats = RelayStats()
        self._running = threading.Lock()

    def _retry_delay(self, attempts):
        delay = min(self.retry_max_ms, self.retry_base_ms * 2 ** min(attempts - 1, 30))
        return min(self.retry_max_ms, max(1, int(delay * random.uniform(0.8, 1.2))))

    def run_once(self, *, stop=None):
        """One bounded batch. Concurrent use of a Relay instance is rejected."""
        if not self._running.acquire(blocking=False):
            raise RuntimeError("A Relay instance supports one publication loop")
        try:
            return self._run_once(stop=stop)
        finally:
            self._running.release()

    def _run_once(self, *, stop):
        claims = self.storage.claim(limit=self.batch_size, lease_ms=self.lease_ms)
        if not claims:
            return 0
        self.stats.claimed += len(claims)
        finished, ownership_uncertain, settling = threading.Event(), threading.Event(), threading.Event()

        def heartbeat():
            while not finished.wait(self.lease_ms / 3000):
                try:
                    renewed = self.storage.renew(claims, lease_ms=self.lease_ms)
                    if renewed != len(claims):
                        if settling.is_set():
                            return  # The settlement transaction may already have cleared ownership.
                        ownership_uncertain.set()
                        self.stats.lease_errors += 1
                        return
                except Exception:
                    # No exception string: database/driver errors can carry connection/payload data.
                    ownership_uncertain.set()
                    self.stats.lease_errors += 1
                    return

        renewer = threading.Thread(target=heartbeat, name="transactional-outbox-renew", daemon=True)
        renewer.start()
        outcomes = []
        try:
            for claim in claims:
                if ownership_uncertain.is_set() or (stop is not None and stop.is_set()):
                    # Includes unsent claims. Leases make them discoverable after this process leaves.
                    break
                try:
                    message = Message.decode(claim.payload)
                except Exception:
                    outcomes.append(Outcome(claim, "dead", reason="invalid_envelope"))
                    self.stats.rejected += 1
                    continue
                try:
                    self.transport.publish(message)
                except PermanentPublicationError:
                    outcomes.append(Outcome(claim, "dead", reason="transport_rejected"))
                    self.stats.rejected += 1
                except Exception:
                    outcomes.append(
                        Outcome(claim, "pending", self._retry_delay(claim.attempts), "transport_unknown")
                    )
                    self.stats.unknown += 1
                else:
                    outcomes.append(Outcome(claim, "published"))
                    self.stats.accepted += 1
            # The heartbeat remains active while settlement might wait for SQL.
            settling.set()
            settled = self.storage.settle(outcomes)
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

    def run(self, *, stop):
        """Check schema once, then poll until stop. SQL failure exits for supervisor restart."""
        self.storage.check_schema()
        interval = self.poll_interval
        while not stop.is_set():
            if self.run_once(stop=stop):
                interval = self.poll_interval
            else:
                stop.wait(interval * random.uniform(0.8, 1.2))
                interval = min(self.max_poll_interval, interval * 2)
