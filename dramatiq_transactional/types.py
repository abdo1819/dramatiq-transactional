"""Publication states; these are not execution completion states."""

from dataclasses import dataclass
from typing import Protocol

from dramatiq import Message


class StorageError(RuntimeError):
    """An owned database operation failed; a commit outcome may be unknown."""


class SchemaError(RuntimeError):
    """Explicit provisioning or a compatible schema is required."""


class PermanentPublicationError(RuntimeError):
    """A transport adapter definitively rejected an envelope; never use for a timeout."""


@dataclass(frozen=True)
class IntentReceipt:
    namespace: str
    intent_id: str


@dataclass(frozen=True)
class Claim:
    intent_id: str
    token: str
    payload: bytes
    attempts: int


@dataclass(frozen=True)
class Outcome:
    claim: Claim
    status: str
    delay_ms: int = 0
    reason: str | None = None


class Transport(Protocol):
    def publish(self, message: Message) -> None:
        """Return on acceptance, raise on rejection or unknown outcome."""
