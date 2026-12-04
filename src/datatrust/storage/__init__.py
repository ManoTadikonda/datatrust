"""Persistence adapters. Domain logic never imports these directly."""

from datatrust.storage.memory import MemoryRepository
from datatrust.storage.models import (
    BatchOutcome,
    BatchStatus,
    FailureCategory,
    QuarantineRecord,
    RawEvent,
)
from datatrust.storage.protocol import Repository

__all__ = [
    "BatchOutcome",
    "BatchStatus",
    "FailureCategory",
    "MemoryRepository",
    "QuarantineRecord",
    "RawEvent",
    "Repository",
]
