"""Safe, bounded, verifiable repair of eligible incidents."""

from datatrust.recovery.engine import RecoveryEngine, RecoveryResult, require_verified
from datatrust.recovery.memory import EvidenceMutationError, MemoryRecoverySource
from datatrust.recovery.models import (
    RecoveryOutcome,
    RecoveryStrategyName,
    VerificationCheck,
    VerificationOutcome,
)
from datatrust.recovery.strategies import (
    STRATEGIES,
    RecoverySource,
    RecoveryStrategy,
    strategy_for,
)
from datatrust.recovery.verification import (
    verify_against_source,
    verify_no_duplicate_effect,
)

__all__ = [
    "STRATEGIES",
    "EvidenceMutationError",
    "MemoryRecoverySource",
    "RecoveryEngine",
    "RecoveryOutcome",
    "RecoveryResult",
    "RecoverySource",
    "RecoveryStrategy",
    "RecoveryStrategyName",
    "VerificationCheck",
    "VerificationOutcome",
    "require_verified",
    "strategy_for",
    "verify_against_source",
    "verify_no_duplicate_effect",
]
