"""
Discovery State Machine

Defines valid status transitions for discovery_jobs and discovery_job_sources.
Guards are enforced at the orchestrator level — not at the DB level.

Design rules:
- Terminal states have empty allowed-next sets.
- Validate before writing to DB, not after.
- Use validate_*_transition() to raise immediately on bad state logic.
"""
from __future__ import annotations

from app.discovery.models.job import DiscoveryJobStatus
from app.discovery.models.job_source import DiscoveryJobSourceStatus


class InvalidTransitionError(ValueError):
    """Raised when a state transition is not permitted."""


# ── Job status transitions ────────────────────────────────────────────────────

_JOB_TRANSITIONS: dict[str, frozenset[str]] = {
    DiscoveryJobStatus.PENDING.value: frozenset({
        DiscoveryJobStatus.RUNNING.value,
        DiscoveryJobStatus.CANCELLED.value,
    }),
    DiscoveryJobStatus.RUNNING.value: frozenset({
        DiscoveryJobStatus.COMPLETED.value,
        DiscoveryJobStatus.PARTIAL.value,
        DiscoveryJobStatus.FAILED.value,
        DiscoveryJobStatus.CANCELLED.value,
        DiscoveryJobStatus.STUCK.value,
    }),
    DiscoveryJobStatus.STUCK.value: frozenset({
        DiscoveryJobStatus.RUNNING.value,
        DiscoveryJobStatus.FAILED.value,
    }),
    # Terminal states — no valid transitions
    DiscoveryJobStatus.COMPLETED.value: frozenset(),
    DiscoveryJobStatus.PARTIAL.value: frozenset(),
    DiscoveryJobStatus.FAILED.value: frozenset(),
    DiscoveryJobStatus.CANCELLED.value: frozenset(),
}

# ── Source status transitions ─────────────────────────────────────────────────

_SOURCE_TRANSITIONS: dict[str, frozenset[str]] = {
    DiscoveryJobSourceStatus.PENDING.value: frozenset({
        DiscoveryJobSourceStatus.QUEUED.value,
        DiscoveryJobSourceStatus.SKIPPED.value,
    }),
    DiscoveryJobSourceStatus.QUEUED.value: frozenset({
        DiscoveryJobSourceStatus.RUNNING.value,
        DiscoveryJobSourceStatus.TIMEOUT.value,
        DiscoveryJobSourceStatus.SKIPPED.value,
    }),
    DiscoveryJobSourceStatus.RUNNING.value: frozenset({
        DiscoveryJobSourceStatus.FETCHING.value,
        DiscoveryJobSourceStatus.FAILED.value,
        DiscoveryJobSourceStatus.SKIPPED.value,
    }),
    DiscoveryJobSourceStatus.FETCHING.value: frozenset({
        DiscoveryJobSourceStatus.PARSING.value,
        DiscoveryJobSourceStatus.FAILED.value,
        DiscoveryJobSourceStatus.RATE_LIMITED.value,
        DiscoveryJobSourceStatus.BLOCKED.value,
    }),
    DiscoveryJobSourceStatus.PARSING.value: frozenset({
        DiscoveryJobSourceStatus.NORMALIZING.value,
        DiscoveryJobSourceStatus.FAILED.value,
        DiscoveryJobSourceStatus.PARSE_ERROR.value,
    }),
    DiscoveryJobSourceStatus.NORMALIZING.value: frozenset({
        DiscoveryJobSourceStatus.SUCCESS.value,
        DiscoveryJobSourceStatus.FAILED.value,
    }),
    # Retry-able transient states
    DiscoveryJobSourceStatus.RATE_LIMITED.value: frozenset({
        DiscoveryJobSourceStatus.QUEUED.value,
        DiscoveryJobSourceStatus.EXHAUSTED.value,
    }),
    DiscoveryJobSourceStatus.BLOCKED.value: frozenset({
        DiscoveryJobSourceStatus.QUEUED.value,
        DiscoveryJobSourceStatus.EXHAUSTED.value,
    }),
    DiscoveryJobSourceStatus.FAILED.value: frozenset({
        DiscoveryJobSourceStatus.QUEUED.value,   # retry
        DiscoveryJobSourceStatus.EXHAUSTED.value,
    }),
    # Terminal states
    DiscoveryJobSourceStatus.SUCCESS.value: frozenset(),
    DiscoveryJobSourceStatus.EXHAUSTED.value: frozenset(),
    DiscoveryJobSourceStatus.SKIPPED.value: frozenset(),
    DiscoveryJobSourceStatus.TIMEOUT.value: frozenset(),
    DiscoveryJobSourceStatus.PARSE_ERROR.value: frozenset(),
}

# ── Status classification sets ────────────────────────────────────────────────

#: Terminal statuses that count as "completed successfully" for progress
SOURCE_SUCCESS_STATUSES: frozenset[str] = frozenset({
    DiscoveryJobSourceStatus.SUCCESS.value,
})

#: Terminal statuses that count as "failed" for progress
SOURCE_FAILURE_STATUSES: frozenset[str] = frozenset({
    DiscoveryJobSourceStatus.FAILED.value,
    DiscoveryJobSourceStatus.EXHAUSTED.value,
    DiscoveryJobSourceStatus.TIMEOUT.value,
    DiscoveryJobSourceStatus.PARSE_ERROR.value,
})

#: All terminal statuses — job finalization triggers when all sources reach one of these
SOURCE_TERMINAL_STATUSES: frozenset[str] = (
    SOURCE_SUCCESS_STATUSES | SOURCE_FAILURE_STATUSES | frozenset({
        DiscoveryJobSourceStatus.SKIPPED.value,
    })
)

#: Active (in-flight) statuses — sources that are currently being worked on
SOURCE_ACTIVE_STATUSES: frozenset[str] = frozenset({
    DiscoveryJobSourceStatus.QUEUED.value,
    DiscoveryJobSourceStatus.RUNNING.value,
    DiscoveryJobSourceStatus.FETCHING.value,
    DiscoveryJobSourceStatus.PARSING.value,
    DiscoveryJobSourceStatus.NORMALIZING.value,
    DiscoveryJobSourceStatus.RATE_LIMITED.value,
    DiscoveryJobSourceStatus.BLOCKED.value,
})

#: All job terminal statuses
JOB_TERMINAL_STATUSES: frozenset[str] = frozenset({
    DiscoveryJobStatus.COMPLETED.value,
    DiscoveryJobStatus.PARTIAL.value,
    DiscoveryJobStatus.FAILED.value,
    DiscoveryJobStatus.CANCELLED.value,
})


# ── Validation functions ──────────────────────────────────────────────────────


def validate_job_transition(current: str, target: str, strict: bool = False) -> bool:
    """
    Check whether a job status transition is valid.

    Args:
        current: Current job status string.
        target:  Target job status string.
        strict:  If True, raise InvalidTransitionError on failure.
                 If False, return bool.

    Returns:
        True if transition is valid.

    Raises:
        InvalidTransitionError: If strict=True and transition is invalid.
    """
    allowed = _JOB_TRANSITIONS.get(current, frozenset())
    valid = target in allowed
    if not valid and strict:
        raise InvalidTransitionError(
            f"Invalid job transition: {current!r} → {target!r}. "
            f"Allowed from {current!r}: {sorted(allowed) or 'none (terminal)'}"
        )
    return valid


def validate_source_transition(current: str, target: str, strict: bool = False) -> bool:
    """
    Check whether a source status transition is valid.

    Args:
        current: Current source status string.
        target:  Target source status string.
        strict:  If True, raise InvalidTransitionError on failure.
                 If False, return bool.
    """
    allowed = _SOURCE_TRANSITIONS.get(current, frozenset())
    valid = target in allowed
    if not valid and strict:
        raise InvalidTransitionError(
            f"Invalid source transition: {current!r} → {target!r}. "
            f"Allowed from {current!r}: {sorted(allowed) or 'none (terminal)'}"
        )
    return valid


def is_source_terminal(status: str) -> bool:
    return status in SOURCE_TERMINAL_STATUSES


def is_source_active(status: str) -> bool:
    return status in SOURCE_ACTIVE_STATUSES


def is_job_terminal(status: str) -> bool:
    return status in JOB_TERMINAL_STATUSES
