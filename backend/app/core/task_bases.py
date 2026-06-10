"""
Scouts — Task Base Classes & Retry Policies

Provides differentiated retry behavior for each workload category.

Design:
  - Each base class sets category-appropriate defaults (max_retries,
    default_retry_delay, time_limit, acks_late)
  - Tasks inherit from the appropriate base via `base=` kwarg on @celery_app.task
  - Base classes also add structured logging helpers for operational visibility
  - Retry helpers distinguish transient vs terminal failures

Retry policy summary by workload:

┌──────────────────┬──────────┬───────────────┬───────────────────────────────┐
│  Category        │ retries  │ delay (s)     │  Notes                        │
├──────────────────┼──────────┼───────────────┼───────────────────────────────┤
│  Online/search   │  1       │  5            │  Fail fast; do not queue up   │
│  Discovery orch  │  3       │  15           │  Orchestration bugs visible   │
│  Fetch           │  4       │  30 (exp.)    │  Transient network issues     │
│  Browser fetch   │  2       │  60           │  Heavier; fewer retries       │
│  Parse           │  1       │  10           │  Parser bugs → terminal fast  │
│  Normalize       │  2       │  15           │  DB transient ok; logic → stop│
│  Verification    │  3       │  20           │  External DNS/HTTP may retry  │
│  Analysis        │  2       │  30           │  LLM instability; bounded     │
│  Export          │  2       │  20           │  Storage/file failures        │
│  Dataset import  │  3       │  30           │  Chunk-level retry            │
│  Read model      │  3       │  10           │  Projection is always safe    │
│  Maintenance     │  2       │  60           │  Slow; long between retries   │
└──────────────────┴──────────┴───────────────┴───────────────────────────────┘

Usage:
    from app.core.task_bases import BaseFetchTask

    @celery_app.task(
        name="fetch.execute_fetch_request",
        base=BaseFetchTask,
        ...
    )
    def execute_fetch_request(self, ...):
        ...

Structured logging:
  All base classes inject the task category into log records.
  Use self.log_start(), self.log_done(), self.log_retry(), self.log_fail()
  for consistent operational visibility.

TODO Phase 2: add Prometheus/OpenTelemetry spans in on_failure / on_retry
TODO Phase 2: add task correlation ID tracking for cross-task tracing
"""
from __future__ import annotations

import logging
import time
from typing import Any

from celery import Task
from celery.utils.log import get_task_logger

from app.core.queues import (
    Q_ANALYSIS,
    Q_DATABASE_SEARCH,
    Q_DATASET_IMPORT,
    Q_DISCOVERY,
    Q_EXPORT,
    Q_FETCH,
    Q_BROWSER_FETCH,
    Q_MAINTENANCE,
    Q_NORMALIZE,
    Q_PARSE,
    Q_READ_MODEL,
    Q_VERIFICATION,
)

logger = logging.getLogger(__name__)


# ── Helpers ───────────────────────────────────────────────────────────────────


def _exponential_delay(base: float, retries: int, cap: float = 300.0) -> float:
    """Compute exponential backoff: base * 2^retries, capped at `cap` seconds."""
    return min(base * (2 ** retries), cap)


def _is_transient(exc: Exception) -> bool:
    """Heuristic: is this exception likely transient (worth retrying)?"""
    transient_types = (
        ConnectionError,
        TimeoutError,
        OSError,
    )
    transient_messages = (
        "timeout", "timed out", "connection reset", "broken pipe",
        "connection refused", "temporarily unavailable",
    )
    if isinstance(exc, transient_types):
        return True
    msg = str(exc).lower()
    return any(t in msg for t in transient_messages)


# ── Base task mixin ───────────────────────────────────────────────────────────


class _ScoutsTaskMixin:
    """
    Mixin providing structured logging and retry helpers for all Scout tasks.
    Injected via base class inheritance on celery Task subclasses.
    """

    # Subclasses set these
    workload_category: str = "generic"
    queue_name: str = "celery"

    # ── Logging helpers ───────────────────────────────────────────────────────

    def log_start(self: Any, context: str = "", **extra: Any) -> None:
        task_logger = get_task_logger(self.__module__)
        task_logger.info(
            "task_start: cat=%s task=%s id=%s %s",
            self.workload_category, self.name, self.request.id, context,
            extra=extra,
        )

    def log_done(self: Any, context: str = "", **extra: Any) -> None:
        task_logger = get_task_logger(self.__module__)
        task_logger.info(
            "task_done: cat=%s task=%s id=%s %s",
            self.workload_category, self.name, self.request.id, context,
            extra=extra,
        )

    def log_retry(self: Any, exc: Exception, countdown: float, **extra: Any) -> None:
        task_logger = get_task_logger(self.__module__)
        task_logger.warning(
            "task_retry: cat=%s task=%s id=%s retries=%d countdown=%.1fs exc=%s",
            self.workload_category, self.name, self.request.id,
            self.request.retries, countdown, exc,
            extra=extra,
        )

    def log_fail(self: Any, exc: Exception, terminal: bool = False, **extra: Any) -> None:
        task_logger = get_task_logger(self.__module__)
        level = logging.ERROR if terminal else logging.WARNING
        task_logger.log(
            level,
            "task_fail: cat=%s task=%s id=%s terminal=%s exc=%s",
            self.workload_category, self.name, self.request.id, terminal, exc,
            extra=extra,
        )

    # ── Retry helpers ─────────────────────────────────────────────────────────

    def retry_transient(
        self: Any,
        exc: Exception,
        base_delay: float | None = None,
        force: bool = False,
    ) -> None:
        """
        Retry if the exception looks transient, otherwise log and return.

        force=True retries regardless of exception type.
        Raises celery MaxRetriesExceededError if retries exhausted.
        """
        if not (force or _is_transient(exc)):
            self.log_fail(exc, terminal=True)
            return

        retries = self.request.retries
        delay = base_delay or getattr(self, "_base_retry_delay", 15.0)
        exp_delay = _exponential_delay(delay, retries)

        self.log_retry(exc, exp_delay)
        raise self.retry(exc=exc, countdown=exp_delay)

    def on_failure(
        self: Any,
        exc: Exception,
        task_id: str,
        args: tuple,
        kwargs: dict,
        einfo: Any,
    ) -> None:
        """Hook called when a task exhausts all retries or raises without retry."""
        task_logger = get_task_logger(self.__module__)
        task_logger.error(
            "task_terminal_failure: cat=%s task=%s id=%s exc=%s",
            self.workload_category, self.name, task_id, exc,
        )
        # TODO Phase 2: emit failure metric (category, task_name)
        # TODO Phase 2: send alert for critical workload categories

    def on_retry(
        self: Any,
        exc: Exception,
        task_id: str,
        args: tuple,
        kwargs: dict,
        einfo: Any,
    ) -> None:
        task_logger = get_task_logger(self.__module__)
        task_logger.warning(
            "task_retrying: cat=%s task=%s id=%s attempt=%d exc=%s",
            self.workload_category, self.name, task_id,
            self.request.retries, exc,
        )
        # TODO Phase 2: emit retry metric


# ── Concrete base task classes ────────────────────────────────────────────────


class BaseOnlineTask(_ScoutsTaskMixin, Task):
    """
    User-facing / database-search tasks.
    Fail fast — do not queue up retried work on latency-sensitive paths.
    """
    abstract = True
    workload_category = "online"
    queue_name = Q_DATABASE_SEARCH
    max_retries = 1
    default_retry_delay = 5
    acks_late = False
    time_limit = 30
    soft_time_limit = 25
    _base_retry_delay = 5.0


class BaseDiscoveryTask(_ScoutsTaskMixin, Task):
    """
    Discovery orchestration tasks (lightweight coordination).
    Modest retries — orchestration bugs should be visible quickly.
    """
    abstract = True
    workload_category = "discovery"
    queue_name = Q_DISCOVERY
    max_retries = 3
    default_retry_delay = 15
    acks_late = True
    time_limit = 180
    soft_time_limit = 150
    _base_retry_delay = 15.0


class BaseFetchTask(_ScoutsTaskMixin, Task):
    """
    HTTP/network fetch tasks.
    More retries with exponential backoff — transient network errors are common.
    """
    abstract = True
    workload_category = "fetch"
    queue_name = Q_FETCH
    max_retries = 4
    default_retry_delay = 30
    acks_late = True
    time_limit = 120
    soft_time_limit = 100
    _base_retry_delay = 30.0


class BaseBrowserFetchTask(_ScoutsTaskMixin, Task):
    """
    Browser-based fetch tasks.
    Fewer retries (browser crashes are heavy) with longer delay.
    """
    abstract = True
    workload_category = "browser_fetch"
    queue_name = Q_BROWSER_FETCH
    max_retries = 2
    default_retry_delay = 60
    acks_late = True
    time_limit = 300
    soft_time_limit = 270
    _base_retry_delay = 60.0


class BaseParseTask(_ScoutsTaskMixin, Task):
    """
    Parse tasks — convert raw artifacts to structured candidates.
    Minimal retries: parser bugs must not spin forever.
    Transient read/storage failures may retry once.
    """
    abstract = True
    workload_category = "parse"
    queue_name = Q_PARSE
    max_retries = 1
    default_retry_delay = 10
    acks_late = True
    time_limit = 120
    soft_time_limit = 100
    _base_retry_delay = 10.0


class BaseNormalizeTask(_ScoutsTaskMixin, Task):
    """
    Normalization / canonical merge tasks.
    Very limited retries: deterministic logic errors should fail terminally.
    DB transient errors may retry.
    """
    abstract = True
    workload_category = "normalize"
    queue_name = Q_NORMALIZE
    max_retries = 2
    default_retry_delay = 15
    acks_late = True
    time_limit = 120
    soft_time_limit = 100
    _base_retry_delay = 15.0


class BaseVerificationTask(_ScoutsTaskMixin, Task):
    """
    Email/phone/social verification tasks.
    Bounded retries — DNS/HTTP timeouts are transient;
    invalid input values should NOT retry.
    """
    abstract = True
    workload_category = "verification"
    queue_name = Q_VERIFICATION
    max_retries = 3
    default_retry_delay = 20
    acks_late = True
    time_limit = 60
    soft_time_limit = 50
    _base_retry_delay = 20.0


class BaseAnalysisTask(_ScoutsTaskMixin, Task):
    """
    AI / LLM analysis tasks.
    Bounded retries with longer delay — LLM instability is common.
    Prevent analysis backlog from poisoning the system.
    """
    abstract = True
    workload_category = "analysis"
    queue_name = Q_ANALYSIS
    max_retries = 2
    default_retry_delay = 30
    acks_late = True
    time_limit = 300
    soft_time_limit = 270
    _base_retry_delay = 30.0


class BaseExportTask(_ScoutsTaskMixin, Task):
    """
    Export / file generation tasks.
    Bounded retries — storage and file-write failures may be transient.
    """
    abstract = True
    workload_category = "export"
    queue_name = Q_EXPORT
    max_retries = 2
    default_retry_delay = 20
    acks_late = True
    time_limit = 300
    soft_time_limit = 270
    _base_retry_delay = 20.0


class BaseDatasetImportTask(_ScoutsTaskMixin, Task):
    """
    Dataset / batch import tasks.
    Chunk-level retries are bounded.
    Row-level bad data must not trigger whole-job infinite retry.
    """
    abstract = True
    workload_category = "dataset_import"
    queue_name = Q_DATASET_IMPORT
    max_retries = 3
    default_retry_delay = 30
    acks_late = True
    time_limit = 3600
    soft_time_limit = 3540
    _base_retry_delay = 30.0


class BaseReadModelTask(_ScoutsTaskMixin, Task):
    """
    Read model projection tasks.
    Projection is always safe to retry — idempotent upserts.
    """
    abstract = True
    workload_category = "read_model"
    queue_name = Q_READ_MODEL
    max_retries = 3
    default_retry_delay = 10
    acks_late = True
    time_limit = 300
    soft_time_limit = 270
    _base_retry_delay = 10.0


class BaseMaintenanceTask(_ScoutsTaskMixin, Task):
    """
    Maintenance / rebuild / admin tasks.
    Slow, best-effort. Long delay between retries.
    Chunked execution required — no monolithic tasks.
    """
    abstract = True
    workload_category = "maintenance"
    queue_name = Q_MAINTENANCE
    max_retries = 2
    default_retry_delay = 60
    acks_late = True
    time_limit = 1800
    soft_time_limit = 1740
    _base_retry_delay = 60.0


# ── Registry for introspection ────────────────────────────────────────────────

WORKLOAD_BASE_CLASSES: dict[str, type] = {
    "online":         BaseOnlineTask,
    "discovery":      BaseDiscoveryTask,
    "fetch":          BaseFetchTask,
    "browser_fetch":  BaseBrowserFetchTask,
    "parse":          BaseParseTask,
    "normalize":      BaseNormalizeTask,
    "verification":   BaseVerificationTask,
    "analysis":       BaseAnalysisTask,
    "export":         BaseExportTask,
    "dataset_import": BaseDatasetImportTask,
    "read_model":     BaseReadModelTask,
    "maintenance":    BaseMaintenanceTask,
}
