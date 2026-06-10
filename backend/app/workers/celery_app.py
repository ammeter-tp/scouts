"""
Scouts — Celery Application & Queue Topology

Single source of configuration for all async workers.

Queue topology is defined in app.core.queues (constants).
Task base classes and retry policies are in app.core.task_bases.
Worker specialization guide is in app.core.celery_config.

Design principles:
  - Every task must be routed explicitly via task_routes — no accidental
    default-queue fallback for production workloads
  - Online/user-facing tasks have the strictest isolation guarantee
  - Heavy batch/AI/export tasks cannot preempt lighter workloads
  - All queue names are imported from app.core.queues constants
  - Backward-compatible legacy queue names are preserved as aliases
"""
from celery import Celery
from kombu import Exchange, Queue

from app.core.config import settings
from app.core.queues import (
    Q_ANALYSIS,
    Q_BROWSER_FETCH,
    Q_DATABASE_SEARCH,
    Q_DATASET_IMPORT,
    Q_DEFAULT,
    Q_DISCOVERY,
    Q_EXPORT,
    Q_FETCH,
    Q_MAINTENANCE,
    Q_NORMALIZE,
    Q_PARSE,
    Q_READ_MODEL,
    Q_VERIFICATION,
    LEGACY_ALIASES,
)

celery_app = Celery(
    "scouts",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=[
        # Legacy search path (pre-discovery v2)
        "app.workers.search_tasks",
        "app.workers.enrichment_tasks",
        "app.workers.analysis_tasks",
        "app.workers.export_tasks",
        # Discovery subsystem
        "app.discovery.workers.discovery_tasks",
        # Fetch Layer
        "app.discovery.fetch.tasks",
        "app.discovery.fetch.browser_tasks",
        # Parse / Normalize / Merge pipeline
        "app.discovery.merge.tasks",
        # Verification Layer
        "app.discovery.verification.tasks",
        # Dataset / Open Data Ingestion
        "app.discovery.datasets.tasks",
        # Read Models & Speed Layer
        "app.read_models.tasks",
    ],
)

# ── Exchanges ─────────────────────────────────────────────────────────────────

_default_exchange = Exchange(Q_DEFAULT, type="direct")
_scouts_exchange = Exchange("scouts", type="direct")


# ── Queue definitions ─────────────────────────────────────────────────────────
# Each queue maps to a routing_key of the same name for direct routing.
# Worker groups subscribe to one or more queues (see app/core/celery_config.py).

def _q(name: str, exchange: Exchange | None = None) -> Queue:
    ex = exchange or _scouts_exchange
    return Queue(name, ex, routing_key=name)


_primary_queues: tuple[Queue, ...] = (
    # Default Celery queue — catch-all (dev only; no production task targets this)
    Queue(Q_DEFAULT, _default_exchange, routing_key=Q_DEFAULT),

    # ── Online / user-facing ──────────────────────────────────────────────────
    # MUST remain free from heavy background tasks.
    # Latency target: < 200 ms
    _q(Q_DATABASE_SEARCH),

    # ── Discovery orchestration ───────────────────────────────────────────────
    # Lightweight job management. Latency target: < 5 s
    _q(Q_DISCOVERY),

    # ── Network fetch ─────────────────────────────────────────────────────────
    # I/O-bound HTTP execution. Latency target: < 30 s per request
    _q(Q_FETCH),

    # ── Browser fetch ─────────────────────────────────────────────────────────
    # Requires browser/playwright processes. Start with 0 workers until
    # Phase 2 browser automation is implemented.
    _q(Q_BROWSER_FETCH),

    # ── Parse / Normalize ─────────────────────────────────────────────────────
    # CPU-light parsing + DB-bound canonical merge
    _q(Q_PARSE),
    _q(Q_NORMALIZE),

    # ── Verification ──────────────────────────────────────────────────────────
    # Mixed I/O + DB. Email/phone/social validation.
    _q(Q_VERIFICATION),

    # ── AI / Analysis ─────────────────────────────────────────────────────────
    # LLM-backed analysis. May be GPU workers. Isolated from all lighter work.
    _q(Q_ANALYSIS),

    # ── Export / Delivery ─────────────────────────────────────────────────────
    # File generation, storage writes. Bounded time; isolated.
    _q(Q_EXPORT),

    # ── Dataset / Batch Import ────────────────────────────────────────────────
    # Open data ingestion. Best-effort. Cannot preempt live discovery.
    _q(Q_DATASET_IMPORT),

    # ── Read Model Projection ─────────────────────────────────────────────────
    # Denormalized serving layer refresh. DB-bound, safe to retry.
    _q(Q_READ_MODEL),

    # ── Maintenance / Admin ───────────────────────────────────────────────────
    # Bulk rebuilds, backfills, admin ops. Slowest; chunked only.
    _q(Q_MAINTENANCE),
)

# ── Legacy alias queues ───────────────────────────────────────────────────────
# Backward compatibility — persisted task messages from before queue rename
# are still routed correctly. These queues share the routing_key of their
# target primary queue.

_legacy_queues: tuple[Queue, ...] = tuple(
    Queue(old_name, _scouts_exchange, routing_key=new_name)
    for old_name, new_name in LEGACY_ALIASES.items()
)

# ── Task routes ───────────────────────────────────────────────────────────────
# Explicit mapping from task name → queue.
# Every task that should not fall back to default queue is listed here.

_task_routes: dict[str, dict[str, str]] = {
    # ── Discovery orchestration ───────────────────────────────────────────────
    "discovery.start_discovery_job":                {"queue": Q_DISCOVERY},
    "discovery.run_discovery_source":               {"queue": Q_FETCH},
    "discovery.normalize_discovery_candidates":     {"queue": Q_NORMALIZE},
    "discovery.trigger_verification":               {"queue": Q_VERIFICATION},
    "discovery.refresh_discovery_job_status":       {"queue": Q_DISCOVERY},
    "discovery.watchdog_check_stuck_jobs":          {"queue": Q_DISCOVERY},

    # ── Fetch layer ───────────────────────────────────────────────────────────
    "fetch.execute_fetch_request":                  {"queue": Q_FETCH},
    "fetch.process_fetch_artifact":                 {"queue": Q_PARSE},
    "fetch.finalize_crawl_run_if_ready":            {"queue": Q_FETCH},
    "fetch.execute_browser_fetch_request":          {"queue": Q_BROWSER_FETCH},

    # ── Parse / Normalize / Merge ─────────────────────────────────────────────
    "merge.persist_parsed_candidates":              {"queue": Q_PARSE},
    "merge.normalize_and_merge_parsed_company":     {"queue": Q_NORMALIZE},

    # ── Verification ──────────────────────────────────────────────────────────
    "verification.verify_email_contact":                      {"queue": Q_VERIFICATION},
    "verification.verify_phone_contact":                      {"queue": Q_VERIFICATION},
    "verification.verify_social_link":                        {"queue": Q_VERIFICATION},
    "verification.refresh_verification_summary":              {"queue": Q_VERIFICATION},
    "verification.dispatch_verification_for_parsed_company":  {"queue": Q_VERIFICATION},

    # ── Dataset import ────────────────────────────────────────────────────────
    "dataset.start_dataset_import_job":             {"queue": Q_DATASET_IMPORT},
    "dataset.process_dataset_chunk":                {"queue": Q_DATASET_IMPORT},
    "dataset.finalize_dataset_import_job":          {"queue": Q_DATASET_IMPORT},

    # ── Read model projection ─────────────────────────────────────────────────
    "read_model.refresh_company_read_model":        {"queue": Q_READ_MODEL},
    "read_model.refresh_company_read_model_batch":  {"queue": Q_READ_MODEL},
    "read_model.rebuild_company_read_models":       {"queue": Q_MAINTENANCE},

    # ── AI / Analysis ─────────────────────────────────────────────────────────
    "analysis_job":                                 {"queue": Q_ANALYSIS},

    # ── Export ────────────────────────────────────────────────────────────────
    "export_job":                                   {"queue": Q_EXPORT},

    # ── Enrichment (scoring + enrichment combined) ────────────────────────────
    "enrichment_job":                               {"queue": Q_ANALYSIS},

    # ── Legacy search path ────────────────────────────────────────────────────
    "search_job":                                   {"queue": Q_DISCOVERY},
}

# ── Celery configuration ──────────────────────────────────────────────────────

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,

    # ── Queue topology ────────────────────────────────────────────────────────
    task_queues=_primary_queues + _legacy_queues,

    # ── Task routing ──────────────────────────────────────────────────────────
    task_routes=_task_routes,

    # ── Default queue ─────────────────────────────────────────────────────────
    # Should never be hit by named production tasks.
    # Exists as a safety net for unrouted tasks (dev/test only).
    task_default_queue=Q_DEFAULT,

    # ── Acking / reliability ──────────────────────────────────────────────────
    # acks_late=True is set per-task on heavy/critical tasks.
    # task_acks_late is intentionally NOT set globally to avoid issues with
    # lightweight/fast tasks that don't need redelivery on crash.
    task_reject_on_worker_lost=True,

    # ── Prefetch tuning ───────────────────────────────────────────────────────
    # Low prefetch multiplier: prevents one worker from hoarding tasks.
    # Critical for I/O-bound (fetch) and slow (analysis) queues.
    # Per-worker overrides are set in celery_config.py startup templates.
    worker_prefetch_multiplier=1,

    # ── Result TTL ────────────────────────────────────────────────────────────
    # Keep task results for 1 hour. Sufficient for polling / debugging.
    result_expires=3600,

    # ── Visibility timeout ────────────────────────────────────────────────────
    # Must be > longest soft_time_limit across all tasks.
    # Analysis tasks can run up to 300s; add buffer.
    broker_transport_options={"visibility_timeout": 7200},  # 2 hours

    # ── Task time limits (global fallback) ────────────────────────────────────
    # Per-task limits in base classes take precedence.
    # These are the absolute hard limits as safety net.
    task_time_limit=3600,
    task_soft_time_limit=3540,

    # ── Celery Beat schedule ──────────────────────────────────────────────────
    beat_schedule={
        "discovery-watchdog": {
            "task": "discovery.watchdog_check_stuck_jobs",
            "schedule": 300.0,  # every 5 minutes
            "options": {"queue": Q_DISCOVERY},
        },
        "read-model-full-rebuild-daily": {
            "task": "read_model.rebuild_company_read_models",
            "schedule": 86400.0,  # every 24 hours
            "options": {"queue": Q_MAINTENANCE},
        },
    },
)
