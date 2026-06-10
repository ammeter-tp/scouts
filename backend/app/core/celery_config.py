"""
Scouts — Celery Worker Specialization & Deployment Guide

This module provides:
  1. Worker group definitions mapping queue sets to recommended concurrency
  2. Worker startup command templates for production deployments
  3. Load isolation policies documented in code
  4. Health check and introspection helpers for operational visibility

────────────────────────────────────────────────────────────────────────────────
WORKER GROUPS
────────────────────────────────────────────────────────────────────────────────

  Group A — Online / Database Search   (latency-critical)
    Queues:  database_search_q
    Workers: 4 (or autoscale 2-8)
    Profile: low-latency, small tasks, never blocked by heavy work

  Group B — Discovery Orchestration    (coordination)
    Queues:  discovery_q
    Workers: 4
    Profile: lightweight; fan-out job tasks

  Group C — Network Fetch              (I/O-bound)
    Queues:  fetch_q
    Workers: 16  (gevent pool recommended for I/O parallelism)
    Profile: network I/O heavy; may block; rate-limited per domain

  Group D — Browser Fetch              (browser process pool)
    Queues:  browser_fetch_q
    Workers: 2  (solo or prefork with low concurrency)
    Profile: Playwright/browser; high memory; strict isolation

  Group E — Parse + Normalize          (CPU-light + DB-bound)
    Queues:  parse_q, normalize_q
    Workers: 8
    Profile: artifact parsing + canonical merge

  Group F — Verification               (mixed I/O + DB)
    Queues:  verification_q
    Workers: 8
    Profile: email/phone/social verification; bounded external calls

  Group G — AI / Analysis              (LLM-backed; may be GPU)
    Queues:  analysis_q
    Workers: 2  (GPU workers; expensive)
    Profile: Ollama or external LLM; slow; strictly isolated

  Group H — Export                     (file generation)
    Queues:  export_q
    Workers: 4
    Profile: file I/O; bounded; cannot preempt online work

  Group I — Dataset / Batch Import     (best-effort)
    Queues:  dataset_import_q
    Workers: 4
    Profile: chunked CSV/JSON processing; isolated from live discovery

  Group J — Read Model Projection      (DB-bound)
    Queues:  read_model_q
    Workers: 8
    Profile: upsert-heavy; idempotent; can run in parallel safely

  Group K — Maintenance / Rebuild      (admin / best-effort)
    Queues:  maintenance_q
    Workers: 2
    Profile: bulk rebuilds, backfills; lowest priority

────────────────────────────────────────────────────────────────────────────────
STARTUP COMMAND TEMPLATES (docker/compose/kubernetes)
────────────────────────────────────────────────────────────────────────────────

  # Group A — Online
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=database_search_q \\
      --concurrency=4 \\
      --prefetch-multiplier=1 \\
      --hostname=online@%h \\
      --loglevel=info

  # Group B — Discovery orchestration
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=discovery_q \\
      --concurrency=4 \\
      --prefetch-multiplier=1 \\
      --hostname=discovery@%h \\
      --loglevel=info

  # Group C — Network fetch (gevent pool for I/O concurrency)
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=fetch_q \\
      --pool=gevent \\
      --concurrency=16 \\
      --prefetch-multiplier=2 \\
      --hostname=fetch@%h \\
      --loglevel=info

  # Group D — Browser fetch (solo; requires playwright installed)
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=browser_fetch_q \\
      --pool=solo \\
      --concurrency=1 \\
      --hostname=browser@%h \\
      --loglevel=info

  # Group E — Parse + Normalize
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=parse_q,normalize_q \\
      --concurrency=8 \\
      --prefetch-multiplier=1 \\
      --hostname=process@%h \\
      --loglevel=info

  # Group F — Verification
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=verification_q \\
      --concurrency=8 \\
      --prefetch-multiplier=1 \\
      --hostname=verify@%h \\
      --loglevel=info

  # Group G — AI / Analysis (low concurrency; may be GPU node)
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=analysis_q \\
      --concurrency=2 \\
      --prefetch-multiplier=1 \\
      --hostname=analysis@%h \\
      --loglevel=info

  # Group H — Export
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=export_q \\
      --concurrency=4 \\
      --prefetch-multiplier=1 \\
      --hostname=export@%h \\
      --loglevel=info

  # Group I — Dataset import
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=dataset_import_q \\
      --concurrency=4 \\
      --prefetch-multiplier=1 \\
      --hostname=dataset@%h \\
      --loglevel=info

  # Group J — Read model projection
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=read_model_q \\
      --concurrency=8 \\
      --prefetch-multiplier=2 \\
      --hostname=readmodel@%h \\
      --loglevel=info

  # Group K — Maintenance / rebuild
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=maintenance_q \\
      --concurrency=2 \\
      --prefetch-multiplier=1 \\
      --hostname=maintenance@%h \\
      --loglevel=info

  # Development — all queues on one worker (NEVER use in production)
  celery -A app.workers.celery_app.celery_app worker \\
      --queues=celery,database_search_q,discovery_q,fetch_q,browser_fetch_q, \\
               parse_q,normalize_q,verification_q,analysis_q,export_q, \\
               dataset_import_q,read_model_q,maintenance_q \\
      --concurrency=4 \\
      --hostname=dev@%h \\
      --loglevel=debug

  # Celery Beat (scheduler — only one instance)
  celery -A app.workers.celery_app.celery_app beat \\
      --loglevel=info

────────────────────────────────────────────────────────────────────────────────
LOAD ISOLATION POLICY
────────────────────────────────────────────────────────────────────────────────

  Policy     │ Queues                   │ Guarantee
  ───────────┼──────────────────────────┼───────────────────────────────────────
  LOW        │ database_search_q        │ NEVER preempted by anything else
  LATENCY    │ discovery_q              │ No heavy tasks can land here
  ───────────┼──────────────────────────┼───────────────────────────────────────
  MEDIUM     │ fetch_q, parse_q,        │ Background but must complete in SLA
  BACKGROUND │ normalize_q,             │ (seconds to minutes)
             │ verification_q           │
  ───────────┼──────────────────────────┼───────────────────────────────────────
  HEAVY      │ analysis_q, export_q,    │ Best-effort; isolated from online/
  BACKGROUND │ read_model_q             │ discovery paths
  ───────────┼──────────────────────────┼───────────────────────────────────────
  BATCH      │ dataset_import_q,        │ Lowest priority; never interfere with
  MAINTENANCE│ maintenance_q            │ production traffic

────────────────────────────────────────────────────────────────────────────────
BACKPRESSURE GUARDS
────────────────────────────────────────────────────────────────────────────────

  1. Fetch fan-out is bounded:
     run_discovery_source dispatches at most MAX_SOURCES_PER_JOB tasks per job.
     Each execute_fetch_request handles ONE URL — no unbounded fan-out.

  2. Dataset chunk size is bounded (DEFAULT_CHUNK_SIZE = 200 rows):
     start_dataset_import_job splits into bounded chunks.
     One giant task cannot block dataset_import_q for hours.

  3. Read model rebuild is chunked (REBUILD_CHUNK_SIZE = 100 companies):
     rebuild_company_read_models dispatches N batch tasks, not one monolithic task.
     Routes to maintenance_q to avoid blocking read_model_q.

  4. Browser queue isolation:
     browser_fetch_q is served ONLY by browser workers (Group D).
     Normal fetch tasks cannot accidentally overflow into browser workers.

  5. Maintenance is lowest-priority:
     All bulk rebuild / backfill work goes to maintenance_q.
     maintenance_q workers never process latency-sensitive tasks.
"""
from __future__ import annotations

from app.core.queues import (
    ALL_QUEUES,
    BATCH_QUEUES,
    EXPORT_QUEUES,
    FETCH_QUEUES,
    LATENCY_SENSITIVE_QUEUES,
    MAINTENANCE_QUEUES,
    ONLINE_QUEUES,
    ORCHESTRATION_QUEUES,
    PROCESS_QUEUES,
    PROJECTION_QUEUES,
    TRUST_QUEUES,
    AI_QUEUES,
)


# ── Worker group definitions ──────────────────────────────────────────────────
# These are used for documentation and tooling, not runtime routing.
# Actual routing is configured in celery_app.py.

WORKER_GROUPS: dict[str, dict] = {
    "online": {
        "description": "User-facing / database search — latency-critical",
        "queues": ONLINE_QUEUES,
        "recommended_concurrency": 4,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "online",
    },
    "discovery": {
        "description": "Discovery orchestration — lightweight coordination",
        "queues": ORCHESTRATION_QUEUES,
        "recommended_concurrency": 4,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "discovery",
    },
    "fetch": {
        "description": "Network fetch — I/O-bound HTTP execution",
        "queues": (FETCH_QUEUES[0],),  # fetch_q only; browser_fetch_q is separate
        "recommended_concurrency": 16,
        "pool": "gevent",
        "prefetch_multiplier": 2,
        "hostname_prefix": "fetch",
    },
    "browser_fetch": {
        "description": "Browser fetch — requires playwright/browser processes",
        "queues": (FETCH_QUEUES[1],),  # browser_fetch_q
        "recommended_concurrency": 2,
        "pool": "solo",
        "prefetch_multiplier": 1,
        "hostname_prefix": "browser",
    },
    "process": {
        "description": "Parse + Normalize — artifact parsing + canonical merge",
        "queues": PROCESS_QUEUES,
        "recommended_concurrency": 8,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "process",
    },
    "verification": {
        "description": "Verification — email/phone/social checks",
        "queues": TRUST_QUEUES,
        "recommended_concurrency": 8,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "verify",
    },
    "analysis": {
        "description": "AI / Analysis — LLM-backed analysis; may be GPU",
        "queues": AI_QUEUES,
        "recommended_concurrency": 2,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "analysis",
    },
    "export": {
        "description": "Export — file generation + storage writes",
        "queues": EXPORT_QUEUES,
        "recommended_concurrency": 4,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "export",
    },
    "dataset_import": {
        "description": "Dataset / batch import — open data ingestion",
        "queues": BATCH_QUEUES,
        "recommended_concurrency": 4,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "dataset",
    },
    "read_model": {
        "description": "Read model projection — denormalized serving layer",
        "queues": PROJECTION_QUEUES,
        "recommended_concurrency": 8,
        "pool": "prefork",
        "prefetch_multiplier": 2,
        "hostname_prefix": "readmodel",
    },
    "maintenance": {
        "description": "Maintenance / rebuild / admin — lowest priority",
        "queues": MAINTENANCE_QUEUES,
        "recommended_concurrency": 2,
        "pool": "prefork",
        "prefetch_multiplier": 1,
        "hostname_prefix": "maintenance",
    },
}


# ── Introspection helpers ─────────────────────────────────────────────────────


def get_worker_group_for_queue(queue_name: str) -> str | None:
    """Return the worker group name that should serve a given queue."""
    for group_name, cfg in WORKER_GROUPS.items():
        if queue_name in cfg["queues"]:
            return group_name
    return None


def get_startup_command(group_name: str, app_module: str = "app.workers.celery_app.celery_app") -> str:
    """Generate a celery worker startup command for a worker group."""
    cfg = WORKER_GROUPS.get(group_name)
    if not cfg:
        raise ValueError(f"Unknown worker group: {group_name!r}")
    queues = ",".join(cfg["queues"])
    concurrency = cfg["recommended_concurrency"]
    pool = cfg["pool"]
    prefix = cfg["hostname_prefix"]
    prefetch = cfg["prefetch_multiplier"]
    return (
        f"celery -A {app_module} worker "
        f"--queues={queues} "
        f"--pool={pool} "
        f"--concurrency={concurrency} "
        f"--prefetch-multiplier={prefetch} "
        f"--hostname={prefix}@%h "
        f"--loglevel=info"
    )


def print_startup_guide() -> None:
    """Print all worker startup commands to stdout — useful in dev/ops."""
    print("=" * 72)
    print("Scouts — Celery Worker Startup Guide")
    print("=" * 72)
    for group_name, cfg in WORKER_GROUPS.items():
        print(f"\n# {cfg['description']}")
        print(get_startup_command(group_name))
    print("\n# Celery Beat (scheduler — one instance only)")
    print("celery -A app.workers.celery_app.celery_app beat --loglevel=info")
    print("=" * 72)


if __name__ == "__main__":
    print_startup_guide()
