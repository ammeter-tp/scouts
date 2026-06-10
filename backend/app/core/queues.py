"""
Scouts — Formal Celery Queue Topology

Single source of truth for all queue names.
Import these constants everywhere — never use bare string literals for queue names.

Queue classification by workload class:

┌────────────────────────────────────────────────────────────────────────────┐
│  WORKLOAD CLASS    │  QUEUES                          │  LATENCY TARGET     │
├────────────────────────────────────────────────────────────────────────────┤
│  Online / user-    │  database_search_q               │  < 200 ms           │
│  facing            │                                  │                     │
├────────────────────────────────────────────────────────────────────────────┤
│  Orchestration     │  discovery_q                     │  < 5 s              │
│  (lightweight)     │                                  │                     │
├────────────────────────────────────────────────────────────────────────────┤
│  Network I/O       │  fetch_q                         │  < 30 s per req     │
│                    │  browser_fetch_q                 │  < 120 s per req    │
├────────────────────────────────────────────────────────────────────────────┤
│  Parse / Normalize │  parse_q                         │  < 15 s             │
│                    │  normalize_q                     │  < 15 s             │
├────────────────────────────────────────────────────────────────────────────┤
│  Trust / Signal    │  verification_q                  │  < 60 s             │
├────────────────────────────────────────────────────────────────────────────┤
│  AI / Analysis     │  analysis_q                      │  < 300 s            │
│  (LLM-backed)      │                                  │                     │
├────────────────────────────────────────────────────────────────────────────┤
│  Export / Delivery │  export_q                        │  < 120 s            │
├────────────────────────────────────────────────────────────────────────────┤
│  Batch / Ingestion │  dataset_import_q                │  best-effort        │
├────────────────────────────────────────────────────────────────────────────┤
│  Read model /      │  read_model_q                    │  < 30 s per company │
│  projection        │                                  │                     │
├────────────────────────────────────────────────────────────────────────────┤
│  Maintenance /     │  maintenance_q                   │  best-effort        │
│  Admin / Rebuild   │                                  │                     │
└────────────────────────────────────────────────────────────────────────────┘

Worker specialization model:
  Workers should be launched targeting one or more queues per group:

  Group A — online/search:
    celery worker -Q database_search_q --concurrency=4 --prefetch-multiplier=1

  Group B — discovery orchestration:
    celery worker -Q discovery_q --concurrency=4

  Group C — fetch (network I/O):
    celery worker -Q fetch_q --concurrency=16 -P gevent

  Group D — browser fetch (requires playwright/browser):
    celery worker -Q browser_fetch_q --concurrency=2 -P solo

  Group E — parse + normalize:
    celery worker -Q parse_q,normalize_q --concurrency=8

  Group F — verification:
    celery worker -Q verification_q --concurrency=8

  Group G — AI / analysis (GPU or LLM workers):
    celery worker -Q analysis_q --concurrency=2

  Group H — export:
    celery worker -Q export_q --concurrency=4

  Group I — batch / dataset:
    celery worker -Q dataset_import_q --concurrency=4

  Group J — read model projection:
    celery worker -Q read_model_q --concurrency=8

  Group K — maintenance / rebuild / admin:
    celery worker -Q maintenance_q --concurrency=2

  Dev / single-process (all queues):
    celery worker -Q celery,discovery_q,fetch_q,parse_q,normalize_q,
      verification_q,analysis_q,export_q,dataset_import_q,
      read_model_q,maintenance_q --concurrency=4

Backward compatibility:
  Legacy queue name strings are preserved as aliases in LEGACY_ALIASES.
  Tasks dispatched to old names are still routed correctly via the
  routing_key aliasing in celery_app.py task_queues.
"""
from __future__ import annotations

# ── Primary queue names ───────────────────────────────────────────────────────
# Use these constants everywhere in task definitions, apply_async calls, and
# beat_schedule entries. Never hardcode string literals.


# Online / user-facing — must never be blocked by heavy background work
Q_DATABASE_SEARCH = "database_search_q"

# Discovery orchestration — lightweight, ephemeral job coordination
Q_DISCOVERY = "discovery_q"

# Network I/O — HTTP fetching (I/O-bound, may block)
Q_FETCH = "fetch_q"

# Browser-based fetching — requires playwright/browser processes, isolated
Q_BROWSER_FETCH = "browser_fetch_q"

# Parsing — parse raw HTTP artifacts into structured candidates
Q_PARSE = "parse_q"

# Normalization / canonical merge — DB-bound, concurrent-safe
Q_NORMALIZE = "normalize_q"

# Verification — email/phone/social verification (mixed I/O + DB)
Q_VERIFICATION = "verification_q"

# AI / Analysis — LLM or ML inference; may be GPU-backed
Q_ANALYSIS = "analysis_q"

# Export / Delivery — file generation, storage writes
Q_EXPORT = "export_q"

# Dataset / Batch import — open data ingestion, CSV/JSON processing
Q_DATASET_IMPORT = "dataset_import_q"

# Read model projection — denormalized serving layer refresh
Q_READ_MODEL = "read_model_q"

# Maintenance / Admin — bulk rebuilds, backfills, admin ops
Q_MAINTENANCE = "maintenance_q"

# Default Celery queue (used if no routing key matches — should be rare)
Q_DEFAULT = "celery"


# ── All primary queues ────────────────────────────────────────────────────────

ALL_QUEUES: tuple[str, ...] = (
    Q_DEFAULT,
    Q_DATABASE_SEARCH,
    Q_DISCOVERY,
    Q_FETCH,
    Q_BROWSER_FETCH,
    Q_PARSE,
    Q_NORMALIZE,
    Q_VERIFICATION,
    Q_ANALYSIS,
    Q_EXPORT,
    Q_DATASET_IMPORT,
    Q_READ_MODEL,
    Q_MAINTENANCE,
)


# ── Workload class groupings ──────────────────────────────────────────────────
# Convenient subsets for worker startup or policy decisions

ONLINE_QUEUES: tuple[str, ...] = (Q_DATABASE_SEARCH,)

ORCHESTRATION_QUEUES: tuple[str, ...] = (Q_DISCOVERY,)

FETCH_QUEUES: tuple[str, ...] = (Q_FETCH, Q_BROWSER_FETCH)

PROCESS_QUEUES: tuple[str, ...] = (Q_PARSE, Q_NORMALIZE)

TRUST_QUEUES: tuple[str, ...] = (Q_VERIFICATION,)

AI_QUEUES: tuple[str, ...] = (Q_ANALYSIS,)

EXPORT_QUEUES: tuple[str, ...] = (Q_EXPORT,)

BATCH_QUEUES: tuple[str, ...] = (Q_DATASET_IMPORT,)

PROJECTION_QUEUES: tuple[str, ...] = (Q_READ_MODEL,)

MAINTENANCE_QUEUES: tuple[str, ...] = (Q_MAINTENANCE,)

# Queues that must NEVER receive heavy background work
LATENCY_SENSITIVE_QUEUES: tuple[str, ...] = (Q_DATABASE_SEARCH, Q_DISCOVERY)


# ── Legacy queue name aliases ─────────────────────────────────────────────────
# Old names used in persisted tasks before queue rename.
# Kept in routing config for backward compatibility.

LEGACY_ALIASES: dict[str, str] = {
    "discovery":               Q_DISCOVERY,
    "fetch":                   Q_FETCH,
    "parse":                   Q_PARSE,
    "normalize":               Q_NORMALIZE,
    "verification":            Q_VERIFICATION,
    "browser_fetch":           Q_BROWSER_FETCH,
    "dataset_import":          Q_DATASET_IMPORT,
    "read_model_queue":        Q_READ_MODEL,
    "discovery.source.tasks":  Q_FETCH,
    "discovery.normalize.tasks": Q_NORMALIZE,
    "discovery.verification.trigger": Q_VERIFICATION,
    "discovery.watchdog":      Q_DISCOVERY,
}
