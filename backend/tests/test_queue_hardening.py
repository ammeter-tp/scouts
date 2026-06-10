"""
Queue Split & Worker Specialization — Test Suite

Covers:
- Queue name constants exist and are non-empty strings
- No duplicate queue names across topology
- Legacy alias mapping is complete and maps to valid primary queues
- All primary queues are present in celery_app.conf.task_queues
- Task routing: all major tasks route to intended queues (not default)
- Browser-required fetch routes to browser_fetch_q (isolation)
- Analysis tasks route to analysis_q (isolation from online/discovery)
- Export tasks route to export_q (isolation)
- Dataset import tasks route to dataset_import_q (isolation)
- Read model rebuild routes to maintenance_q (not read_model_q)
- Refresh tasks route to read_model_q
- Base task class attributes match workload expectations
- Retry policies differ by category
- Worker group definitions cover all primary queues
- Startup command generation is correct
- LATENCY_SENSITIVE_QUEUES never appear in heavy workload routing
- WorkloadBaseClass registry is complete
"""
from __future__ import annotations

import pytest


# ── Queue constant tests ──────────────────────────────────────────────────────


class TestQueueConstants:
    def test_all_queue_constants_are_strings(self):
        from app.core.queues import (
            Q_ANALYSIS, Q_BROWSER_FETCH, Q_DATABASE_SEARCH,
            Q_DATASET_IMPORT, Q_DEFAULT, Q_DISCOVERY, Q_EXPORT,
            Q_FETCH, Q_MAINTENANCE, Q_NORMALIZE, Q_PARSE,
            Q_READ_MODEL, Q_VERIFICATION,
        )
        for q in (
            Q_ANALYSIS, Q_BROWSER_FETCH, Q_DATABASE_SEARCH,
            Q_DATASET_IMPORT, Q_DEFAULT, Q_DISCOVERY, Q_EXPORT,
            Q_FETCH, Q_MAINTENANCE, Q_NORMALIZE, Q_PARSE,
            Q_READ_MODEL, Q_VERIFICATION,
        ):
            assert isinstance(q, str) and len(q) > 0

    def test_all_queues_tuple_has_no_duplicates(self):
        from app.core.queues import ALL_QUEUES
        assert len(ALL_QUEUES) == len(set(ALL_QUEUES)), "Duplicate queue names found"

    def test_all_queues_contains_all_constants(self):
        from app.core.queues import (
            ALL_QUEUES,
            Q_ANALYSIS, Q_BROWSER_FETCH, Q_DATABASE_SEARCH,
            Q_DATASET_IMPORT, Q_DEFAULT, Q_DISCOVERY, Q_EXPORT,
            Q_FETCH, Q_MAINTENANCE, Q_NORMALIZE, Q_PARSE,
            Q_READ_MODEL, Q_VERIFICATION,
        )
        for q in (
            Q_ANALYSIS, Q_BROWSER_FETCH, Q_DATABASE_SEARCH,
            Q_DATASET_IMPORT, Q_DEFAULT, Q_DISCOVERY, Q_EXPORT,
            Q_FETCH, Q_MAINTENANCE, Q_NORMALIZE, Q_PARSE,
            Q_READ_MODEL, Q_VERIFICATION,
        ):
            assert q in ALL_QUEUES, f"{q} not in ALL_QUEUES"

    def test_legacy_aliases_map_to_valid_primary_queues(self):
        from app.core.queues import ALL_QUEUES, LEGACY_ALIASES
        for old_name, new_name in LEGACY_ALIASES.items():
            assert new_name in ALL_QUEUES, (
                f"Legacy alias {old_name!r} → {new_name!r} is not a valid primary queue"
            )

    def test_workload_groupings_are_subsets_of_all_queues(self):
        from app.core.queues import (
            ALL_QUEUES,
            ONLINE_QUEUES, ORCHESTRATION_QUEUES, FETCH_QUEUES, PROCESS_QUEUES,
            TRUST_QUEUES, AI_QUEUES, EXPORT_QUEUES, BATCH_QUEUES,
            PROJECTION_QUEUES, MAINTENANCE_QUEUES, LATENCY_SENSITIVE_QUEUES,
        )
        for group in (
            ONLINE_QUEUES, ORCHESTRATION_QUEUES, FETCH_QUEUES, PROCESS_QUEUES,
            TRUST_QUEUES, AI_QUEUES, EXPORT_QUEUES, BATCH_QUEUES,
            PROJECTION_QUEUES, MAINTENANCE_QUEUES, LATENCY_SENSITIVE_QUEUES,
        ):
            for q in group:
                assert q in ALL_QUEUES, f"{q} in group but not in ALL_QUEUES"

    def test_latency_sensitive_queues_excludes_heavy_workloads(self):
        from app.core.queues import (
            LATENCY_SENSITIVE_QUEUES,
            Q_ANALYSIS, Q_EXPORT, Q_DATASET_IMPORT, Q_MAINTENANCE,
        )
        for heavy in (Q_ANALYSIS, Q_EXPORT, Q_DATASET_IMPORT, Q_MAINTENANCE):
            assert heavy not in LATENCY_SENSITIVE_QUEUES, (
                f"{heavy} should NOT be in LATENCY_SENSITIVE_QUEUES"
            )


# ── Celery app queue configuration tests ─────────────────────────────────────


class TestCeleryQueueConfiguration:
    def _get_configured_queue_names(self) -> set[str]:
        from app.workers.celery_app import celery_app
        return {q.name for q in celery_app.conf.task_queues}

    def test_all_primary_queues_are_configured(self):
        from app.core.queues import ALL_QUEUES
        configured = self._get_configured_queue_names()
        for q in ALL_QUEUES:
            assert q in configured, f"Primary queue {q!r} not in celery_app.conf.task_queues"

    def test_legacy_queues_are_configured(self):
        from app.core.queues import LEGACY_ALIASES
        configured = self._get_configured_queue_names()
        for old_name in LEGACY_ALIASES:
            assert old_name in configured, (
                f"Legacy alias queue {old_name!r} not in celery_app.conf.task_queues"
            )

    def test_task_routes_uses_queue_constants(self):
        """No task route should point to a queue not in ALL_QUEUES."""
        from app.workers.celery_app import celery_app
        from app.core.queues import ALL_QUEUES
        routes = celery_app.conf.task_routes or {}
        for task_name, cfg in routes.items():
            q = cfg.get("queue")
            if q:
                assert q in ALL_QUEUES, (
                    f"Task {task_name!r} routes to unknown queue {q!r}"
                )

    def test_no_task_routes_to_latency_sensitive_queue_for_heavy_tasks(self):
        """Heavy tasks must not route to latency-sensitive queues."""
        from app.workers.celery_app import celery_app
        from app.core.queues import LATENCY_SENSITIVE_QUEUES

        heavy_task_prefixes = (
            "analysis", "export", "dataset", "read_model.rebuild",
        )
        routes = celery_app.conf.task_routes or {}
        for task_name, cfg in routes.items():
            q = cfg.get("queue")
            if q and q in LATENCY_SENSITIVE_QUEUES:
                for prefix in heavy_task_prefixes:
                    assert not task_name.startswith(prefix), (
                        f"Heavy task {task_name!r} routes to latency-sensitive queue {q!r}"
                    )

    def test_default_queue_is_q_default(self):
        from app.workers.celery_app import celery_app
        from app.core.queues import Q_DEFAULT
        assert celery_app.conf.task_default_queue == Q_DEFAULT

    def test_prefetch_multiplier_is_low(self):
        from app.workers.celery_app import celery_app
        assert celery_app.conf.worker_prefetch_multiplier <= 2

    def test_reject_on_worker_lost_is_true(self):
        from app.workers.celery_app import celery_app
        assert celery_app.conf.task_reject_on_worker_lost is True


# ── Task routing tests ────────────────────────────────────────────────────────


class TestTaskRouting:
    def _route_for(self, task_name: str) -> str | None:
        from app.workers.celery_app import celery_app
        routes = celery_app.conf.task_routes or {}
        cfg = routes.get(task_name)
        return cfg.get("queue") if cfg else None

    def test_discovery_tasks_route_to_discovery_q(self):
        from app.core.queues import Q_DISCOVERY
        for task in (
            "discovery.start_discovery_job",
            "discovery.refresh_discovery_job_status",
            "discovery.watchdog_check_stuck_jobs",
        ):
            assert self._route_for(task) == Q_DISCOVERY, (
                f"{task} should route to {Q_DISCOVERY}"
            )

    def test_fetch_tasks_route_to_fetch_q(self):
        from app.core.queues import Q_FETCH
        for task in (
            "fetch.execute_fetch_request",
            "fetch.finalize_crawl_run_if_ready",
        ):
            assert self._route_for(task) == Q_FETCH

    def test_browser_fetch_routes_to_browser_fetch_q(self):
        from app.core.queues import Q_BROWSER_FETCH
        assert self._route_for("fetch.execute_browser_fetch_request") == Q_BROWSER_FETCH

    def test_browser_fetch_NOT_in_fetch_q(self):
        from app.core.queues import Q_FETCH
        assert self._route_for("fetch.execute_browser_fetch_request") != Q_FETCH, (
            "Browser fetch must be isolated from standard fetch_q"
        )

    def test_parse_tasks_route_to_parse_q(self):
        from app.core.queues import Q_PARSE
        assert self._route_for("fetch.process_fetch_artifact") == Q_PARSE
        assert self._route_for("merge.persist_parsed_candidates") == Q_PARSE

    def test_normalize_tasks_route_to_normalize_q(self):
        from app.core.queues import Q_NORMALIZE
        assert self._route_for("merge.normalize_and_merge_parsed_company") == Q_NORMALIZE

    def test_verification_tasks_route_to_verification_q(self):
        from app.core.queues import Q_VERIFICATION
        for task in (
            "verification.verify_email_contact",
            "verification.verify_phone_contact",
            "verification.verify_social_link",
            "verification.refresh_verification_summary",
            "verification.dispatch_verification_for_parsed_company",
        ):
            assert self._route_for(task) == Q_VERIFICATION

    def test_analysis_job_routes_to_analysis_q(self):
        from app.core.queues import Q_ANALYSIS
        assert self._route_for("analysis_job") == Q_ANALYSIS

    def test_analysis_NOT_in_discovery_or_fetch_q(self):
        from app.core.queues import Q_DISCOVERY, Q_FETCH
        q = self._route_for("analysis_job")
        assert q not in (Q_DISCOVERY, Q_FETCH), (
            "Analysis job must be isolated from discovery/fetch queues"
        )

    def test_export_job_routes_to_export_q(self):
        from app.core.queues import Q_EXPORT
        assert self._route_for("export_job") == Q_EXPORT

    def test_dataset_tasks_route_to_dataset_import_q(self):
        from app.core.queues import Q_DATASET_IMPORT
        for task in (
            "dataset.start_dataset_import_job",
            "dataset.process_dataset_chunk",
            "dataset.finalize_dataset_import_job",
        ):
            assert self._route_for(task) == Q_DATASET_IMPORT

    def test_dataset_NOT_in_fetch_or_normalize_q(self):
        from app.core.queues import Q_FETCH, Q_NORMALIZE
        for task in (
            "dataset.start_dataset_import_job",
            "dataset.process_dataset_chunk",
        ):
            q = self._route_for(task)
            assert q not in (Q_FETCH, Q_NORMALIZE), (
                f"Dataset task {task} must be isolated from fetch/normalize queues"
            )

    def test_read_model_refresh_routes_to_read_model_q(self):
        from app.core.queues import Q_READ_MODEL
        for task in (
            "read_model.refresh_company_read_model",
            "read_model.refresh_company_read_model_batch",
        ):
            assert self._route_for(task) == Q_READ_MODEL

    def test_read_model_rebuild_routes_to_maintenance_q(self):
        from app.core.queues import Q_MAINTENANCE
        assert self._route_for("read_model.rebuild_company_read_models") == Q_MAINTENANCE, (
            "Full rebuild must go to maintenance_q, not read_model_q, "
            "to avoid blocking projection tasks"
        )

    def test_no_task_route_uses_bare_string_instead_of_constant(self):
        """All task routes should point to known queue names (no typos)."""
        from app.workers.celery_app import celery_app
        from app.core.queues import ALL_QUEUES
        routes = celery_app.conf.task_routes or {}
        for task_name, cfg in routes.items():
            q = cfg.get("queue")
            if q:
                assert q in ALL_QUEUES, (
                    f"Task {task_name!r} → unknown queue {q!r} (typo or missing constant?)"
                )


# ── Base task class / retry policy tests ─────────────────────────────────────


class TestBaseTaskClasses:
    def test_all_base_classes_are_abstract(self):
        from app.core.task_bases import (
            BaseOnlineTask, BaseDiscoveryTask, BaseFetchTask,
            BaseBrowserFetchTask, BaseParseTask, BaseNormalizeTask,
            BaseVerificationTask, BaseAnalysisTask, BaseExportTask,
            BaseDatasetImportTask, BaseReadModelTask, BaseMaintenanceTask,
        )
        for cls in (
            BaseOnlineTask, BaseDiscoveryTask, BaseFetchTask,
            BaseBrowserFetchTask, BaseParseTask, BaseNormalizeTask,
            BaseVerificationTask, BaseAnalysisTask, BaseExportTask,
            BaseDatasetImportTask, BaseReadModelTask, BaseMaintenanceTask,
        ):
            assert getattr(cls, "abstract", False), f"{cls.__name__} must be abstract=True"

    def test_retry_policies_differ_by_category(self):
        from app.core.task_bases import (
            BaseOnlineTask, BaseDiscoveryTask, BaseFetchTask,
            BaseAnalysisTask, BaseMaintenanceTask, BaseNormalizeTask,
            BaseParseTask, BaseVerificationTask,
        )
        # Online must have fewest retries (fail fast)
        assert BaseOnlineTask.max_retries <= BaseDiscoveryTask.max_retries
        # Fetch can have more retries than parse (network transient > parse bugs)
        assert BaseFetchTask.max_retries >= BaseParseTask.max_retries
        # Verification allows retries for transient DNS/HTTP
        assert BaseVerificationTask.max_retries >= 2
        # Maintenance has the longest delay
        assert BaseMaintenanceTask.default_retry_delay >= BaseDiscoveryTask.default_retry_delay
        # Analysis is bounded (prevent LLM backlog poisoning)
        assert BaseAnalysisTask.max_retries <= 3

    def test_fetch_has_higher_time_limit_than_online(self):
        from app.core.task_bases import BaseOnlineTask, BaseFetchTask
        assert BaseFetchTask.time_limit > BaseOnlineTask.time_limit

    def test_maintenance_has_highest_time_limit(self):
        from app.core.task_bases import (
            BaseMaintenanceTask, BaseFetchTask, BaseAnalysisTask,
        )
        assert BaseMaintenanceTask.time_limit >= BaseAnalysisTask.time_limit
        assert BaseMaintenanceTask.time_limit >= BaseFetchTask.time_limit

    def test_browser_fetch_has_higher_delay_than_normal_fetch(self):
        from app.core.task_bases import BaseFetchTask, BaseBrowserFetchTask
        assert BaseBrowserFetchTask.default_retry_delay >= BaseFetchTask.default_retry_delay

    def test_normalize_max_retries_is_very_limited(self):
        from app.core.task_bases import BaseNormalizeTask
        assert BaseNormalizeTask.max_retries <= 2, (
            "Normalize/merge is deterministic; too many retries indicates bad data, not transience"
        )

    def test_parse_max_retries_is_minimal(self):
        from app.core.task_bases import BaseParseTask
        assert BaseParseTask.max_retries <= 1, (
            "Parse errors are usually parser bugs — should not retry endlessly"
        )

    def test_workload_base_class_registry_is_complete(self):
        from app.core.task_bases import WORKLOAD_BASE_CLASSES
        expected_categories = {
            "online", "discovery", "fetch", "browser_fetch", "parse",
            "normalize", "verification", "analysis", "export",
            "dataset_import", "read_model", "maintenance",
        }
        assert set(WORKLOAD_BASE_CLASSES.keys()) == expected_categories

    def test_base_classes_have_queue_name_attribute(self):
        from app.core.task_bases import WORKLOAD_BASE_CLASSES
        from app.core.queues import ALL_QUEUES
        for category, cls in WORKLOAD_BASE_CLASSES.items():
            q = getattr(cls, "queue_name", None)
            assert q is not None, f"{cls.__name__} missing queue_name"
            assert q in ALL_QUEUES, (
                f"{cls.__name__}.queue_name={q!r} not in ALL_QUEUES"
            )

    def test_all_base_classes_have_workload_category(self):
        from app.core.task_bases import WORKLOAD_BASE_CLASSES
        for category, cls in WORKLOAD_BASE_CLASSES.items():
            assert hasattr(cls, "workload_category"), f"{cls.__name__} missing workload_category"
            assert cls.workload_category == category


# ── Worker specialization config tests ───────────────────────────────────────


class TestWorkerSpecializationConfig:
    def test_all_primary_queues_covered_by_worker_groups(self):
        from app.core.celery_config import WORKER_GROUPS
        from app.core.queues import ALL_QUEUES, Q_DEFAULT
        all_group_queues: set[str] = set()
        for cfg in WORKER_GROUPS.values():
            all_group_queues.update(cfg["queues"])
        # Every primary queue except Q_DEFAULT (catch-all) should be in a group
        for q in ALL_QUEUES:
            if q == Q_DEFAULT:
                continue
            assert q in all_group_queues, (
                f"Queue {q!r} not covered by any worker group in WORKER_GROUPS"
            )

    def test_worker_groups_have_required_fields(self):
        from app.core.celery_config import WORKER_GROUPS
        required = {"description", "queues", "recommended_concurrency", "pool", "hostname_prefix"}
        for group_name, cfg in WORKER_GROUPS.items():
            for field in required:
                assert field in cfg, f"Worker group {group_name!r} missing field {field!r}"

    def test_get_startup_command_produces_valid_string(self):
        from app.core.celery_config import get_startup_command, WORKER_GROUPS
        for group_name in WORKER_GROUPS:
            cmd = get_startup_command(group_name)
            assert "celery" in cmd
            assert "--queues=" in cmd
            assert "--concurrency=" in cmd
            assert "--hostname=" in cmd

    def test_get_startup_command_raises_for_unknown_group(self):
        from app.core.celery_config import get_startup_command
        with pytest.raises(ValueError, match="Unknown worker group"):
            get_startup_command("nonexistent_group")

    def test_get_worker_group_for_queue(self):
        from app.core.celery_config import get_worker_group_for_queue
        from app.core.queues import Q_BROWSER_FETCH, Q_ANALYSIS, Q_MAINTENANCE
        assert get_worker_group_for_queue(Q_BROWSER_FETCH) == "browser_fetch"
        assert get_worker_group_for_queue(Q_ANALYSIS) == "analysis"
        assert get_worker_group_for_queue(Q_MAINTENANCE) == "maintenance"

    def test_get_worker_group_returns_none_for_unknown_queue(self):
        from app.core.celery_config import get_worker_group_for_queue
        assert get_worker_group_for_queue("nonexistent_q") is None

    def test_browser_and_fetch_are_separate_worker_groups(self):
        from app.core.celery_config import get_worker_group_for_queue
        from app.core.queues import Q_FETCH, Q_BROWSER_FETCH
        fetch_group = get_worker_group_for_queue(Q_FETCH)
        browser_group = get_worker_group_for_queue(Q_BROWSER_FETCH)
        assert fetch_group != browser_group, (
            "browser_fetch_q and fetch_q must be served by different worker groups"
        )

    def test_latency_sensitive_queues_have_low_concurrency_recommendation(self):
        from app.core.celery_config import WORKER_GROUPS
        from app.core.queues import LATENCY_SENSITIVE_QUEUES
        for group_name, cfg in WORKER_GROUPS.items():
            if any(q in LATENCY_SENSITIVE_QUEUES for q in cfg["queues"]):
                # Latency-sensitive workers should not be configured for huge concurrency
                assert cfg["recommended_concurrency"] <= 8, (
                    f"Worker group {group_name!r} serves latency-sensitive queues "
                    f"but has high concurrency={cfg['recommended_concurrency']}"
                )

    def test_maintenance_has_lowest_concurrency(self):
        from app.core.celery_config import WORKER_GROUPS
        maintenance_concurrency = WORKER_GROUPS["maintenance"]["recommended_concurrency"]
        for group_name, cfg in WORKER_GROUPS.items():
            if group_name not in ("browser_fetch", "analysis"):
                # These are also intentionally low
                assert cfg["recommended_concurrency"] >= maintenance_concurrency or group_name in (
                    "browser_fetch", "analysis", "maintenance"
                )


# ── Backpressure / isolation tests ────────────────────────────────────────────


class TestLoadIsolation:
    def test_beat_schedule_routes_watchdog_to_discovery_q(self):
        from app.workers.celery_app import celery_app
        from app.core.queues import Q_DISCOVERY
        beat = celery_app.conf.beat_schedule
        watchdog = beat.get("discovery-watchdog", {})
        assert watchdog.get("options", {}).get("queue") == Q_DISCOVERY

    def test_beat_schedule_routes_rebuild_to_maintenance_q(self):
        from app.workers.celery_app import celery_app
        from app.core.queues import Q_MAINTENANCE
        beat = celery_app.conf.beat_schedule
        rebuild = beat.get("read-model-full-rebuild-daily", {})
        assert rebuild.get("options", {}).get("queue") == Q_MAINTENANCE

    def test_visibility_timeout_covers_longest_task(self):
        from app.workers.celery_app import celery_app
        from app.core.task_bases import BaseMaintenanceTask
        transport_opts = celery_app.conf.broker_transport_options or {}
        visibility_timeout = transport_opts.get("visibility_timeout", 0)
        # Must be greater than the longest task time limit
        assert visibility_timeout > BaseMaintenanceTask.time_limit

    def test_result_expires_is_set(self):
        from app.workers.celery_app import celery_app
        assert celery_app.conf.result_expires is not None
        assert celery_app.conf.result_expires > 0
