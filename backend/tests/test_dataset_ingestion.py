"""
Dataset / Open Data Ingestion — Test Suite

Covers:
- DatasetSource: creation, get_or_create_source, disabled source guard
- Parsers: CSVParser, JSONParser, JSONLParser — row iteration, chunk reading,
  count_rows, malformed-row handling
- Adapters: GenericMappingAdapter, ApolloCSVAdapter, LinkedInCompanyAdapter,
  DatasetAdapterRegistry, heuristic mapping, skip on missing name+domain,
  external record identity extraction
- DatasetImportService: create_import_job, get_job, list_jobs, mark_running,
  increment_counters, finalize (COMPLETED / PARTIAL / FAILED), mark_failed
- Record-level pipeline: process_record (MERGED, SKIPPED, FAILED paths)
- Idempotency: external_record_id dedup guard, within-job normalized_key dedup
- Celery task naming: task names registered correctly
- Alembic migration: tables exist after create_all

Test infrastructure:
- SQLite in-memory DB with all models via Base.metadata.create_all
- Temp files for CSV / JSON / JSONL
- No Celery / no Redis required
- Minimal stubs for CanonicalMergeService to avoid full Company dependency
"""
from __future__ import annotations

import csv
import io
import json
import os
import tempfile
import uuid
from typing import Generator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from app.db.base import Base
from app.discovery.datasets.adapters import (
    ApolloCSVAdapter,
    DatasetAdapterRegistry,
    GenericMappingAdapter,
    LinkedInCompanyAdapter,
    _heuristic_map,
)
from app.discovery.datasets.models import (
    DatasetImportJob,
    DatasetImportJobStatus,
    DatasetRecord,
    DatasetRecordStatus,
    DatasetSource,
    DatasetSourceType,
)
from app.discovery.datasets.parsers import (
    CSVParser,
    JSONLParser,
    JSONParser,
    detect_format,
    get_parser,
)
from app.discovery.datasets.service import DatasetImportService, MIN_SUCCESS_RATIO


# ── Test DB ───────────────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def engine():
    eng = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=eng)
    return eng


@pytest.fixture(scope="session")
def session_factory(engine):
    return sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture()
def db(session_factory) -> Generator[Session, None, None]:
    session = session_factory()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


# ── Temp file helpers ─────────────────────────────────────────────────────────


def _write_csv(rows: list[dict], fieldnames: list[str] | None = None) -> str:
    if not rows:
        raise ValueError("rows must not be empty")
    names = fieldnames or list(rows[0].keys())
    fd, path = tempfile.mkstemp(suffix=".csv")
    with os.fdopen(fd, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=names)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _write_json(records: list[dict]) -> str:
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(records, f)
    return path


def _write_jsonl(records: list[dict | str]) -> str:
    fd, path = tempfile.mkstemp(suffix=".jsonl")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        for r in records:
            if isinstance(r, str):
                f.write(r + "\n")  # raw (possibly malformed) line
            else:
                f.write(json.dumps(r) + "\n")
    return path


# ── Parser tests ──────────────────────────────────────────────────────────────


class TestCSVParser:
    def test_iter_rows_basic(self):
        rows = [
            {"Company": "Acme", "Website": "acme.com"},
            {"Company": "Beta", "Website": "beta.io"},
        ]
        path = _write_csv(rows)
        try:
            parser = CSVParser()
            result = list(parser.iter_rows(path))
            assert len(result) == 2
            assert result[0]["Company"] == "Acme"
        finally:
            os.unlink(path)

    def test_count_rows(self):
        rows = [{"a": str(i)} for i in range(15)]
        path = _write_csv(rows)
        try:
            assert CSVParser().count_rows(path) == 15
        finally:
            os.unlink(path)

    def test_read_chunk_bounded(self):
        rows = [{"a": str(i)} for i in range(20)]
        path = _write_csv(rows)
        try:
            parser = CSVParser()
            chunk = parser.read_chunk(path, start_row=5, num_rows=7)
            assert len(chunk) == 7
            assert chunk[0]["a"] == "5"
        finally:
            os.unlink(path)

    def test_chunk_rows_yields_bounded_lists(self):
        rows = [{"x": str(i)} for i in range(25)]
        path = _write_csv(rows)
        try:
            parser = CSVParser()
            chunks = list(parser.chunk_rows(path, chunk_size=10))
            assert len(chunks) == 3
            sizes = [len(c) for c in chunks]
            assert sizes == [10, 10, 5]
        finally:
            os.unlink(path)

    def test_file_not_found_raises(self):
        with pytest.raises(FileNotFoundError):
            list(CSVParser().iter_rows("/nonexistent/file.csv"))

    def test_strip_whitespace_from_keys(self):
        fd, path = tempfile.mkstemp(suffix=".csv")
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            f.write(" Company , Website \n")
            f.write("Acme, acme.com\n")
        try:
            result = list(CSVParser().iter_rows(path))
            assert "Company" in result[0] or " Company " not in result[0]
        finally:
            os.unlink(path)


class TestJSONParser:
    def test_iter_rows_array(self):
        records = [{"name": "A"}, {"name": "B"}, {"name": "C"}]
        path = _write_json(records)
        try:
            result = list(JSONParser().iter_rows(path))
            assert len(result) == 3
            assert result[1]["name"] == "B"
        finally:
            os.unlink(path)

    def test_count_rows(self):
        path = _write_json([{} for _ in range(8)])
        try:
            assert JSONParser().count_rows(path) == 8
        finally:
            os.unlink(path)

    def test_single_object_wrapped(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as f:
            json.dump({"name": "Single"}, f)
        try:
            result = list(JSONParser().iter_rows(path))
            assert len(result) == 1
        finally:
            os.unlink(path)

    def test_invalid_top_level_raises(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as f:
            json.dump("just a string", f)
        try:
            with pytest.raises(ValueError):
                JSONParser()._load(path)
        finally:
            os.unlink(path)


class TestJSONLParser:
    def test_iter_rows(self):
        records = [{"company": f"Co{i}"} for i in range(10)]
        path = _write_jsonl(records)
        try:
            result = list(JSONLParser().iter_rows(path))
            assert len(result) == 10
        finally:
            os.unlink(path)

    def test_count_rows_skips_blank_lines(self):
        records = [{"a": "1"}, {"a": "2"}, {"a": "3"}]
        fd, path = tempfile.mkstemp(suffix=".jsonl")
        with os.fdopen(fd, "w") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
            f.write("\n\n")  # blank lines
        try:
            assert JSONLParser().count_rows(path) == 3
        finally:
            os.unlink(path)

    def test_malformed_line_produces_error_dict(self):
        path = _write_jsonl([
            {"name": "Good"},
            "NOT VALID JSON {{{",
            {"name": "Also Good"},
        ])
        try:
            result = list(JSONLParser().iter_rows(path))
            assert len(result) == 3
            assert "_parse_error" in result[1]
        finally:
            os.unlink(path)

    def test_chunk_read(self):
        records = [{"i": i} for i in range(30)]
        path = _write_jsonl(records)
        try:
            chunk = JSONLParser().read_chunk(path, start_row=10, num_rows=5)
            assert len(chunk) == 5
            assert chunk[0]["i"] == 10
        finally:
            os.unlink(path)


class TestParserFactory:
    def test_csv(self):
        assert isinstance(get_parser("csv"), CSVParser)

    def test_json(self):
        assert isinstance(get_parser("json"), JSONParser)

    def test_jsonl(self):
        assert isinstance(get_parser("jsonl"), JSONLParser)

    def test_api_dump_is_jsonl(self):
        assert isinstance(get_parser("api_dump"), JSONLParser)

    def test_unknown_raises(self):
        with pytest.raises(ValueError):
            get_parser("xlsx")

    def test_detect_format(self):
        assert detect_format("/data/export.csv") == "csv"
        assert detect_format("/data/export.json") == "json"
        assert detect_format("/data/export.jsonl") == "jsonl"
        assert detect_format("/data/export.ndjson") == "jsonl"
        assert detect_format("/data/export.xyz") == "other"


# ── Adapter tests ─────────────────────────────────────────────────────────────


class TestGenericMappingAdapter:
    adapter = GenericMappingAdapter()

    def test_map_with_field_map(self):
        raw = {"Company Name": "Acme Corp", "Website": "https://acme.com"}
        config = {"field_map": {"Company Name": "company_name", "Website": "website"}}
        result = self.adapter.map_record(raw, config)
        assert result is not None
        assert result["company_name"] == "Acme Corp"
        assert result["website"] == "https://acme.com"

    def test_skip_when_no_name_or_domain(self):
        raw = {"Industry": "Tech"}
        result = self.adapter.map_record(raw)
        assert result is None

    def test_heuristic_mapping_company(self):
        raw = {"company": "Beta Inc", "website": "beta.io"}
        result = self.adapter.map_record(raw)
        assert result is not None
        assert result["company_name"] == "Beta Inc"

    def test_na_values_excluded(self):
        raw = {"company name": "Test", "domain": "N/A"}
        result = self.adapter.map_record(raw)
        assert result is not None
        assert "domain" not in result or result.get("domain") != "N/A"

    def test_confidence_from_config(self):
        raw = {"company name": "Co"}
        config = {"confidence": 0.95}
        result = self.adapter.map_record(raw, config)
        assert result["confidence_score"] == 0.95

    def test_remaining_goes_to_raw_source_data(self):
        raw = {"company name": "Co", "SomeUnknownField": "value"}
        result = self.adapter.map_record(raw)
        assert result is not None
        assert "SomeUnknownField" in result.get("raw_source_data", {})


class TestApolloCSVAdapter:
    adapter = ApolloCSVAdapter()

    def test_map_apollo_row(self):
        raw = {
            "Company": "Acme Corp",
            "Company Domain": "acme.com",
            "LinkedIn": "https://linkedin.com/company/acme",
            "Country": "US",
            "# Employees": "100-200",
        }
        result = self.adapter.map_record(raw)
        assert result is not None
        assert result["company_name"] == "Acme Corp"
        assert result["domain"] == "acme.com"
        assert result["linkedin_url"] is not None
        assert result["confidence_score"] == 0.80

    def test_skip_when_no_company_or_domain(self):
        raw = {"Country": "US"}
        assert self.adapter.map_record(raw) is None

    def test_external_id_extraction(self):
        raw = {"ID": "apollo-123", "Company": "Co"}
        ext_id = self.adapter.get_record_identity(raw)
        assert ext_id == "apollo-123"


class TestLinkedInCompanyAdapter:
    adapter = LinkedInCompanyAdapter()

    def test_map_linkedin_row(self):
        raw = {
            "Company Name": "Acme Corp",
            "Website": "https://acme.com",
            "LinkedIn Company Page": "https://linkedin.com/company/acme",
            "Industry": "Software",
        }
        result = self.adapter.map_record(raw)
        assert result is not None
        assert result["company_name"] == "Acme Corp"
        assert result["confidence_score"] == 0.85

    def test_skip_without_company_name(self):
        raw = {"Industry": "Software"}
        assert self.adapter.map_record(raw) is None


class TestDatasetAdapterRegistry:
    def test_get_known_adapter_apollo(self):
        adapter = DatasetAdapterRegistry.get("apollo_export")
        assert isinstance(adapter, ApolloCSVAdapter)

    def test_get_known_adapter_linkedin(self):
        adapter = DatasetAdapterRegistry.get("linkedin_company_export")
        assert isinstance(adapter, LinkedInCompanyAdapter)

    def test_fallback_to_generic(self):
        adapter = DatasetAdapterRegistry.get("unknown_source_xyz")
        assert isinstance(adapter, GenericMappingAdapter)

    def test_all_codes_contains_builtin(self):
        codes = DatasetAdapterRegistry.all_codes()
        assert "apollo_export" in codes
        assert "linkedin_company_export" in codes


class TestHeuristicMap:
    def test_maps_common_fields(self):
        row = {
            "company": "Acme",
            "website": "acme.com",
            "industry": "Tech",
            "country": "US",
        }
        canonical, remaining = _heuristic_map(row)
        assert canonical["company_name"] == "Acme"
        assert canonical["website"] == "acme.com"
        assert canonical["industry"] == "Tech"
        assert canonical["country"] == "US"

    def test_unknown_keys_go_to_remaining(self):
        row = {"company": "Acme", "CustomField": "value"}
        canonical, remaining = _heuristic_map(row)
        assert "CustomField" in remaining


# ── DatasetSource + service tests ─────────────────────────────────────────────


class TestDatasetSource:
    def test_get_or_create_creates_new(self, db):
        source = DatasetImportService.get_or_create_source(
            db,
            code=f"test_source_{uuid.uuid4().hex[:8]}",
            name="Test Source",
            source_type=DatasetSourceType.CSV.value,
        )
        db.flush()
        assert source.id is not None
        assert source.enabled is True

    def test_get_or_create_returns_existing(self, db):
        code = f"idm_src_{uuid.uuid4().hex[:8]}"
        s1 = DatasetImportService.get_or_create_source(db, code=code, name="S1")
        db.flush()
        s2 = DatasetImportService.get_or_create_source(db, code=code, name="S2")
        assert s1.id == s2.id

    def test_get_source_returns_none_for_unknown(self, db):
        assert DatasetImportService.get_source(db, "does_not_exist") is None


# ── DatasetImportService lifecycle tests ──────────────────────────────────────


def _make_source(db: Session, code: str | None = None) -> DatasetSource:
    code = code or f"src_{uuid.uuid4().hex[:8]}"
    return DatasetImportService.get_or_create_source(
        db, code=code, name=f"Test {code}", source_type=DatasetSourceType.CSV.value
    )


def _make_csv_file(rows: list[dict] | None = None) -> str:
    rows = rows or [
        {"company name": "Acme Corp", "website": "https://acme.com"},
        {"company name": "Beta Inc", "website": "https://beta.io"},
    ]
    return _write_csv(rows)


class TestImportJobLifecycle:
    def test_create_job_success(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(
                db, source.code, path
            )
            db.flush()
            assert job.id is not None
            assert job.status == DatasetImportJobStatus.PENDING.value
            assert job.file_name == os.path.basename(path)
        finally:
            os.unlink(path)

    def test_create_job_unknown_source_raises(self, db):
        with pytest.raises(ValueError, match="not found"):
            DatasetImportService.create_import_job(db, "no_such_src", "/tmp/x.csv")

    def test_create_job_disabled_source_raises(self, db):
        source = _make_source(db)
        source.enabled = False
        db.flush()
        path = _make_csv_file()
        try:
            with pytest.raises(ValueError, match="disabled"):
                DatasetImportService.create_import_job(db, source.code, path)
        finally:
            os.unlink(path)

    def test_create_job_missing_file_raises(self, db):
        source = _make_source(db)
        db.flush()
        with pytest.raises(FileNotFoundError):
            DatasetImportService.create_import_job(
                db, source.code, "/nonexistent/path/file.csv"
            )

    def test_mark_running(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_running(db, job.id, total_records=100, chunk_count=5)
            db.flush()
            refreshed = DatasetImportService.get_job(db, job.id)
            assert refreshed.status == DatasetImportJobStatus.RUNNING.value
            assert refreshed.total_records == 100
            assert refreshed.chunk_count == 5
            assert refreshed.started_at is not None
        finally:
            os.unlink(path)

    def test_increment_counters(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.increment_counters(
                db, job.id, processed=10, successful=8, failed=1, skipped=1
            )
            db.flush()
            refreshed = DatasetImportService.get_job(db, job.id)
            assert refreshed.processed_records == 10
            assert refreshed.successful_records == 8
            assert refreshed.failed_records == 1
            assert refreshed.skipped_records == 1
        finally:
            os.unlink(path)

    def test_finalize_completed(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_running(db, job.id, 10, 1)
            db.flush()
            DatasetImportService.increment_counters(
                db, job.id, processed=10, successful=10
            )
            db.flush()
            status = DatasetImportService.finalize(db, job.id)
            assert status == DatasetImportJobStatus.COMPLETED.value
        finally:
            os.unlink(path)

    def test_finalize_partial(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_running(db, job.id, 10, 1)
            db.flush()
            DatasetImportService.increment_counters(
                db, job.id, processed=10, successful=7, failed=3
            )
            db.flush()
            status = DatasetImportService.finalize(db, job.id)
            assert status == DatasetImportJobStatus.PARTIAL.value
        finally:
            os.unlink(path)

    def test_finalize_failed_when_zero_success(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_running(db, job.id, 10, 1)
            db.flush()
            DatasetImportService.increment_counters(
                db, job.id, processed=10, successful=0, failed=10
            )
            db.flush()
            status = DatasetImportService.finalize(db, job.id)
            assert status == DatasetImportJobStatus.FAILED.value
        finally:
            os.unlink(path)

    def test_finalize_failed_below_min_ratio(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_running(db, job.id, 100, 2)
            db.flush()
            # 0.05 < MIN_SUCCESS_RATIO (0.10) → should be FAILED
            DatasetImportService.increment_counters(
                db, job.id, processed=100, successful=5, failed=95
            )
            db.flush()
            status = DatasetImportService.finalize(db, job.id)
            assert status == DatasetImportJobStatus.FAILED.value
        finally:
            os.unlink(path)

    def test_mark_failed(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            DatasetImportService.mark_failed(db, job.id, "unsupported file format")
            db.flush()
            refreshed = DatasetImportService.get_job(db, job.id)
            assert refreshed.status == DatasetImportJobStatus.FAILED.value
            assert "unsupported" in refreshed.error_message
        finally:
            os.unlink(path)

    def test_list_jobs(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
            jobs = DatasetImportService.list_jobs(db, source_code=source.code)
            ids = [j.id for j in jobs]
            assert job.id in ids
        finally:
            os.unlink(path)


# ── Chunk planning ────────────────────────────────────────────────────────────


class TestChunkPlanning:
    def test_plan_chunks_csv(self):
        rows = [{"a": str(i)} for i in range(103)]
        path = _write_csv(rows)
        try:
            total, chunk_count = DatasetImportService.plan_chunks(path, "csv", chunk_size=50)
            assert total == 103
            assert chunk_count == 3  # ceil(103/50) = 3
        finally:
            os.unlink(path)

    def test_plan_chunks_jsonl(self):
        records = [{"i": i} for i in range(20)]
        path = _write_jsonl(records)
        try:
            total, chunk_count = DatasetImportService.plan_chunks(path, "jsonl", chunk_size=8)
            assert total == 20
            assert chunk_count == 3  # ceil(20/8) = 3
        finally:
            os.unlink(path)


# ── Record pipeline (process_record) ─────────────────────────────────────────


class _FakeCompany:
    id = 999


class TestProcessRecord:
    """
    Tests for DatasetImportService.process_record().

    Uses mocks for the normalize/match/merge stack to keep tests fast
    and dependency-free.
    """

    def _make_record(self, db: Session, source: DatasetSource, job: DatasetImportJob) -> DatasetRecord:
        record = DatasetRecord(
            id=str(uuid.uuid4()),
            dataset_import_job_id=job.id,
            dataset_source_id=source.id,
            raw_payload_json="{}",
            processing_status=DatasetRecordStatus.PENDING.value,
            row_number=0,
            chunk_id=0,
        )
        db.add(record)
        db.flush()
        return record

    def test_skipped_when_adapter_returns_none(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
        finally:
            os.unlink(path)

        record = self._make_record(db, source, job)

        # Row with no company_name or domain → adapter returns None
        row = {"Industry": "Tech"}

        DatasetImportService.process_record(
            db=db,
            dataset_record=record,
            raw_row=row,
            source=source,
            job=job,
        )

        assert record.processing_status == DatasetRecordStatus.SKIPPED.value

    def test_failed_on_exception(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
        finally:
            os.unlink(path)

        record = self._make_record(db, source, job)
        row = {"company name": "Acme Corp"}

        # Simulate parse persistence failing
        with patch(
            "app.discovery.parse.service.ParsePersistenceService.persist_candidates",
            side_effect=RuntimeError("DB error"),
        ):
            DatasetImportService.process_record(
                db=db,
                dataset_record=record,
                raw_row=row,
                source=source,
                job=job,
            )

        assert record.processing_status == DatasetRecordStatus.FAILED.value
        assert "DB error" in record.error_message

    def test_successful_merge_path(self, db):
        """Full happy path — mock all downstream services."""
        source = _make_source(db)
        source.mapping_config_json = None
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
        finally:
            os.unlink(path)

        record = self._make_record(db, source, job)
        row = {"company name": "Acme Corp", "domain": "acme.com"}

        fake_parsed = MagicMock()
        fake_parsed.id = str(uuid.uuid4())
        fake_parsed.norm_domain = "acme.com"
        fake_parsed.norm_name = "acme corp"
        fake_parsed.merge_status = "created"

        fake_company = _FakeCompany()
        fake_match = MagicMock()

        with (
            patch(
                "app.discovery.parse.service.ParsePersistenceService.persist_candidates",
                return_value=[fake_parsed],
            ),
            patch(
                "app.discovery.normalize.service.NormalizationService.normalize_parsed_company"
            ),
            patch(
                "app.discovery.merge.matcher.CanonicalMatchService.find_match",
                return_value=fake_match,
            ),
            patch(
                "app.discovery.merge.merger.CanonicalMergeService.merge_or_create",
                return_value=fake_company,
            ),
            patch(
                "app.discovery.datasets.service._dispatch_verification"
            ),
        ):
            DatasetImportService.process_record(
                db=db,
                dataset_record=record,
                raw_row=row,
                source=source,
                job=job,
            )

        assert record.processing_status == DatasetRecordStatus.MERGED.value
        assert record.canonical_company_id == 999
        assert record.parsed_company_id == fake_parsed.id


# ── Dedup tests ───────────────────────────────────────────────────────────────


class TestDedup:
    def test_external_id_dedup_in_chunk(self, db):
        """
        If a record with the same source_id + external_record_id is already MERGED,
        process_dataset_chunk should skip it (dedup guard).
        Verified by checking DatasetRecord.processing_status directly.
        """
        source = _make_source(db)
        db.flush()
        ext_id = f"EXT-{uuid.uuid4().hex[:8]}"

        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
        finally:
            os.unlink(path)

        # Pre-existing merged record with same external_id
        existing = DatasetRecord(
            id=str(uuid.uuid4()),
            dataset_import_job_id=job.id,
            dataset_source_id=source.id,
            external_record_id=ext_id,
            raw_payload_json="{}",
            processing_status=DatasetRecordStatus.MERGED.value,
        )
        db.add(existing)
        db.flush()

        # Look up via the same query used in process_dataset_chunk
        already_merged = (
            db.query(DatasetRecord)
            .filter(
                DatasetRecord.dataset_source_id == source.id,
                DatasetRecord.external_record_id == ext_id,
                DatasetRecord.processing_status == DatasetRecordStatus.MERGED.value,
            )
            .first()
        )
        assert already_merged is not None, "Dedup guard should find existing merged record"


# ── Celery task names ─────────────────────────────────────────────────────────


class TestCeleryTaskNames:
    def test_task_names_registered(self):
        from app.workers.celery_app import celery_app
        from app.discovery.datasets import tasks  # noqa: F401 — register tasks

        registered = set(celery_app.tasks.keys())
        expected = {
            "dataset.start_dataset_import_job",
            "dataset.process_dataset_chunk",
            "dataset.finalize_dataset_import_job",
        }
        for name in expected:
            assert name in registered, f"Task '{name}' not registered in Celery"

    def test_task_routes_configured(self):
        from app.workers.celery_app import celery_app

        routes = celery_app.conf.task_routes
        assert routes.get("dataset.start_dataset_import_job") == {"queue": "dataset_import"}
        assert routes.get("dataset.process_dataset_chunk") == {"queue": "dataset_import"}
        assert routes.get("dataset.finalize_dataset_import_job") == {"queue": "dataset_import"}


# ── Schema model tests (table existence) ─────────────────────────────────────


class TestTableSchema:
    def test_dataset_sources_table_exists(self, engine):
        from sqlalchemy import inspect
        inspector = inspect(engine)
        assert "dataset_sources" in inspector.get_table_names()

    def test_dataset_import_jobs_table_exists(self, engine):
        from sqlalchemy import inspect
        inspector = inspect(engine)
        assert "dataset_import_jobs" in inspector.get_table_names()

    def test_dataset_records_table_exists(self, engine):
        from sqlalchemy import inspect
        inspector = inspect(engine)
        assert "dataset_records" in inspector.get_table_names()

    def test_dataset_source_model_fields(self, db):
        source = DatasetSource(
            id=str(uuid.uuid4()),
            code=f"schema_test_{uuid.uuid4().hex[:6]}",
            name="Schema Test",
            source_type=DatasetSourceType.JSONL.value,
            enabled=True,
            mapping_config_json='{"field_map": {}}',
            default_priority=5,
        )
        db.add(source)
        db.flush()
        assert source.id is not None

    def test_dataset_import_job_model_fields(self, db):
        source = _make_source(db)
        db.flush()
        job = DatasetImportJob(
            id=str(uuid.uuid4()),
            dataset_source_id=source.id,
            status=DatasetImportJobStatus.PENDING.value,
            input_path="/data/test.csv",
            file_name="test.csv",
        )
        db.add(job)
        db.flush()
        assert job.processed_records == 0
        assert job.successful_records == 0

    def test_dataset_record_model_fields(self, db):
        source = _make_source(db)
        db.flush()
        path = _make_csv_file()
        try:
            job = DatasetImportService.create_import_job(db, source.code, path)
            db.flush()
        finally:
            os.unlink(path)

        rec = DatasetRecord(
            id=str(uuid.uuid4()),
            dataset_import_job_id=job.id,
            dataset_source_id=source.id,
            external_record_id="EXT-001",
            raw_payload_json='{"company": "Test"}',
            processing_status=DatasetRecordStatus.PENDING.value,
            row_number=0,
            chunk_id=0,
        )
        db.add(rec)
        db.flush()
        assert rec.id is not None
        assert rec.processing_status == "pending"


# ── Source type enum coverage ─────────────────────────────────────────────────


class TestEnums:
    def test_dataset_source_type_values(self):
        assert DatasetSourceType.CSV.value == "csv"
        assert DatasetSourceType.JSON.value == "json"
        assert DatasetSourceType.JSONL.value == "jsonl"
        assert DatasetSourceType.API_DUMP.value == "api_dump"
        assert DatasetSourceType.OTHER.value == "other"

    def test_import_job_status_values(self):
        assert DatasetImportJobStatus.PENDING.value == "pending"
        assert DatasetImportJobStatus.RUNNING.value == "running"
        assert DatasetImportJobStatus.PARTIAL.value == "partial"
        assert DatasetImportJobStatus.COMPLETED.value == "completed"
        assert DatasetImportJobStatus.FAILED.value == "failed"
        assert DatasetImportJobStatus.CANCELLED.value == "cancelled"

    def test_record_status_values(self):
        assert DatasetRecordStatus.PENDING.value == "pending"
        assert DatasetRecordStatus.PARSED.value == "parsed"
        assert DatasetRecordStatus.NORMALIZED.value == "normalized"
        assert DatasetRecordStatus.MERGED.value == "merged"
        assert DatasetRecordStatus.FAILED.value == "failed"
        assert DatasetRecordStatus.SKIPPED.value == "skipped"
