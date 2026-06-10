"""
Company Read Model Projector

Builds or refreshes company_read_models rows from canonical data.

Responsibilities:
  - Load canonical Company fields
  - Load VerificationSummary (if present)
  - Load CompanyScore (if present)
  - Aggregate Signal count + flags
  - Aggregate source count from DiscoveryJobResult
  - Build search_text for indexed text search
  - Upsert CompanyReadModel row

Design:
  - All methods are classmethods — inject Session per call
  - project_one(): single company projection (called from tasks/hooks)
  - project_batch(): batch of company_ids (used by rebuild tasks)
  - The projector READS from canonical tables and WRITES to read model only
  - Never writes to canonical tables

Idempotency:
  - project_one() is safe to call any number of times for same company_id
  - Upsert logic: SELECT + UPDATE if exists, INSERT if not

Staleness policy:
  - Projections are eventually consistent (seconds to minutes)
  - Missing read model row for a company means "not yet projected"
  - Online path falls back to canonical query if needed (handled in search_service)

TODO Phase 2: add last_projection_version / content_hash for skip-if-unchanged
TODO Phase 2: use PostgreSQL tsvector for full-text search
TODO Phase 2: emit metrics (projection_latency, projection_errors)
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Sequence

from sqlalchemy.orm import Session

from app.read_models.company_read_model import CompanyReadModel

logger = logging.getLogger(__name__)


class CompanyReadModelProjector:
    """
    Builds and refreshes CompanyReadModel rows from canonical write-side tables.
    Pure projection logic — no side effects on canonical data.
    """

    # ── Public API ────────────────────────────────────────────────────────────

    @classmethod
    def project_one(cls, db: Session, company_id: int) -> CompanyReadModel | None:
        """
        Build or refresh the read model row for a single company.

        Returns the updated CompanyReadModel, or None if company not found.
        """
        from app.models.company import Company

        company = db.query(Company).filter(Company.id == company_id).first()
        if not company:
            logger.warning(
                "read_model_project_skipped: company=%d not found", company_id
            )
            return None

        data = cls._build_projection(db, company)
        row = cls._upsert(db, company_id, data)

        logger.info(
            "read_model_refreshed: company=%d name=%s score=%s verified_email=%s",
            company_id,
            data.get("display_name", "(none)"),
            data.get("score"),
            data.get("has_verified_email"),
        )
        return row

    @classmethod
    def project_batch(
        cls, db: Session, company_ids: Sequence[int]
    ) -> dict[int, str]:
        """
        Project a batch of company IDs.

        Returns dict[company_id, status] where status is "ok", "skipped", or "failed".
        """
        results: dict[int, str] = {}
        for cid in company_ids:
            try:
                row = cls.project_one(db, cid)
                results[cid] = "ok" if row else "skipped"
            except Exception as exc:
                logger.warning(
                    "read_model_batch_fail: company=%d error=%s", cid, exc
                )
                results[cid] = "failed"
        return results

    # ── Projection builder ────────────────────────────────────────────────────

    @classmethod
    def _build_projection(cls, db: Session, company: "Company") -> dict:  # type: ignore[name-defined]
        from app.models.company import Company
        from app.models.score import CompanyScore
        from app.models.signal import Signal

        data: dict = {}

        # ── Canonical company fields ──────────────────────────────────────────
        data["display_name"] = company.name
        data["normalized_name"] = (company.name or "").lower().strip() or None
        data["domain"] = company.domain
        data["website"] = company.website
        data["description"] = company.description
        data["industry"] = company.industry
        data["country"] = company.country
        data["employee_range"] = company.company_size

        # location = city + country concatenation for display
        parts = [p for p in [company.city, company.country] if p]
        data["location"] = ", ".join(parts) if parts else None

        # ── Score ─────────────────────────────────────────────────────────────
        score_row = (
            db.query(CompanyScore)
            .filter(CompanyScore.company_id == company.id)
            .first()
        )
        if score_row:
            data["score"] = score_row.score
            # CompanyScore has no updated_at — use now as approximation
            # TODO Phase 2: add updated_at to company_scores
            data["score_updated_at"] = None
        else:
            data["score"] = None
            data["score_updated_at"] = None

        # ── Verification summary ──────────────────────────────────────────────
        cls._inject_verification(db, company.id, data)

        # ── Signals ───────────────────────────────────────────────────────────
        signals = (
            db.query(Signal.key)
            .filter(Signal.company_id == company.id)
            .all()
        )
        signal_keys = [s.key for s in signals]
        data["signals_count"] = len(signal_keys)
        data["signal_flags_json"] = json.dumps(signal_keys) if signal_keys else None

        # ── Source count / last discovered ────────────────────────────────────
        cls._inject_discovery_summary(db, company.id, data)

        # ── Enrichment ────────────────────────────────────────────────────────
        cls._inject_enrichment(db, company.id, data)

        # ── Search text ───────────────────────────────────────────────────────
        search_parts = [
            company.name or "",
            company.domain or "",
            company.industry or "",
            company.country or "",
            company.city or "",
        ]
        data["search_text"] = " ".join(p for p in search_parts if p).lower()

        data["updated_at"] = datetime.now(timezone.utc)
        return data

    @classmethod
    def _inject_verification(cls, db: Session, company_id: int, data: dict) -> None:
        try:
            from app.discovery.verification.models import VerificationSummary
            summary = (
                db.query(VerificationSummary)
                .filter(VerificationSummary.company_id == company_id)
                .first()
            )
            if summary:
                data["has_verified_email"] = bool(summary.has_verified_email)
                data["verified_email_count"] = summary.verified_email_count or 0
                data["has_verified_phone"] = bool(summary.has_verified_phone)
                data["verified_phone_count"] = summary.verified_phone_count or 0
                data["has_valid_social"] = bool(summary.has_valid_social)
                data["social_count"] = summary.verified_social_count or 0
                data["verification_score"] = summary.verification_score
                data["last_verified_at"] = summary.last_verified_at
            else:
                cls._zero_verification(data)
        except Exception as exc:
            logger.debug(
                "read_model_verification_skipped: company=%d reason=%s",
                company_id, exc,
            )
            cls._zero_verification(data)

    @staticmethod
    def _zero_verification(data: dict) -> None:
        data.setdefault("has_verified_email", False)
        data.setdefault("verified_email_count", 0)
        data.setdefault("has_verified_phone", False)
        data.setdefault("verified_phone_count", 0)
        data.setdefault("has_valid_social", False)
        data.setdefault("social_count", 0)
        data.setdefault("verification_score", None)
        data.setdefault("last_verified_at", None)

    @classmethod
    def _inject_discovery_summary(
        cls, db: Session, company_id: int, data: dict
    ) -> None:
        try:
            from sqlalchemy import func
            from app.discovery.models.job_result import DiscoveryJobResult

            row = (
                db.query(
                    func.count(DiscoveryJobResult.id).label("cnt"),
                    func.max(DiscoveryJobResult.created_at).label("latest"),
                )
                .filter(DiscoveryJobResult.company_id == company_id)
                .first()
            )
            data["source_count"] = row.cnt if row else 0
            data["last_discovered_at"] = row.latest if row else None
        except Exception as exc:
            logger.debug(
                "read_model_discovery_skipped: company=%d reason=%s",
                company_id, exc,
            )
            data.setdefault("source_count", 0)
            data.setdefault("last_discovered_at", None)

    @classmethod
    def _inject_enrichment(cls, db: Session, company_id: int, data: dict) -> None:
        try:
            from app.models.analysis import CompanyAnalysis
            analysis = (
                db.query(CompanyAnalysis)
                .filter(CompanyAnalysis.company_id == company_id)
                .first()
            )
            data["last_enriched_at"] = analysis.created_at if analysis else None
        except Exception as exc:
            logger.debug(
                "read_model_enrichment_skipped: company=%d reason=%s",
                company_id, exc,
            )
            data.setdefault("last_enriched_at", None)

    # ── Upsert ────────────────────────────────────────────────────────────────

    @classmethod
    def _upsert(cls, db: Session, company_id: int, data: dict) -> CompanyReadModel:
        """
        Create or update CompanyReadModel row for company_id.

        SELECT + UPDATE if exists, INSERT if not.
        Safe to call concurrently (last-write-wins on UPDATE).
        """
        row = (
            db.query(CompanyReadModel)
            .filter(CompanyReadModel.company_id == company_id)
            .first()
        )

        if row:
            for field, value in data.items():
                setattr(row, field, value)
        else:
            row = CompanyReadModel(company_id=company_id, **data)
            db.add(row)

        db.flush()
        return row

    # ── Utility ───────────────────────────────────────────────────────────────

    @classmethod
    def delete_for_company(cls, db: Session, company_id: int) -> None:
        """Remove read model row (e.g. if canonical company is deleted)."""
        db.query(CompanyReadModel).filter(
            CompanyReadModel.company_id == company_id
        ).delete()
        db.flush()
