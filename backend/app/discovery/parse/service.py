"""
Parse Persistence Service

Materializes DiscoveredCandidate objects (from adapter parse output) into
the persistent parsed_companies / parsed_contacts / parsed_socials tables.

This is the architectural boundary between ephemeral adapter output and the
durable parse layer. Raw values are preserved without mutation; normalization
happens downstream in NormalizationService.

Design rules enforced here:
- Only creates rows; never updates canonical companies
- Preserves all raw_* fields exactly as the adapter produced them
- Does NOT normalize fields — that is NormalizationService's job
- Idempotency: same (job_source_id, external_id) does not create duplicate rows
- Returns list[ParsedCompany] for downstream normalization dispatch
"""
from __future__ import annotations

import json
import logging
import uuid
from typing import Any, TYPE_CHECKING

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.discovery.adapters.base import DiscoveredCandidate
from app.discovery.parse.models import (
    MergeStatus,
    ParsedCompany,
    ParsedContact,
    ParsedContactType,
    ParsedSocial,
)

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)

_PARSE_VERSION = "v2"


class ParsePersistenceService:
    """
    Materializes adapter output into the parsed layer.

    All methods are stateless — pass a Session per call.
    """

    @staticmethod
    def persist_candidates(
        db: Session,
        candidates: list[DiscoveredCandidate],
        source_id: str,
        discovery_job_id: str | None = None,
        discovery_job_source_id: str | None = None,
        raw_artifact_id: str | None = None,
    ) -> list[ParsedCompany]:
        """
        Persist a list of DiscoveredCandidate objects as ParsedCompany rows.

        Idempotency:
        - If (discovery_job_source_id, external_id) already exists, skips creation
          and returns the existing row.
        - Contacts and socials are NOT duplicated on re-runs (cleared and recreated
          only on initial creation of the ParsedCompany row).

        Returns the list of ParsedCompany rows (existing + newly created).
        """
        results: list[ParsedCompany] = []

        for rank, candidate in enumerate(candidates):
            try:
                row = ParsePersistenceService._persist_one(
                    db=db,
                    candidate=candidate,
                    rank=rank,
                    source_id=source_id,
                    discovery_job_id=discovery_job_id,
                    discovery_job_source_id=discovery_job_source_id,
                    raw_artifact_id=raw_artifact_id,
                )
                results.append(row)
            except Exception as exc:
                logger.warning(
                    "parsed_company_persist_error: source=%s rank=%d error=%s",
                    source_id, rank, exc,
                )

        db.flush()
        logger.info(
            "parsed_candidates_persisted: source=%s job_source=%s count=%d",
            source_id, discovery_job_source_id or "none", len(results),
        )
        return results

    @staticmethod
    def _persist_one(
        db: Session,
        candidate: DiscoveredCandidate,
        rank: int,
        source_id: str,
        discovery_job_id: str | None,
        discovery_job_source_id: str | None,
        raw_artifact_id: str | None,
    ) -> ParsedCompany:
        """Persist one candidate; return existing if already created for this run."""

        # Idempotency check: same run + same external_id → skip
        external_id = candidate.source_record_id
        if external_id and discovery_job_source_id:
            existing = (
                db.query(ParsedCompany)
                .filter(
                    ParsedCompany.discovery_job_source_id == discovery_job_source_id,
                    ParsedCompany.external_id == external_id,
                )
                .first()
            )
            if existing:
                logger.debug(
                    "parsed_company_skip_duplicate: job_source=%s external_id=%s",
                    discovery_job_source_id, external_id,
                )
                return existing

        # Build metadata snapshot
        meta: dict[str, Any] = {}
        if candidate.raw_source_data:
            meta["raw_source_data_keys"] = list(candidate.raw_source_data.keys())[:20]

        parsed = ParsedCompany(
            id=str(uuid.uuid4()),
            discovery_job_id=discovery_job_id,
            discovery_job_source_id=discovery_job_source_id,
            source_id=source_id,
            raw_artifact_id=raw_artifact_id,
            external_id=external_id,
            # Raw fields — exact adapter output, no transformation
            raw_name=candidate.company_name,
            raw_domain=candidate.domain,
            raw_website=candidate.website,
            raw_description=candidate.description,
            raw_location=_combine_location(candidate.city, candidate.country),
            raw_country=candidate.country,
            raw_city=candidate.city,
            raw_industry=candidate.industry,
            raw_employee_count_range=candidate.employee_count_range,
            raw_linkedin_url=candidate.linkedin_url,
            raw_phone=candidate.phone,
            raw_email=candidate.email,
            source_rank=rank,
            confidence=candidate.confidence_score,
            parse_version=_PARSE_VERSION,
            parse_metadata_json=json.dumps(meta) if meta else None,
            merge_status=MergeStatus.PENDING.value,
        )
        db.add(parsed)
        db.flush()  # get ID before adding children

        # Persist contacts
        if candidate.email:
            db.add(ParsedContact(
                parsed_company_id=str(parsed.id),
                contact_type=ParsedContactType.EMAIL.value,
                raw_value=candidate.email,
                confidence=candidate.confidence_score,
            ))

        if candidate.phone:
            db.add(ParsedContact(
                parsed_company_id=str(parsed.id),
                contact_type=ParsedContactType.PHONE.value,
                raw_value=candidate.phone,
                confidence=candidate.confidence_score,
            ))

        # Persist socials
        if candidate.linkedin_url:
            db.add(ParsedSocial(
                parsed_company_id=str(parsed.id),
                platform="linkedin",
                raw_url=candidate.linkedin_url,
                confidence=candidate.confidence_score,
            ))

        logger.debug(
            "parsed_company_created: id=%s source=%s name=%s domain=%s",
            parsed.id, source_id,
            candidate.company_name or "(none)",
            candidate.domain or "(none)",
        )
        return parsed

    @staticmethod
    def get_pending_for_job_source(
        db: Session,
        discovery_job_source_id: str,
    ) -> list[ParsedCompany]:
        """Return all PENDING parsed companies for a job source."""
        return (
            db.query(ParsedCompany)
            .filter(
                ParsedCompany.discovery_job_source_id == discovery_job_source_id,
                ParsedCompany.merge_status == MergeStatus.PENDING.value,
            )
            .all()
        )

    @staticmethod
    def get_by_id(db: Session, parsed_company_id: str) -> ParsedCompany | None:
        return (
            db.query(ParsedCompany)
            .filter(ParsedCompany.id == parsed_company_id)
            .first()
        )


# ── Helpers ───────────────────────────────────────────────────────────────────


def _combine_location(city: str | None, country: str | None) -> str | None:
    parts = [p for p in [city, country] if p]
    return ", ".join(parts) if parts else None
