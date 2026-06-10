"""
Canonical Merge Service

Merges ParsedCompany data into the canonical Company table.

Responsibilities:
  - Create new Company when no match exists
  - Update existing Company fields using deterministic precedence rules
  - Record field-level FieldProvenance for every change
  - Update ParsedCompany.canonical_company_id + merge_status
  - Handle socials/contacts via existing Company relationships

Merge rules (per-field):
  FILL_IF_EMPTY  → only set if Company field is None/empty (default)
  OVERWRITE      → always overwrite with parsed value (used for confidence > 0.9)
  SKIP           → never change this field via merge

Current default for all fields: FILL_IF_EMPTY
Phase 2: add confidence-weighted overwrite for high-confidence sources

Design rules:
  - Deterministic: re-running with same input produces same outcome
  - No side effects on non-Company tables except field_provenance
  - Never removes existing Company field values
  - Always records FieldProvenance, even for SKIPPED fields (type=SKIPPED)
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime
from enum import Enum
from typing import Any

from sqlalchemy.orm import Session

from app.discovery.merge.matcher import MatchResult, MatchType
from app.discovery.parse.models import (
    FieldProvenance,
    MergeStatus,
    ParsedCompany,
    ProvenanceType,
)
from app.models.company import Company

logger = logging.getLogger(__name__)


# ── Merge rule enum ───────────────────────────────────────────────────────────


class MergeRule(str, Enum):
    FILL_IF_EMPTY = "fill_if_empty"    # set field only when currently None/empty
    OVERWRITE = "overwrite"            # always overwrite (high-trust sources)
    SKIP = "skip"                      # never merge this field


# ── Per-field merge rules ─────────────────────────────────────────────────────
# Maps Company field_name → MergeRule
# Adjust per source quality as Phase 2 matures.

_FIELD_RULES: dict[str, MergeRule] = {
    "name":                 MergeRule.FILL_IF_EMPTY,
    "domain":               MergeRule.FILL_IF_EMPTY,
    "website":              MergeRule.FILL_IF_EMPTY,
    "description":          MergeRule.FILL_IF_EMPTY,
    "industry":             MergeRule.FILL_IF_EMPTY,
    "country":              MergeRule.FILL_IF_EMPTY,
    "city":                 MergeRule.FILL_IF_EMPTY,
    "company_size":         MergeRule.FILL_IF_EMPTY,
    "linkedin_url":         MergeRule.FILL_IF_EMPTY,
    # status is never overwritten by merge
    "status":               MergeRule.SKIP,
}


# ── CanonicalMergeService ─────────────────────────────────────────────────────


class CanonicalMergeService:
    """
    Stateless merge service.
    All methods are classmethods — inject a Session per call.
    """

    @classmethod
    def merge_or_create(
        cls,
        db: Session,
        parsed: ParsedCompany,
        match: MatchResult,
        discovery_job_id: str | None = None,
        discovery_job_source_id: str | None = None,
    ) -> Company:
        """
        Main entry point.

        If match.matched: merge parsed into existing Company.
        If not match.matched: create a new Company from parsed.

        Updates parsed.canonical_company_id and parsed.merge_status.
        Records FieldProvenance for every field touched.

        Returns the canonical Company (existing or newly created).
        """
        company: Company | None = None

        if match.matched and match.company_id is not None:
            company = db.query(Company).filter(Company.id == match.company_id).first()
            if not company:
                logger.warning(
                    "merge_missing_company: company_id=%s — creating new instead",
                    match.company_id,
                )

        if not match.matched or company is None:
            company = cls._create_company(db, parsed)
            new_merge_status = MergeStatus.CREATED.value
            logger.info(
                "canonical_company_created: id=%d name=%s domain=%s from_parsed=%s",
                company.id, company.name, company.domain, parsed.id,
            )
        else:
            new_merge_status = MergeStatus.MATCHED.value

        # Apply field-level merge
        updated_fields = cls._merge_fields(db, company, parsed, match)

        if updated_fields:
            new_merge_status = MergeStatus.UPDATED.value if match.matched else MergeStatus.CREATED.value
            logger.info(
                "company_merged: id=%d fields=%s parsed=%s",
                company.id, updated_fields, parsed.id,
            )
        else:
            logger.debug(
                "company_no_changes: id=%d parsed=%s — all fields already populated",
                company.id, parsed.id,
            )

        # Update status if FILL_IF_EMPTY fields improved an existing record
        if not company.status or company.status in ("new",):
            company.status = "discovered"

        # Record field provenance
        cls._record_provenance(
            db=db,
            company=company,
            parsed=parsed,
            updated_fields=updated_fields,
            discovery_job_id=discovery_job_id,
            discovery_job_source_id=discovery_job_source_id,
        )

        # Update ParsedCompany resolution outcome
        parsed.canonical_company_id = company.id
        parsed.merge_status = new_merge_status

        db.flush()
        return company

    # ── Field merge ───────────────────────────────────────────────────────────

    @classmethod
    def _merge_fields(
        cls,
        db: Session,
        company: Company,
        parsed: ParsedCompany,
        match: MatchResult,
    ) -> list[str]:
        """
        Apply per-field merge rules.
        Returns list of field names that were actually updated.
        """
        # Map parsed fields → Company field names
        field_mapping: dict[str, Any] = {
            "name":          parsed.raw_name,
            "domain":        parsed.norm_domain or parsed.raw_domain,
            "website":       parsed.norm_website or parsed.raw_website,
            "description":   parsed.raw_description,
            "industry":      parsed.raw_industry,
            "country":       parsed.raw_country,
            "city":          parsed.raw_city,
            "company_size":  parsed.raw_employee_count_range,
            "linkedin_url":  _best_linkedin(parsed),
        }

        updated: list[str] = []

        for field_name, parsed_value in field_mapping.items():
            rule = _FIELD_RULES.get(field_name, MergeRule.FILL_IF_EMPTY)

            if rule == MergeRule.SKIP:
                continue

            if not parsed_value:
                # Nothing to merge
                continue

            current_value = getattr(company, field_name, None)

            if rule == MergeRule.FILL_IF_EMPTY:
                if current_value:
                    continue  # already set — do not overwrite
                setattr(company, field_name, parsed_value)
                updated.append(field_name)

            elif rule == MergeRule.OVERWRITE:
                if current_value == parsed_value:
                    continue  # same value — no change needed
                setattr(company, field_name, parsed_value)
                updated.append(field_name)

        return updated

    # ── Company creation ──────────────────────────────────────────────────────

    @classmethod
    def _create_company(cls, db: Session, parsed: ParsedCompany) -> Company:
        """Create a new canonical Company from parsed data."""
        company = Company(
            name=parsed.raw_name,
            domain=parsed.norm_domain or parsed.raw_domain,
            website=parsed.norm_website or parsed.raw_website,
            description=parsed.raw_description,
            industry=parsed.raw_industry,
            country=parsed.raw_country,
            city=parsed.raw_city,
            company_size=parsed.raw_employee_count_range,
            linkedin_url=_best_linkedin(parsed),
            status="discovered",
        )
        db.add(company)
        db.flush()  # populate company.id
        return company

    # ── Provenance recording ──────────────────────────────────────────────────

    @classmethod
    def _record_provenance(
        cls,
        db: Session,
        company: Company,
        parsed: ParsedCompany,
        updated_fields: list[str],
        discovery_job_id: str | None,
        discovery_job_source_id: str | None,
    ) -> None:
        """
        Record FieldProvenance for each field touched during merge.

        Creates CREATED/UPDATED records for fields that changed,
        and SKIPPED records for fields that were already populated.

        Idempotency: duplicate (company_id, field_name, parsed_company_id)
        records are not created if they already exist.
        """
        # Track which fields were candidates for update
        candidate_fields = {
            "name", "domain", "website", "description",
            "industry", "country", "city", "company_size", "linkedin_url",
        }

        for field_name in candidate_fields:
            if _FIELD_RULES.get(field_name) == MergeRule.SKIP:
                continue

            # Determine provenance type
            if field_name in updated_fields:
                prov_type = ProvenanceType.CREATED.value
                if parsed.merge_status in (MergeStatus.MATCHED.value, MergeStatus.UPDATED.value):
                    prov_type = ProvenanceType.UPDATED.value
            else:
                prov_type = ProvenanceType.SKIPPED.value

            # Idempotency: skip if this exact (company, field, parsed_company) already exists
            if parsed.id:
                exists = (
                    db.query(FieldProvenance.id)
                    .filter(
                        FieldProvenance.company_id == company.id,
                        FieldProvenance.field_name == field_name,
                        FieldProvenance.parsed_company_id == str(parsed.id),
                    )
                    .first()
                )
                if exists:
                    continue

            # Get current field value snapshot (first 500 chars)
            value = getattr(company, field_name, None)
            snapshot = str(value)[:500] if value is not None else None

            prov = FieldProvenance(
                company_id=company.id,
                field_name=field_name,
                field_value_snapshot=snapshot,
                source_id=parsed.source_id,
                discovery_job_id=discovery_job_id or parsed.discovery_job_id,
                discovery_job_source_id=(
                    discovery_job_source_id or parsed.discovery_job_source_id
                ),
                raw_artifact_id=parsed.raw_artifact_id,
                parsed_company_id=str(parsed.id),
                confidence=parsed.confidence,
                provenance_type=prov_type,
            )
            db.add(prov)

        logger.debug(
            "provenance_recorded: company=%d parsed=%s fields_updated=%d",
            company.id, parsed.id, len(updated_fields),
        )


# ── Helpers ───────────────────────────────────────────────────────────────────


def _best_linkedin(parsed: ParsedCompany) -> str | None:
    """Return best available LinkedIn URL from parsed data."""
    # Prefer normalized social URL
    for social in parsed.socials:
        if social.platform == "linkedin" and social.normalized_url:
            return social.normalized_url
    # Fall back to raw field
    return parsed.raw_linkedin_url
