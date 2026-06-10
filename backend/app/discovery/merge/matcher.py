"""
Canonical Match Service

Determines whether a ParsedCompany corresponds to an existing canonical Company.

Matching strategy v1:
  1. Exact normalized domain match  → high confidence match
  2. Normalized name + country match → medium confidence match (dedup risk noted)
  3. No match → create new Company

Design rules:
- Deterministic: same input always produces same output
- No ML/fuzzy matching in Phase 1
- Match decision is traceable via MatchResult.match_type
- Never modifies any DB row — read-only

Phase 2 extension points:
- Fuzzy name matching with configurable threshold
- Website/URL similarity matching
- LinkedIn profile URL dedup
- External ID (source_record_id) cross-reference table
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.discovery.parse.models import ParsedCompany
from app.models.company import Company

logger = logging.getLogger(__name__)


# ── Match result ──────────────────────────────────────────────────────────────


class MatchType(str, Enum):
    EXACT_DOMAIN = "exact_domain"      # normalized domain matched
    NAME_COUNTRY = "name_country"      # name + country heuristic
    NAME_ONLY = "name_only"            # name match, no geo — lower confidence
    NO_MATCH = "no_match"              # create new canonical record


@dataclass
class MatchResult:
    matched: bool
    company_id: int | None          # existing Company.id or None
    match_type: MatchType
    confidence: float               # 0.0–1.0

    @property
    def should_create(self) -> bool:
        return not self.matched


# ── Confidence constants ──────────────────────────────────────────────────────

_CONF_EXACT_DOMAIN = 0.98
_CONF_NAME_COUNTRY = 0.75
_CONF_NAME_ONLY = 0.50


# ── CanonicalMatchService ─────────────────────────────────────────────────────


class CanonicalMatchService:
    """
    Stateless matching service.
    All methods are classmethods — inject a Session per call.
    """

    @classmethod
    def find_match(cls, db: Session, parsed: ParsedCompany) -> MatchResult:
        """
        Find a canonical Company matching this ParsedCompany.

        Returns MatchResult indicating which Company matched (if any).
        """
        # ── 1. Exact normalized domain ────────────────────────────────────────
        if parsed.norm_domain:
            company = cls._match_by_domain(db, parsed.norm_domain)
            if company:
                logger.info(
                    "match_exact_domain: parsed=%s domain=%s → company=%d",
                    parsed.id, parsed.norm_domain, company.id,
                )
                return MatchResult(
                    matched=True,
                    company_id=company.id,
                    match_type=MatchType.EXACT_DOMAIN,
                    confidence=_CONF_EXACT_DOMAIN,
                )

        # ── 2. Fallback: normalized name + country ─────────────────────────────
        if parsed.norm_name:
            company = cls._match_by_name_country(
                db, parsed.norm_name, parsed.raw_country
            )
            if company:
                match_type = (
                    MatchType.NAME_COUNTRY if parsed.raw_country else MatchType.NAME_ONLY
                )
                conf = _CONF_NAME_COUNTRY if parsed.raw_country else _CONF_NAME_ONLY
                logger.info(
                    "match_%s: parsed=%s name=%s country=%s → company=%d",
                    match_type.value, parsed.id,
                    parsed.norm_name, parsed.raw_country or "none",
                    company.id,
                )
                return MatchResult(
                    matched=True,
                    company_id=company.id,
                    match_type=match_type,
                    confidence=conf,
                )

        # ── 3. No match ────────────────────────────────────────────────────────
        logger.debug(
            "match_no_match: parsed=%s name=%s domain=%s",
            parsed.id, parsed.norm_name or "(none)", parsed.norm_domain or "(none)",
        )
        return MatchResult(
            matched=False,
            company_id=None,
            match_type=MatchType.NO_MATCH,
            confidence=0.0,
        )

    # ── Private query helpers ─────────────────────────────────────────────────

    @staticmethod
    def _match_by_domain(db: Session, norm_domain: str) -> Company | None:
        """Find Company by exact normalized domain."""
        return (
            db.query(Company)
            .filter(Company.domain == norm_domain)
            .first()
        )

    @staticmethod
    def _match_by_name_country(
        db: Session,
        norm_name: str,
        country: str | None,
    ) -> Company | None:
        """
        Find Company by normalized name + optional country.

        Normalizes the stored company name inline using LOWER() for
        case-insensitive comparison.

        TODO Phase 2: add dedicated norm_name indexed column to companies table
        for faster matching at scale.
        """
        q = db.query(Company).filter(
            func.lower(func.trim(Company.name)) == norm_name
        )
        if country:
            q = q.filter(
                func.lower(func.coalesce(Company.country, ""))
                == country.lower().strip()
            )
        results = q.limit(2).all()

        if len(results) == 1:
            return results[0]
        if len(results) > 1:
            # Ambiguous match — log and return None to avoid wrong merge
            logger.warning(
                "match_ambiguous_name: name=%s country=%s found=%d — skipping",
                norm_name, country, len(results),
            )
            return None
        return None
