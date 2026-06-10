from __future__ import annotations

import re

from app.search.intelligence.models import InferredIntent, StructuredQuery

_NOISE_WORDS = {
    "the",
    "a",
    "an",
    "and",
    "or",
    "for",
    "with",
    "in",
    "of",
    "to",
    "companies",
    "company",
}
_FRESHNESS_TERMS = {"new", "fresh", "latest", "recent", "newly"}
_CONTACT_TERMS = {"email", "emails", "phone", "phones", "contact", "contacts"}
_WEBSITE_TERMS = {"website", "websites", "domain", "domains"}
_SERVICE_TERMS = {"agency", "agencies", "consulting", "consultant", "services", "provider"}
_SIZE_PATTERNS: list[tuple[str, str]] = [
    (r"\b(1-10|1 to 10|micro)\b", "1-10"),
    (r"\b(10-50|10 to 50|small)\b", "10-50"),
    (r"\b(50-200|50 to 200|mid)\b", "50-200"),
    (r"\b(200-500|200 to 500)\b", "200-500"),
    (r"\b(500\+|500 plus|enterprise)\b", "500+"),
]
_INDUSTRY_ALIASES = {
    "fintech": "fintech",
    "saas": "software",
    "software": "software",
    "marketing": "digital marketing",
    "ecommerce": "e-commerce",
    "cybersecurity": "cybersecurity",
    "consulting": "it consulting",
    "data": "data & analytics",
}
_LOCATION_ALIASES = {
    "usa": "united states",
    "us": "united states",
    "uk": "united kingdom",
    "uae": "united arab emirates",
}


class QueryNormalizationService:
    """Deterministic parser for free text + explicit filters."""

    @classmethod
    def interpret(
        cls,
        raw_text: str,
        *,
        industry: str | None = None,
        country: str | None = None,
        city: str | None = None,
        company_size: str | None = None,
        desired_limit: int = 20,
        has_verified_email: bool | None = None,
        has_verified_phone: bool | None = None,
    ) -> StructuredQuery:
        raw = (raw_text or "").strip()
        normalized_text = cls._normalize_text(raw)
        tokens = cls._tokenize(normalized_text)

        industries = cls._extract_industries(tokens, industry)
        locations = cls._extract_locations(tokens, country, city)
        normalized_size = cls._normalize_company_size(company_size, normalized_text)
        service_categories = cls._extract_service_categories(tokens)

        contact_required = bool(has_verified_email or has_verified_phone) or any(
            t in _CONTACT_TERMS for t in tokens
        )
        website_required = any(t in _WEBSITE_TERMS for t in tokens)
        broad_query = len(tokens) <= 3 and (bool(industries) or bool(locations))
        specific_query = len(tokens) >= 6 or bool(website_required)

        keywords = [t for t in tokens if t not in _NOISE_WORDS and len(t) > 1]
        confidence = cls._estimate_confidence(
            keywords=keywords,
            industries=industries,
            locations=locations,
            raw_text=raw,
        )

        return StructuredQuery(
            raw_text=raw,
            normalized_text=normalized_text,
            keywords=keywords[:25],
            industries=industries,
            locations=locations,
            company_size=normalized_size,
            service_categories=service_categories,
            website_required=website_required,
            contact_required=contact_required,
            desired_limit=max(1, min(desired_limit, 200)),
            inferred_intent=InferredIntent(
                wants_fresh_data=any(t in _FRESHNESS_TERMS for t in tokens),
                broad_query=broad_query,
                specific_query=specific_query,
                likely_service_lookup=any(t in _SERVICE_TERMS for t in tokens),
                likely_company_lookup=(" inc " in f" {normalized_text} " or ".com" in normalized_text),
            ),
            interpretation_confidence=confidence,
        )

    @staticmethod
    def _normalize_text(raw: str) -> str:
        lowered = raw.lower()
        lowered = re.sub(r"https?://", " ", lowered)
        lowered = re.sub(r"[^\w\s\-\.\+]", " ", lowered)
        lowered = re.sub(r"\s+", " ", lowered).strip()
        return lowered

    @staticmethod
    def _tokenize(text: str) -> list[str]:
        return [t for t in text.split(" ") if t]

    @staticmethod
    def _extract_industries(tokens: list[str], explicit: str | None) -> list[str]:
        values: list[str] = []
        if explicit:
            values.append(explicit.strip().lower())
        for t in tokens:
            mapped = _INDUSTRY_ALIASES.get(t)
            if mapped:
                values.append(mapped)
        return sorted(set(values))

    @staticmethod
    def _extract_locations(
        tokens: list[str], country: str | None, city: str | None
    ) -> list[str]:
        values: list[str] = []
        if country:
            values.append(country.strip().lower())
        if city:
            values.append(city.strip().lower())
        for t in tokens:
            mapped = _LOCATION_ALIASES.get(t)
            if mapped:
                values.append(mapped)
        return sorted(set(values))

    @staticmethod
    def _normalize_company_size(explicit: str | None, text: str) -> str | None:
        if explicit:
            return explicit.strip().lower()
        for pattern, normalized in _SIZE_PATTERNS:
            if re.search(pattern, text):
                return normalized
        return None

    @staticmethod
    def _extract_service_categories(tokens: list[str]) -> list[str]:
        categories = [t for t in tokens if t in _SERVICE_TERMS]
        return sorted(set(categories))

    @staticmethod
    def _estimate_confidence(
        *,
        keywords: list[str],
        industries: list[str],
        locations: list[str],
        raw_text: str,
    ) -> float:
        if not raw_text:
            return 0.0
        score = 0.35
        if keywords:
            score += 0.2
        if industries:
            score += 0.2
        if locations:
            score += 0.15
        if len(raw_text) > 12:
            score += 0.1
        return min(1.0, round(score, 2))
