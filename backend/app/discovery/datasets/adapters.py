"""
Dataset Source Adapters

Each adapter knows how to:
1. Map raw row fields → structured company payload (DiscoveredCandidate-like dict)
2. Extract an external record identity key for dedup
3. Compute a confidence score for the dataset source

Adapters are registered in DatasetAdapterRegistry keyed by DatasetSource.code.

Architecture:
  - Adapter is stateless (no I/O)
  - Mapping config from DatasetSource.mapping_config_json overrides defaults
  - GenericMappingAdapter handles any source with a mapping_config_json config
  - Specialized adapters can be added for known high-volume sources

Built-in adapters:
  - GenericMappingAdapter (code: "*" wildcard / any source with field_map config)
  - ApolloCSVAdapter (code: "apollo_export")
  - LinkedInCompanyAdapter (code: "linkedin_company_export")

Field mapping convention:
  The structured payload produced by map_record() must be a dict that can
  be consumed to construct a DiscoveredCandidate. Unrecognized fields are
  stored in raw_source_data.

TODO Phase 2: add adapters for Crunchbase free data, OpenCorporates, Companies House
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any

logger = logging.getLogger(__name__)

# ── Canonical internal field names ────────────────────────────────────────────
# These map to DiscoveredCandidate fields.

INTERNAL_FIELDS = frozenset({
    "company_name",
    "domain",
    "website",
    "description",
    "industry",
    "country",
    "city",
    "employee_count_range",
    "founded_year",
    "linkedin_url",
    "phone",
    "email",
    "source_record_id",
    "confidence_score",
})


# ── Base adapter ──────────────────────────────────────────────────────────────


class BaseDatasetSourceAdapter(ABC):
    """
    Abstract base for dataset source adapters.

    All methods are pure — no I/O, no DB access.
    """

    @property
    @abstractmethod
    def supported_source_code(self) -> str | None:
        """Source code this adapter is specialized for, or None for generic."""
        ...

    @property
    def default_confidence(self) -> float:
        """Default confidence for records from this source (0.0–1.0)."""
        return 0.7

    @abstractmethod
    def map_record(
        self,
        raw_row: dict[str, Any],
        mapping_config: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """
        Map a raw row dict to a canonical company payload dict.

        Returns None if the row should be skipped entirely (e.g. no company name
        and no domain — nothing useful to merge).

        The returned dict should contain keys matching INTERNAL_FIELDS where
        applicable. Remaining keys go into raw_source_data.
        """
        ...

    def get_record_identity(
        self,
        raw_row: dict[str, Any],
        mapping_config: dict[str, Any] | None = None,
    ) -> str | None:
        """
        Extract an external record ID from the raw row for dedup.
        Returns None if no suitable ID field found.
        """
        config = mapping_config or {}
        id_field = config.get("external_id_field")
        if id_field:
            return str(raw_row.get(id_field, "")).strip() or None
        # Fallback: look for common ID column names
        for field in ("id", "record_id", "company_id", "external_id", "uid"):
            val = raw_row.get(field)
            if val:
                return str(val).strip()
        return None

    @staticmethod
    def _apply_field_map(
        raw_row: dict[str, Any],
        field_map: dict[str, str],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """
        Apply a {raw_field: canonical_field} mapping.

        Returns (canonical_dict, remaining_raw_dict).
        """
        canonical: dict[str, Any] = {}
        remaining: dict[str, Any] = {}

        for raw_key, raw_val in raw_row.items():
            target = field_map.get(raw_key) or field_map.get(raw_key.strip())
            if target and target in INTERNAL_FIELDS:
                if raw_val not in (None, "", "N/A", "n/a", "-", "—"):
                    canonical[target] = str(raw_val).strip()
            else:
                remaining[raw_key] = raw_val

        return canonical, remaining


# ── Generic mapping adapter ───────────────────────────────────────────────────


class GenericMappingAdapter(BaseDatasetSourceAdapter):
    """
    Generic adapter that works with any DatasetSource that has a mapping_config_json.

    Configuration format in mapping_config_json:
      {
        "field_map": {
          "Company Name": "company_name",
          "Website": "website",
          "Phone": "phone"
        },
        "external_id_field": "ID",
        "confidence": 0.75
      }

    If no field_map is provided, attempts to match common column name variants.
    """

    @property
    def supported_source_code(self) -> str | None:
        return None  # wildcard — works for any source

    @property
    def default_confidence(self) -> float:
        return 0.70

    def map_record(
        self,
        raw_row: dict[str, Any],
        mapping_config: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        config = mapping_config or {}
        field_map: dict[str, str] = config.get("field_map", {})
        confidence = float(config.get("confidence", self.default_confidence))

        if field_map:
            canonical, remaining = self._apply_field_map(raw_row, field_map)
        else:
            # Try heuristic mapping for common column names
            canonical, remaining = _heuristic_map(raw_row)

        # Must have at least a name or domain
        if not canonical.get("company_name") and not canonical.get("domain"):
            return None

        canonical.setdefault("confidence_score", confidence)
        canonical["raw_source_data"] = remaining
        return canonical


# ── Apollo CSV adapter ────────────────────────────────────────────────────────


class ApolloCSVAdapter(BaseDatasetSourceAdapter):
    """
    Adapter for Apollo.io CSV exports.

    Apollo exports have well-known column names.
    """

    _FIELD_MAP: dict[str, str] = {
        "Company": "company_name",
        "Company Name": "company_name",
        "Website": "website",
        "Company Domain": "domain",
        "LinkedIn": "linkedin_url",
        "Company LinkedIn Url": "linkedin_url",
        "Industry": "industry",
        "Country": "country",
        "City": "city",
        "# Employees": "employee_count_range",
        "Employees": "employee_count_range",
        "Phone": "phone",
        "Work Phone": "phone",
        "Email": "email",
        "Work Email": "email",
        "ID": "source_record_id",
    }

    @property
    def supported_source_code(self) -> str | None:
        return "apollo_export"

    @property
    def default_confidence(self) -> float:
        return 0.80

    def map_record(
        self,
        raw_row: dict[str, Any],
        mapping_config: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        field_map = dict(self._FIELD_MAP)
        if mapping_config:
            field_map.update(mapping_config.get("field_map", {}))

        canonical, remaining = self._apply_field_map(raw_row, field_map)

        if not canonical.get("company_name") and not canonical.get("domain"):
            return None

        canonical.setdefault("confidence_score", self.default_confidence)
        canonical["raw_source_data"] = remaining
        return canonical


# ── LinkedIn Company Export adapter ───────────────────────────────────────────


class LinkedInCompanyAdapter(BaseDatasetSourceAdapter):
    """
    Adapter for LinkedIn company export / Sales Navigator exports.
    """

    _FIELD_MAP: dict[str, str] = {
        "Company Name": "company_name",
        "Name": "company_name",
        "Website": "website",
        "LinkedIn Company Page": "linkedin_url",
        "Company Profile URL": "linkedin_url",
        "Industry": "industry",
        "Company Headcount": "employee_count_range",
        "Country": "country",
        "Headquarters": "city",
        "Description": "description",
    }

    @property
    def supported_source_code(self) -> str | None:
        return "linkedin_company_export"

    @property
    def default_confidence(self) -> float:
        return 0.85

    def map_record(
        self,
        raw_row: dict[str, Any],
        mapping_config: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        field_map = dict(self._FIELD_MAP)
        if mapping_config:
            field_map.update(mapping_config.get("field_map", {}))

        canonical, remaining = self._apply_field_map(raw_row, field_map)

        if not canonical.get("company_name"):
            return None

        canonical.setdefault("confidence_score", self.default_confidence)
        canonical["raw_source_data"] = remaining
        return canonical


# ── Adapter registry ──────────────────────────────────────────────────────────


class DatasetAdapterRegistry:
    """
    Maps DatasetSource.code → BaseDatasetSourceAdapter.

    Lookup order:
      1. Exact code match
      2. GenericMappingAdapter fallback (always available)
    """

    _adapters: dict[str, BaseDatasetSourceAdapter] = {}
    _generic: BaseDatasetSourceAdapter = GenericMappingAdapter()

    @classmethod
    def register(cls, adapter: BaseDatasetSourceAdapter) -> None:
        code = adapter.supported_source_code
        if code:
            cls._adapters[code] = adapter

    @classmethod
    def get(cls, source_code: str) -> BaseDatasetSourceAdapter:
        return cls._adapters.get(source_code, cls._generic)

    @classmethod
    def all_codes(cls) -> list[str]:
        return list(cls._adapters.keys())


# Register built-in adapters
DatasetAdapterRegistry.register(ApolloCSVAdapter())
DatasetAdapterRegistry.register(LinkedInCompanyAdapter())


# ── Heuristic field mapper ────────────────────────────────────────────────────

# Common column name variants → canonical field
_HEURISTIC_MAP: dict[str, str] = {
    "company": "company_name",
    "company name": "company_name",
    "organization": "company_name",
    "organization name": "company_name",
    "name": "company_name",
    "website": "website",
    "url": "website",
    "homepage": "website",
    "domain": "domain",
    "company domain": "domain",
    "linkedin": "linkedin_url",
    "linkedin url": "linkedin_url",
    "linkedin_url": "linkedin_url",
    "industry": "industry",
    "sector": "industry",
    "country": "country",
    "country code": "country",
    "city": "city",
    "location": "city",
    "employees": "employee_count_range",
    "employee count": "employee_count_range",
    "headcount": "employee_count_range",
    "size": "employee_count_range",
    "phone": "phone",
    "phone number": "phone",
    "email": "email",
    "email address": "email",
    "description": "description",
    "about": "description",
    "founded": "founded_year",
    "year founded": "founded_year",
}


def _heuristic_map(
    raw_row: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Apply heuristic column-name matching."""
    canonical: dict[str, Any] = {}
    remaining: dict[str, Any] = {}

    for key, val in raw_row.items():
        norm_key = key.lower().strip()
        target = _HEURISTIC_MAP.get(norm_key)
        if target and val not in (None, "", "N/A", "n/a", "-", "—"):
            canonical[target] = str(val).strip()
        else:
            remaining[key] = val

    return canonical, remaining
