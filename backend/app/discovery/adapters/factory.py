"""
Adapter registry and factory.

Design:
- _REGISTRY is the single source of truth for available adapters.
- Registration via @register_adapter("source_id") decorator.
- AdapterFactory.get() performs registry lookup — no if/else, no match/case.
- SourceConfig carries adapter-specific config from DB/settings to instance.
"""
from __future__ import annotations

from typing import Any, Type

from app.discovery.adapters.base import BaseSourceAdapter, SourceCapabilities, SourceMetadata


# ── Registry ──────────────────────────────────────────────────────────────────

_REGISTRY: dict[str, Type[BaseSourceAdapter]] = {}


def register_adapter(source_id: str):
    """
    Decorator that registers an adapter class by its source_id slug.
    Must be applied to every concrete BaseSourceAdapter subclass.

    Usage:
        @register_adapter("website")
        class WebsiteAdapter(BaseSourceAdapter):
            ...
    """

    def decorator(cls: Type[BaseSourceAdapter]) -> Type[BaseSourceAdapter]:
        if source_id in _REGISTRY:
            raise RuntimeError(
                f"Adapter source_id '{source_id}' is already registered "
                f"by {_REGISTRY[source_id].__name__}. "
                f"Cannot register {cls.__name__} with the same source_id."
            )
        _REGISTRY[source_id] = cls
        return cls

    return decorator


# ── Source config ─────────────────────────────────────────────────────────────


class SourceConfig:
    """
    Adapter-level configuration injected at instantiation.
    Loaded from DB discovery_sources.config + environment settings.
    Adapter reads config via self._config.get() — never from env directly.
    """

    def __init__(self, source_id: str, config: dict[str, Any]) -> None:
        self.source_id = source_id
        self._config = config

    def get(self, key: str, default: Any = None) -> Any:
        return self._config.get(key, default)

    def require(self, key: str) -> Any:
        value = self._config.get(key)
        if value is None:
            raise ValueError(
                f"SourceConfig for '{self.source_id}' is missing required key '{key}'"
            )
        return value

    def __repr__(self) -> str:
        return f"SourceConfig(source_id={self.source_id!r}, keys={list(self._config)})"


# ── Exceptions ────────────────────────────────────────────────────────────────


class AdapterNotRegisteredError(Exception):
    """Raised when factory is asked for an unregistered source_id."""


# ── Factory ───────────────────────────────────────────────────────────────────


class AdapterFactory:
    """
    Stateless factory. All methods are static.
    Performs pure registry lookup — no branching on source_id.
    """

    @staticmethod
    def get(source_id: str, config: dict[str, Any] | None = None) -> BaseSourceAdapter:
        """
        Instantiate adapter for given source_id.
        Raises AdapterNotRegisteredError if source_id not in registry.
        """
        cls = _REGISTRY.get(source_id)
        if cls is None:
            available = sorted(_REGISTRY.keys())
            raise AdapterNotRegisteredError(
                f"Adapter '{source_id}' is not registered. "
                f"Available adapters: {available}"
            )
        source_config = SourceConfig(source_id=source_id, config=config or {})
        return cls(config=source_config)

    @staticmethod
    def get_compatible(
        supports_keyword_search: bool | None = None,
        supports_filter_by_industry: bool | None = None,
        supports_filter_by_country: bool | None = None,
        enabled_only: bool = True,
    ) -> list[str]:
        """
        Return source_ids whose declared capabilities match the requested flags.
        Used by Orchestrator for source selection during fan-out.
        """
        result: list[str] = []
        for source_id, cls in _REGISTRY.items():
            try:
                instance = AdapterFactory.get(source_id)
                caps: SourceCapabilities = instance.capabilities
                if supports_keyword_search is not None and caps.supports_keyword_search != supports_keyword_search:
                    continue
                if supports_filter_by_industry is not None and caps.supports_filter_by_industry != supports_filter_by_industry:
                    continue
                if supports_filter_by_country is not None and caps.supports_filter_by_country != supports_filter_by_country:
                    continue
                result.append(source_id)
            except Exception:
                continue
        return result

    @staticmethod
    def get_all_metadata() -> dict[str, SourceMetadata]:
        """Return SourceMetadata for all registered adapters."""
        result: dict[str, SourceMetadata] = {}
        for source_id, cls in _REGISTRY.items():
            try:
                instance = AdapterFactory.get(source_id)
                result[source_id] = instance.source_metadata
            except Exception:
                pass
        return result

    @staticmethod
    def registered_ids() -> list[str]:
        """Return list of all registered source_id slugs."""
        return list(_REGISTRY.keys())

    @staticmethod
    def is_registered(source_id: str) -> bool:
        return source_id in _REGISTRY
