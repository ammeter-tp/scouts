"""
Raw Artifact Storage

Abstraction layer for persisting raw HTTP response bodies outside PostgreSQL.

Architecture:
- RawArtifactStorage defines the interface (ABC)
- LocalFilesystemStorage: default backend, files under RAW_ARTIFACTS_PATH
- MemoryStorage: test/dev backend, no filesystem I/O
- Future backends: S3Storage, GCSStorage — drop-in replacements

Storage path convention (local_fs):
  {base_path}/{source_id}/{YYYY-MM-DD}/{crawl_run_id[:8]}/{request_id[:8]}.{ext}

This makes artifacts human-browsable and debuggable by date/source/run.
"""
from __future__ import annotations

import hashlib
import logging
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import ClassVar

logger = logging.getLogger(__name__)


# ── Reference object ──────────────────────────────────────────────────────────


@dataclass
class ArtifactRef:
    """
    Returned by save(). Stored in raw_artifacts table.
    Sufficient to reload the artifact later.
    """

    storage_backend: str
    storage_path: str
    size_bytes: int
    checksum: str | None  # SHA-256 hex, if computed


# ── Content-type to file extension mapping ────────────────────────────────────

_CT_EXTENSIONS: dict[str, str] = {
    "text/html": "html",
    "application/json": "json",
    "text/plain": "txt",
    "application/xml": "xml",
    "text/xml": "xml",
}


def _ext_from_content_type(content_type: str | None) -> str:
    if not content_type:
        return "bin"
    ct = content_type.split(";")[0].strip().lower()
    return _CT_EXTENSIONS.get(ct, "bin")


def _compute_checksum(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ── Abstract interface ────────────────────────────────────────────────────────


class RawArtifactStorage(ABC):
    """
    Interface for storing and loading raw response bodies.
    Implementations must be stateless with respect to individual artifacts.
    """

    @property
    @abstractmethod
    def backend_name(self) -> str:
        """Identifies the storage backend (stored in raw_artifacts.storage_backend)."""

    @abstractmethod
    def save(
        self,
        body: bytes,
        source_id: str,
        crawl_run_id: str,
        fetch_request_id: str,
        content_type: str | None = None,
    ) -> ArtifactRef:
        """
        Persist body bytes. Returns ArtifactRef with storage_path, size, checksum.
        Must be idempotent: saving the same body twice is safe.
        """

    @abstractmethod
    def load(self, storage_path: str) -> bytes:
        """
        Load artifact content by its storage_path.
        Raises FileNotFoundError or equivalent if not found.
        """

    @abstractmethod
    def exists(self, storage_path: str) -> bool:
        """Check whether an artifact exists at the given path."""


# ── Local filesystem backend ──────────────────────────────────────────────────


class LocalFilesystemStorage(RawArtifactStorage):
    """
    Stores artifacts as files on the local filesystem.

    Path pattern:
      {base_path}/{source_id}/{YYYY-MM-DD}/{run_id_prefix}/{req_id_prefix}.{ext}

    Production note: mount base_path to a persistent volume.
    S3 migration: replace this class, keep the same ArtifactRef contract.
    """

    backend_name: ClassVar[str] = "local_fs"

    def __init__(self, base_path: str) -> None:
        self._base = Path(base_path)
        self._base.mkdir(parents=True, exist_ok=True)
        logger.debug("LocalFilesystemStorage initialised: base=%s", self._base)

    def save(
        self,
        body: bytes,
        source_id: str,
        crawl_run_id: str,
        fetch_request_id: str,
        content_type: str | None = None,
    ) -> ArtifactRef:
        ext = _ext_from_content_type(content_type)
        date_str = datetime.utcnow().strftime("%Y-%m-%d")
        # Use first 8 chars of IDs to keep paths short but unique enough for dirs
        run_prefix = crawl_run_id.replace("-", "")[:8]
        req_prefix = fetch_request_id.replace("-", "")[:12]

        rel_path = Path(source_id) / date_str / run_prefix / f"{req_prefix}.{ext}"
        abs_path = self._base / rel_path
        abs_path.parent.mkdir(parents=True, exist_ok=True)

        abs_path.write_bytes(body)

        checksum = _compute_checksum(body) if body else None
        ref = ArtifactRef(
            storage_backend=self.backend_name,
            storage_path=str(rel_path),
            size_bytes=len(body),
            checksum=checksum,
        )
        logger.debug(
            "artifact_saved: path=%s size=%d backend=local_fs",
            rel_path, len(body),
        )
        return ref

    def load(self, storage_path: str) -> bytes:
        abs_path = self._base / storage_path
        if not abs_path.exists():
            raise FileNotFoundError(f"Artifact not found: {abs_path}")
        return abs_path.read_bytes()

    def exists(self, storage_path: str) -> bool:
        return (self._base / storage_path).exists()

    @property
    def backend_name(self) -> str:  # type: ignore[override]
        return "local_fs"


# ── In-memory backend (tests / development) ──────────────────────────────────


class MemoryStorage(RawArtifactStorage):
    """
    Volatile in-memory backend for tests and development.
    Not suitable for production (data lost on restart).
    """

    _backend_name: ClassVar[str] = "memory"

    def __init__(self) -> None:
        self._store: dict[str, bytes] = {}

    @property
    def backend_name(self) -> str:
        return "memory"

    def save(
        self,
        body: bytes,
        source_id: str,
        crawl_run_id: str,
        fetch_request_id: str,
        content_type: str | None = None,
    ) -> ArtifactRef:
        ext = _ext_from_content_type(content_type)
        key = f"{source_id}/{crawl_run_id[:8]}/{fetch_request_id[:12]}.{ext}"
        self._store[key] = body
        return ArtifactRef(
            storage_backend=self.backend_name,
            storage_path=key,
            size_bytes=len(body),
            checksum=_compute_checksum(body) if body else None,
        )

    def load(self, storage_path: str) -> bytes:
        if storage_path not in self._store:
            raise FileNotFoundError(f"Artifact not in memory: {storage_path}")
        return self._store[storage_path]

    def exists(self, storage_path: str) -> bool:
        return storage_path in self._store

    def clear(self) -> None:
        self._store.clear()


# ── Factory ───────────────────────────────────────────────────────────────────


def get_storage(base_path: str | None = None) -> RawArtifactStorage:
    """
    Return the configured storage backend.
    Reads RAW_ARTIFACTS_PATH from settings; falls back to ./raw_artifacts.

    Future: dispatch to S3Storage based on storage backend config value.
    """
    if base_path is None:
        try:
            from app.core.config import settings
            base_path = getattr(settings, "RAW_ARTIFACTS_PATH", "./raw_artifacts")
        except Exception:
            base_path = "./raw_artifacts"
    return LocalFilesystemStorage(base_path=base_path)
