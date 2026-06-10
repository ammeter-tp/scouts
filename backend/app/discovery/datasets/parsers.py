"""
Dataset Parsers — chunked file readers for CSV, JSON, JSONL.

Design principles:
- All parsers are lazy/generator-based to avoid loading entire files into memory
- chunk_rows() yields bounded lists of raw dicts (one dict per input row)
- count_rows() gives a quick row count for job initialization
- All parsers return plain dicts; field mapping is handled by adapters
- Errors in individual rows are isolated; malformed rows produce error dicts

Supported formats:
  CSV:  standard comma/tab separated; first row is header
  JSON: top-level array of objects or single object wrapped
  JSONL: one JSON object per line (newline-delimited JSON)

TODO Phase 2: cloud storage readers (S3, GCS) via pluggable InputProvider
TODO Phase 2: Excel/XLSX support
TODO Phase 2: streaming compressed files (.gz)
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
from abc import ABC, abstractmethod
from typing import Generator, Iterator

logger = logging.getLogger(__name__)

# Maximum size of a single chunk in rows
DEFAULT_CHUNK_SIZE = 500


# ── Base parser ───────────────────────────────────────────────────────────────


class BaseParser(ABC):
    """
    Abstract base for all dataset format parsers.

    All methods accept file_path (local filesystem path for v1).
    """

    @abstractmethod
    def count_rows(self, file_path: str) -> int:
        """Count total data rows in the file (excluding headers)."""
        ...

    @abstractmethod
    def iter_rows(self, file_path: str) -> Iterator[dict]:
        """Yield all rows as dicts, one at a time."""
        ...

    def chunk_rows(
        self,
        file_path: str,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        start_row: int = 0,
        max_rows: int | None = None,
    ) -> Generator[list[dict], None, None]:
        """
        Yield bounded lists of row dicts.

        start_row: 0-based index of first row to yield (allows resumable chunking)
        max_rows: if set, stop after this many rows (for a single chunk task)
        """
        rows_seen = 0
        rows_yielded = 0
        chunk: list[dict] = []

        for row in self.iter_rows(file_path):
            if rows_seen < start_row:
                rows_seen += 1
                continue

            if max_rows is not None and rows_yielded >= max_rows:
                break

            chunk.append(row)
            rows_seen += 1
            rows_yielded += 1

            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []

        if chunk:
            yield chunk

    def read_chunk(
        self,
        file_path: str,
        start_row: int,
        num_rows: int,
    ) -> list[dict]:
        """Read exactly one chunk starting at start_row."""
        result: list[dict] = []
        for chunk in self.chunk_rows(
            file_path,
            chunk_size=num_rows,
            start_row=start_row,
            max_rows=num_rows,
        ):
            result.extend(chunk)
            break  # only first chunk
        return result

    @staticmethod
    def _validate_path(file_path: str) -> None:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Dataset file not found: {file_path}")
        if not os.path.isfile(file_path):
            raise ValueError(f"Path is not a file: {file_path}")


# ── CSV Parser ────────────────────────────────────────────────────────────────


class CSVParser(BaseParser):
    """
    Chunked CSV reader.

    Handles:
      - First-row headers (required)
      - Auto-detection of comma vs tab delimiter
      - UTF-8 with BOM handling
      - Quoting per RFC 4180
    """

    def __init__(self, delimiter: str | None = None) -> None:
        self._delimiter = delimiter  # None = auto-detect

    def count_rows(self, file_path: str) -> int:
        self._validate_path(file_path)
        count = 0
        with open(file_path, newline="", encoding="utf-8-sig") as f:
            reader = csv.reader(f, delimiter=self._detect_delimiter(file_path))
            next(reader, None)  # skip header
            for _ in reader:
                count += 1
        return count

    def iter_rows(self, file_path: str) -> Iterator[dict]:
        self._validate_path(file_path)
        delimiter = self._detect_delimiter(file_path)
        with open(file_path, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f, delimiter=delimiter)
            for i, row in enumerate(reader):
                # Convert OrderedDict to plain dict; strip whitespace from keys
                yield {k.strip(): v for k, v in row.items() if k}

    def _detect_delimiter(self, file_path: str) -> str:
        if self._delimiter:
            return self._delimiter
        with open(file_path, newline="", encoding="utf-8-sig") as f:
            sample = f.read(4096)
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",\t;|")
            return dialect.delimiter
        except csv.Error:
            return ","  # default


# ── JSON Parser ───────────────────────────────────────────────────────────────


class JSONParser(BaseParser):
    """
    JSON array parser.

    Expects the file to be a JSON array of objects:
      [{"name": "Acme", ...}, ...]

    Loads the entire file into memory — suitable for smaller JSON files.
    For large JSON files, prefer JSONL format.

    TODO Phase 2: streaming JSON array parser using ijson
    """

    def count_rows(self, file_path: str) -> int:
        self._validate_path(file_path)
        data = self._load(file_path)
        return len(data)

    def iter_rows(self, file_path: str) -> Iterator[dict]:
        self._validate_path(file_path)
        for record in self._load(file_path):
            if isinstance(record, dict):
                yield record
            else:
                yield {"_raw": record}

    @staticmethod
    def _load(file_path: str) -> list:
        with open(file_path, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            # Single wrapped object — treat as one-item list
            return [data]
        raise ValueError(f"Unsupported JSON top-level type: {type(data).__name__}")


# ── JSONL Parser ──────────────────────────────────────────────────────────────


class JSONLParser(BaseParser):
    """
    JSONL (JSON Lines) parser — one JSON object per line.

    Memory-safe for large files: reads one line at a time.
    Blank lines are silently skipped.
    Malformed lines produce an error-dict with _parse_error key.
    """

    def count_rows(self, file_path: str) -> int:
        self._validate_path(file_path)
        count = 0
        with open(file_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    count += 1
        return count

    def iter_rows(self, file_path: str) -> Iterator[dict]:
        self._validate_path(file_path)
        with open(file_path, encoding="utf-8") as f:
            for lineno, line in enumerate(f, start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        yield obj
                    else:
                        yield {"_raw": obj, "_line": lineno}
                except json.JSONDecodeError as exc:
                    logger.warning(
                        "jsonl_parse_error: line=%d error=%s", lineno, exc
                    )
                    yield {"_parse_error": str(exc), "_line": lineno}


# ── Parser factory ────────────────────────────────────────────────────────────


def get_parser(source_type: str) -> BaseParser:
    """
    Return the appropriate parser for a given DatasetSourceType string.
    """
    source_type_lower = source_type.lower()
    if source_type_lower == "csv":
        return CSVParser()
    if source_type_lower == "json":
        return JSONParser()
    if source_type_lower in ("jsonl", "api_dump"):
        return JSONLParser()
    raise ValueError(f"Unsupported dataset source type: {source_type!r}")


def detect_format(file_path: str) -> str:
    """
    Detect file format from extension.
    Returns DatasetSourceType string.
    """
    ext = os.path.splitext(file_path)[1].lower()
    mapping = {
        ".csv": "csv",
        ".tsv": "csv",
        ".json": "json",
        ".jsonl": "jsonl",
        ".ndjson": "jsonl",
    }
    return mapping.get(ext, "other")
