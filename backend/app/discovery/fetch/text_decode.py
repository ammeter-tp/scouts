from __future__ import annotations

import gzip
import re
import zlib
from typing import Any

_CHARSET_RE = re.compile(r"charset=([a-zA-Z0-9_\-]+)", re.IGNORECASE)
_XML_DECL_RE = re.compile(r"<\?xml[^>]*encoding=['\"]([^'\"]+)['\"]", re.IGNORECASE)


def maybe_decompress(body: bytes, headers: dict[str, Any] | None = None) -> bytes:
    """
    Best-effort content decompression for persisted raw artifacts.
    Handles gzip/deflate from headers and magic-byte sniffing fallback.
    """
    if not body:
        return body

    encoding = ""
    if headers:
        encoding = str(headers.get("content-encoding") or headers.get("Content-Encoding") or "").lower()

    try:
        if "gzip" in encoding:
            return gzip.decompress(body)
        if "deflate" in encoding:
            return zlib.decompress(body)
        if "br" in encoding:
            try:
                import brotli  # type: ignore

                return brotli.decompress(body)
            except Exception:
                return body
    except Exception:
        # Fall through to magic-byte sniffing.
        pass

    # Magic-byte fallback for compressed payloads with missing headers.
    try:
        if len(body) > 2 and body[0] == 0x1F and body[1] == 0x8B:
            return gzip.decompress(body)
    except Exception:
        pass

    try:
        # zlib/deflate typical headers: 0x78 0x01 / 0x9C / 0xDA
        if len(body) > 2 and body[0] == 0x78 and body[1] in (0x01, 0x5E, 0x9C, 0xDA):
            return zlib.decompress(body)
    except Exception:
        pass

    return body


def decode_text_body(
    body: bytes,
    headers: dict[str, Any] | None = None,
    default_encoding: str = "utf-8",
) -> str:
    """
    Decode response bytes into text, using:
      1) optional decompression
      2) charset from Content-Type
      3) XML declaration encoding
      4) utf-8 fallback
    """
    data = maybe_decompress(body, headers=headers)

    encodings: list[str] = []
    if headers:
        content_type = str(headers.get("content-type") or headers.get("Content-Type") or "")
        match = _CHARSET_RE.search(content_type)
        if match:
            encodings.append(match.group(1))

    head = data[:200].decode("ascii", errors="ignore")
    xml_match = _XML_DECL_RE.search(head)
    if xml_match:
        encodings.append(xml_match.group(1))

    encodings.extend([default_encoding, "utf-8", "latin-1"])
    seen: set[str] = set()
    ordered = [e for e in encodings if not (e.lower() in seen or seen.add(e.lower()))]

    for enc in ordered:
        try:
            return data.decode(enc)
        except Exception:
            continue
    return data.decode("utf-8", errors="replace")

