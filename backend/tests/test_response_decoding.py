from __future__ import annotations

import gzip

from app.discovery.fetch.text_decode import decode_text_body, maybe_decompress


def test_maybe_decompress_gzip_by_magic_bytes() -> None:
    src = b"<rss><channel><item><title>Acme</title></item></channel></rss>"
    compressed = gzip.compress(src)
    out = maybe_decompress(compressed, headers={})
    assert out == src


def test_decode_text_body_uses_charset_header() -> None:
    text = "Muenchen Unternehmen"
    body = text.encode("latin-1")
    decoded = decode_text_body(
        body,
        headers={"content-type": "text/html; charset=latin-1"},
    )
    assert decoded == text


def test_decode_text_body_handles_gzip_and_utf8() -> None:
    text = "<?xml version='1.0' encoding='utf-8'?><rss><channel></channel></rss>"
    compressed = gzip.compress(text.encode("utf-8"))
    decoded = decode_text_body(
        compressed,
        headers={"content-encoding": "gzip", "content-type": "application/rss+xml"},
    )
    assert "<rss>" in decoded

