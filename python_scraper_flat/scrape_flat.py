from __future__ import annotations

import asyncio
import csv
import json
import os
import random
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable
from urllib.parse import urljoin, urlparse, urlunparse

import httpx
import tldextract
from selectolax.parser import HTMLParser

try:
    from playwright.async_api import async_playwright

    _PLAYWRIGHT_IMPORT_OK = True
except Exception:
    async_playwright = None  # type: ignore
    _PLAYWRIGHT_IMPORT_OK = False


# ── Config (env) ──────────────────────────────────────────────────────────────

IN_FILE = os.getenv("IN_FILE", "./free_company_dataset.json")
OUT_FILE = os.getenv("OUT_FILE", "./out_flat.jsonl")

TEST_WEBSITE = os.getenv("TEST_WEBSITE", "").strip()
LIMIT_ROWS = int(os.getenv("LIMIT_ROWS", "0") or "0") or None

FAST_MODE = (os.getenv("FAST_MODE", "0") or "").strip().lower() in ("1", "true", "yes")
SKIP_PLAYWRIGHT = FAST_MODE or (os.getenv("SKIP_PLAYWRIGHT", "0") or "").strip().lower() in (
    "1",
    "true",
    "yes",
)

UNLIMITED = (os.getenv("UNLIMITED", "0") or "").strip().lower() in ("1", "true", "yes")

HTTP_CONCURRENCY = int(os.getenv("HTTP_CONCURRENCY", str(50 if FAST_MODE else 100)))
MAX_PAGES_PER_DOMAIN = int(os.getenv("MAX_PAGES_PER_DOMAIN", str(1 if FAST_MODE else 5)))
MAX_DEPTH = int(os.getenv("MAX_DEPTH", str(0 if FAST_MODE else 2)))
MAX_DISCOVERED_DOMAINS = int(os.getenv("MAX_DISCOVERED_DOMAINS", "200"))

if UNLIMITED:
    # Experimental mode: lift caps aggressively (still bounded to avoid runaway).
    # Intended for single-site experiments.
    HTTP_CONCURRENCY = int(os.getenv("HTTP_CONCURRENCY", "200"))
    MAX_PAGES_PER_DOMAIN = int(os.getenv("MAX_PAGES_PER_DOMAIN", "60"))
    MAX_DEPTH = int(os.getenv("MAX_DEPTH", "6"))
    MAX_DISCOVERED_DOMAINS = int(os.getenv("MAX_DISCOVERED_DOMAINS", "5000"))

REQUEST_TIMEOUT_MS = int(os.getenv("REQUEST_TIMEOUT_MS", str(6000 if FAST_MODE else 12000)))
PLAYWRIGHT_CONCURRENCY = int(os.getenv("PLAYWRIGHT_CONCURRENCY", "3"))

MIN_VISIBLE_TEXT_CHARS = int(os.getenv("MIN_VISIBLE_TEXT_CHARS", "600"))
MIN_READABILITY_CHARS = int(os.getenv("MIN_READABILITY_CHARS", "300"))

RETRIES = int(os.getenv("RETRIES", "1"))

if UNLIMITED:
    REQUEST_TIMEOUT_MS = int(os.getenv("REQUEST_TIMEOUT_MS", "25000"))
    PLAYWRIGHT_CONCURRENCY = int(os.getenv("PLAYWRIGHT_CONCURRENCY", "6"))
    RETRIES = int(os.getenv("RETRIES", "2"))

USER_AGENT = os.getenv(
    "USER_AGENT",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123 Safari/537.36",
)


# ── Filtering ────────────────────────────────────────────────────────────────

EXCLUDE_URL_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"/(logout|log-out|signout|sign-out)\b", re.I),
    re.compile(r"/(cart|checkout|basket)\b", re.I),
    re.compile(r"/(wp-admin|wp-login)\b", re.I),
    re.compile(r"/(search|s)\b", re.I),
    re.compile(r"calendar", re.I),
    re.compile(r"/feed\b", re.I),
    re.compile(r"/tag/", re.I),
    re.compile(r"/category/", re.I),
]

EXCLUDE_QUERY_KEYS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "gclid",
    "fbclid",
    "yclid",
    "mc_cid",
    "mc_eid",
    "ref",
    "ref_src",
    "sort",
    "order",
    "page",
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_text(s: Any) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip()


def normalize_website_to_url(website_raw: Any) -> str | None:
    if website_raw is None:
        return None
    s = str(website_raw).strip()
    if not s or s.lower() == "null":
        return None
    if "@" in s:
        return None
    if re.match(r"^https?://", s, re.I):
        return s
    s = re.sub(r"^www\.", "", s, flags=re.I)
    return f"https://{s}"


def row_url(row: dict[str, Any]) -> str | None:
    """
    Input datasets may use `website` or `url`.
    We accept either and normalize to a URL with scheme.
    """
    return normalize_website_to_url(row.get("website") or row.get("url"))


def _first_or_none(values: list[str]) -> str | None:
    for v in values:
        vv = clean_text(v)
        if vv:
            return vv
    return None


def website_key(v: Any) -> str:
    if v is None:
        return ""
    s = str(v).strip().lower()
    if not s or s == "null":
        return ""
    s = re.sub(r"^https?://", "", s, flags=re.I)
    s = re.sub(r"^www\.", "", s, flags=re.I)
    s = re.split(r"[/?#]", s, maxsplit=1)[0] or s
    return s


def canonicalize_url(u: str) -> str | None:
    try:
        url = urlparse(u)
        if not url.scheme or not url.netloc:
            return None
        q = []
        for kv in (url.query or "").split("&"):
            if not kv:
                continue
            k = kv.split("=", 1)[0].lower()
            if k in EXCLUDE_QUERY_KEYS:
                continue
            q.append(kv)
        path = url.path or "/"
        if path != "/" and path.endswith("/"):
            path = path[:-1]
        rebuilt = urlunparse((url.scheme, url.netloc, path, "", "&".join(q), ""))
        return rebuilt
    except Exception:
        return None


_tld = tldextract.TLDExtract(cache_dir=os.path.join(os.path.dirname(__file__), ".tldextract-cache"))


def registrable_domain(u: str) -> str | None:
    try:
        ext = _tld(u)
        if ext.domain and ext.suffix:
            return f"{ext.domain}.{ext.suffix}".lower()
        host = urlparse(u).hostname
        return host.lower() if host else None
    except Exception:
        return None


def same_registrable_domain(a: str, b: str) -> bool:
    da = registrable_domain(a)
    db = registrable_domain(b)
    return bool(da and db and da == db)


def is_excluded_url(u: str) -> bool:
    if not u:
        return True
    for pat in EXCLUDE_URL_PATTERNS:
        if pat.search(u):
            return True
    return False


def to_absolute_url(href: str | None, base_url: str) -> str | None:
    if not href:
        return None
    h = str(href).strip()
    if not h:
        return None
    if h.startswith("#"):
        return None
    if h.lower().startswith("javascript:"):
        return None
    if h.lower().startswith(("mailto:", "tel:")):
        return None
    try:
        return urljoin(base_url, h)
    except Exception:
        return None


# ── HTTP fetch ───────────────────────────────────────────────────────────────


@dataclass
class FetchOut:
    ok: bool
    status: int
    final_url: str
    body: str
    content_type: str
    used: str


async def fetch_with_timeout(client: httpx.AsyncClient, url: str) -> FetchOut:
    r = await client.get(url, follow_redirects=True)
    content_type = (r.headers.get("content-type") or "").strip()
    text = r.text if r.text is not None else ""
    return FetchOut(ok=r.is_success, status=r.status_code, final_url=str(r.url), body=text, content_type=content_type, used="http")


async def fetch_html(client: httpx.AsyncClient, url: str) -> FetchOut:
    tries: list[str] = [url]
    if url.startswith("https://"):
        tries.append(url.replace("https://", "http://", 1))

    last_exc: Exception | None = None
    for candidate in tries:
        for attempt in range(RETRIES + 1):
            try:
                return await fetch_with_timeout(client, candidate)
            except Exception as e:
                last_exc = e
                await asyncio.sleep(0.25 * (attempt + 1))
    raise last_exc or RuntimeError("fetch failed")


def looks_like_js_only(html: str) -> bool:
    if not html:
        return True
    lower = html.lower()
    if "please enable javascript" in lower or "enable javascript" in lower:
        return True
    spa_signals = ('id="__next"', 'id="root"', "data-reactroot", "__next_data__", "webpackjsonp")
    hits = sum(1 for s in spa_signals if s in lower)
    text = clean_text(HTMLParser(html).text())
    if len(text) < MIN_VISIBLE_TEXT_CHARS:
        return True
    return hits >= 2


def is_anti_bot_page(html: str, status: int = 0) -> bool:
    lower = str(html or "").lower()
    if status in (403, 429):
        return True
    markers = (
        "cloudflare",
        "just a moment",
        "security verification",
        "enable javascript and cookies to continue",
        "__cf_chl_",
        "cf-challenge",
        "captcha",
        "perimeterx",
        "incapsula",
        "datadome",
        "attention required",
    )
    return any(m in lower for m in markers)


# ── Playwright fallback ───────────────────────────────────────────────────────


class PlaywrightPool:
    def __init__(self, concurrency: int) -> None:
        self._sem = asyncio.Semaphore(max(1, concurrency))
        self._pw = None
        self._browser = None

    async def start(self) -> None:
        if SKIP_PLAYWRIGHT:
            return
        if not _PLAYWRIGHT_IMPORT_OK:
            raise RuntimeError("playwright is not installed/importable (pip install -r requirements.txt)")
        assert async_playwright is not None
        self._pw = await async_playwright().start()
        self._browser = await self._pw.chromium.launch(
            headless=True,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--no-default-browser-check",
                "--disable-dev-shm-usage",
            ],
        )

    async def stop(self) -> None:
        try:
            if self._browser:
                await self._browser.close()
        finally:
            self._browser = None
            if self._pw:
                await self._pw.stop()
            self._pw = None

    async def fetch(self, url: str) -> FetchOut:
        if SKIP_PLAYWRIGHT:
            raise RuntimeError("SKIP_PLAYWRIGHT enabled")
        if not self._browser:
            raise RuntimeError("PlaywrightPool not started")
        async with self._sem:
            context = await self._browser.new_context(
                user_agent=USER_AGENT,
                viewport={"width": 1280, "height": 720},
                locale="en-US",
                timezone_id="America/New_York",
                extra_http_headers={
                    "accept-language": "en-US,en;q=0.9",
                    "upgrade-insecure-requests": "1",
                    "sec-ch-ua-platform": '"Windows"',
                    "sec-ch-ua-mobile": "?0",
                },
            )
            await context.add_init_script("Object.defineProperty(navigator, 'webdriver', { get: () => undefined });")
            page = await context.new_page()
            try:
                resp = await page.goto(url, wait_until="domcontentloaded", timeout=REQUEST_TIMEOUT_MS)
                try:
                    await page.wait_for_load_state("networkidle", timeout=REQUEST_TIMEOUT_MS)
                except Exception:
                    pass

                html = await page.content()
                for i in range(2):
                    status = int(resp.status) if resp else 0
                    if not is_anti_bot_page(html, status):
                        break
                    await page.wait_for_timeout(6000 + i * 2000)
                    try:
                        resp = await page.reload(wait_until="domcontentloaded", timeout=REQUEST_TIMEOUT_MS)
                    except Exception:
                        pass
                    try:
                        await page.wait_for_load_state("networkidle", timeout=REQUEST_TIMEOUT_MS)
                    except Exception:
                        pass
                    html = await page.content()

                final_url = page.url
                status = int(resp.status) if resp else 0
                ok = bool(resp and resp.ok)
                return FetchOut(ok=ok, status=status, final_url=final_url, body=html, content_type="text/html", used="playwright")
            finally:
                try:
                    await page.close()
                finally:
                    await context.close()


# ── Extraction helpers ────────────────────────────────────────────────────────


def _first_attr(tree: HTMLParser, css: str, attr: str) -> str:
    n = tree.css_first(css)
    if not n:
        return ""
    return (n.attributes.get(attr) or "").strip()


def _first_text(tree: HTMLParser, css: str) -> str:
    n = tree.css_first(css)
    if not n:
        return ""
    return clean_text(n.text())


def extract_meta_text_and_jsonld(html: str, page_url: str) -> dict[str, Any]:
    tree = HTMLParser(html)
    title = _first_text(tree, "title")
    meta_description = _first_attr(tree, 'meta[name="description"]', "content")
    og_title = _first_attr(tree, 'meta[property="og:title"]', "content")
    og_description = _first_attr(tree, 'meta[property="og:description"]', "content")
    lang = _first_attr(tree, "html", "lang")

    jsonld_raw: list[str] = []
    for n in tree.css('script[type="application/ld+json"]'):
        t = (n.text() or "").strip()
        if t:
            jsonld_raw.append(t)

    body_text = clean_text(tree.text())
    footer_text = clean_text(_first_text(tree, "footer, #footer, .footer"))
    header_text = clean_text(_first_text(tree, "header, #header, .header"))

    # Readability-like behavior: we don't pull in a heavy dependency here.
    # Keep parity-ish: if body is huge and footer/header are noisy, we still
    # provide a snippet based on body_text.
    main_text = body_text
    if len(main_text) < MIN_READABILITY_CHARS:
        main_text = body_text
    snippet = main_text[:5000]
    return {
        "meta": {
            "title": title,
            "metaDescription": meta_description,
            "ogTitle": og_title,
            "ogDescription": og_description,
            "lang": lang,
        },
        "jsonLdRaw": jsonld_raw,
        "mainText": main_text,
        "bodyText": body_text,
        "footerText": footer_text,
        "headerText": header_text,
        "snippet": snippet,
    }


_EMAIL_RE = re.compile(r"([a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,})", re.I)
_PHONE_RE = re.compile(r"\+?[\d][\d\s\-\.\(\)]{8,18}[\d]")


def extract_links(html: str, base_url: str) -> dict[str, list[str]]:
    tree = HTMLParser(html)
    internal: list[str] = []
    external: list[str] = []
    seen: set[str] = set()
    for a in tree.css("a[href]"):
        href = a.attributes.get("href")
        u = to_absolute_url(href, base_url)
        if not u:
            continue
        cu = canonicalize_url(u) or u
        if not cu or cu in seen:
            continue
        seen.add(cu)
        if is_excluded_url(cu):
            continue
        if same_registrable_domain(cu, base_url):
            internal.append(cu)
        else:
            external.append(cu)
    return {"internal": internal, "external": external}


def pick_important_internal_pages(urls: Iterable[str]) -> list[str]:
    # crude prioritization similar to the JS script
    keys = [
        ("contact", 0),
        ("about", 1),
        ("company", 2),
        ("team", 3),
        ("pricing", 4),
        ("careers", 5),
        ("jobs", 6),
        ("blog", 7),
        ("product", 8),
        ("services", 9),
        ("solutions", 10),
        ("customers", 11),
        ("case-studies", 12),
        ("case", 13),
        ("docs", 20),
    ]
    scored: list[tuple[int, str]] = []
    for u in urls:
        path = ""
        try:
            path = (urlparse(u).path or "/").lower()
        except Exception:
            path = ""
        score = 100
        for k, s in keys:
            if k in path:
                score = min(score, s)
        scored.append((score, u))
    scored.sort(key=lambda x: (x[0], len(x[1])))
    return [u for _, u in scored]


def extract_social_from_urls(urls: Iterable[str]) -> dict[str, str | None]:
    out: dict[str, str | None] = {
        "linkedin": None,
        "facebook": None,
        "instagram": None,
        "x": None,
        "youtube": None,
        "github": None,
    }
    for u in urls:
        lu = u.lower()
        if "linkedin.com/" in lu and out["linkedin"] is None:
            out["linkedin"] = u
        elif "facebook.com/" in lu and out["facebook"] is None:
            out["facebook"] = u
        elif "instagram.com/" in lu and out["instagram"] is None:
            out["instagram"] = u
        elif ("twitter.com/" in lu or "x.com/" in lu) and out["x"] is None:
            out["x"] = u
        elif ("youtube.com/" in lu or "youtu.be/" in lu) and out["youtube"] is None:
            out["youtube"] = u
        elif "github.com/" in lu and out["github"] is None:
            out["github"] = u
    return out


def extract_from_jsonld(jsonld_raw: list[str]) -> dict[str, Any]:
    name = None
    url = None
    telephone = None
    same_as: list[str] = []
    addresses: list[str] = []

    def _collect(obj: Any) -> None:
        nonlocal name, url, telephone, same_as, addresses
        if isinstance(obj, dict):
            t = str(obj.get("@type") or "")
            if not name and isinstance(obj.get("name"), str):
                name = obj.get("name")
            if not url and isinstance(obj.get("url"), str):
                url = obj.get("url")
            if not telephone and isinstance(obj.get("telephone"), str):
                telephone = obj.get("telephone")
            sa = obj.get("sameAs")
            if isinstance(sa, str):
                same_as.append(sa)
            elif isinstance(sa, list):
                for x in sa:
                    if isinstance(x, str):
                        same_as.append(x)
            addr = obj.get("address")
            if isinstance(addr, dict):
                # try a compact formatted address
                parts = []
                for k in ("streetAddress", "addressLocality", "addressRegion", "postalCode", "addressCountry"):
                    v = addr.get(k)
                    if isinstance(v, str) and v.strip():
                        parts.append(v.strip())
                if parts:
                    addresses.append(", ".join(parts))
            elif isinstance(addr, list):
                for a in addr:
                    _collect({"address": a})

            for v in obj.values():
                _collect(v)
        elif isinstance(obj, list):
            for x in obj:
                _collect(x)

    for raw in jsonld_raw:
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        _collect(parsed)

    # de-dupe
    same_as = [x for x in dict.fromkeys([s.strip() for s in same_as if isinstance(s, str) and s.strip()]).keys()]
    addresses = [x for x in dict.fromkeys([a.strip() for a in addresses if isinstance(a, str) and a.strip()]).keys()]
    return {"name": name, "url": url, "telephone": telephone, "sameAs": same_as, "addresses": addresses}


def extract_contacts_social_offerings(text: str, html: str, base_url: str) -> dict[str, Any]:
    emails: set[str] = set()
    phones: set[str] = set()
    phones_raw: set[str] = set()
    fax: set[str] = set()
    addresses_text: set[str] = set()

    for m in _EMAIL_RE.finditer(text or ""):
        e = m.group(1).lower()
        if "example." in e or e.endswith((".png", ".jpg", ".jpeg", ".gif", ".webp")):
            continue
        emails.add(e)

    # mailto/tel links
    tree = HTMLParser(html)
    for a in tree.css("a[href]"):
        href = (a.attributes.get("href") or "").strip()
        if href.lower().startswith("mailto:"):
            v = href[7:].split("?", 1)[0].strip().lower()
            if v:
                emails.add(v)
        elif href.lower().startswith("tel:"):
            v = href[4:].split("?", 1)[0].strip()
            if v:
                phones_raw.add(v)

    for m in _PHONE_RE.finditer(text or ""):
        p = clean_text(m.group(0))
        if not p:
            continue
        digits = re.sub(r"\D", "", p)
        if 8 <= len(digits) <= 15:
            phones.add(p)

    # naive fax extraction (best-effort)
    for m in re.finditer(r"(?:fax[:\s]+)(\+?[\d][\d\s\-\.\(\)]{7,22})", text or "", flags=re.I):
        f = clean_text(m.group(1))
        if f:
            fax.add(f)

    # extremely naive address candidates from footer text (bounded)
    for m in re.finditer(r"\b\d{1,6}\s+[^,\n]{3,80},\s*[^,\n]{2,60}\b", text or ""):
        addresses_text.add(clean_text(m.group(0)))
        if len(addresses_text) > 50:
            break

    # offerings keywords (simple heuristic: words from headings/strong)
    offerings: set[str] = set()
    for n in tree.css("h1, h2, h3, strong, b"):
        t = clean_text(n.text())
        if not t:
            continue
        if 3 <= len(t) <= 80:
            offerings.add(t)
        if len(offerings) >= 200:
            break

    links = extract_links(html, base_url)
    social = extract_social_from_urls(links["external"])

    product_links: dict[str, str] = {}
    for u in links["internal"]:
        try:
            path = (urlparse(u).path or "").lower()
        except Exception:
            path = ""
        if "product" in path:
            product_links.setdefault(u, "product")
        if len(product_links) >= 200:
            break

    return {
        "emails": sorted(emails)[:50],
        "phones": sorted(phones)[:50],
        "phones_raw": sorted(phones_raw)[:50],
        "fax": sorted(fax)[:50],
        "addresses_text": sorted(addresses_text)[:50],
        "social": social,
        "offerings_keywords": sorted(offerings)[:200],
        "product_links": [{"url": u, "text": t} for u, t in list(product_links.items())[:200]],
        "links_internal": links["internal"][:500],
        "links_external": links["external"][:500],
    }


def extract_discovered_domains(urls: list[str], base_url: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    base_d = registrable_domain(base_url) or ""
    for u in urls:
        d = registrable_domain(u)
        if not d:
            continue
        if d == base_d:
            continue
        if d in seen:
            continue
        seen.add(d)
        out.append(d)
        if len(out) >= MAX_DISCOVERED_DOMAINS:
            break
    return out


# ── Crawl ────────────────────────────────────────────────────────────────────


async def crawl_website(
    *,
    input_row: dict[str, Any],
    start_url: str,
    client: httpx.AsyncClient,
    pw_pool: PlaywrightPool | None,
) -> dict[str, Any]:
    start = start_url.rstrip("/")
    pages: list[dict[str, Any]] = []
    link_objects: list[dict[str, Any]] = []

    queue: list[dict[str, Any]] = [{"url": start, "depth": 0}]
    seen: set[str] = {start}
    important_pages: set[str] = set()
    external_urls: set[str] = set()

    used_js_rendering = False
    anti_bot_detected = False
    final_url = start
    status = 0
    error: str | None = None

    jsonld_all: list[str] = []
    emails: set[str] = set()
    phones: set[str] = set()
    phones_raw: set[str] = set()
    fax: set[str] = set()
    addresses_text: set[str] = set()
    offerings: set[str] = set()
    social: dict[str, str | None] = {
        "linkedin": None,
        "facebook": None,
        "instagram": None,
        "x": None,
        "youtube": None,
        "github": None,
    }
    product_links: dict[str, str] = {}

    while queue and len(pages) < MAX_PAGES_PER_DOMAIN:
        item = queue.pop(0)
        url = item["url"]
        depth = int(item.get("depth") or 0)

        # fetch via http, maybe via playwright
        fetched: FetchOut | None = None
        try:
            fetched = await fetch_html(client, url)
        except Exception as exc:
            error = f"http_error:{type(exc).__name__}"
            pages.append({"url": url, "status": 0, "used": "http", "error": str(exc)[:2000]})
            continue

        html = fetched.body or ""
        status = fetched.status
        final_url = fetched.final_url or url
        anti = is_anti_bot_page(html, status)
        js_only = (not anti) and looks_like_js_only(html)

        if (anti or js_only) and (not SKIP_PLAYWRIGHT) and pw_pool is not None:
            try:
                fetched_pw = await pw_pool.fetch(url)
                used_js_rendering = True
                fetched = fetched_pw
                html = fetched.body or ""
                status = fetched.status
                final_url = fetched.final_url or final_url
                anti = is_anti_bot_page(html, status)
                js_only = (not anti) and looks_like_js_only(html)
            except Exception as exc:
                # Keep HTTP response; mark it so caller can see why fallback failed
                pages.append(
                    {
                        "url": url,
                        "status": status,
                        "final_url": final_url,
                        "used": fetched.used,
                        "anti_bot": anti,
                        "js_only": js_only,
                        "playwright_error": str(exc)[:2000],
                    }
                )
                continue

        anti_bot_detected = anti_bot_detected or anti

        meta = extract_meta_text_and_jsonld(html, final_url)
        jsonld_all.extend(meta["jsonLdRaw"])

        contacts = extract_contacts_social_offerings(meta["mainText"], html, final_url)
        for e in contacts["emails"]:
            emails.add(e)
        for p in contacts["phones"]:
            phones.add(p)
        for pr in contacts["phones_raw"]:
            phones_raw.add(pr)
        for f in contacts["fax"]:
            fax.add(f)
        for a in contacts["addresses_text"]:
            addresses_text.add(a)
        for k in contacts["offerings_keywords"]:
            offerings.add(k)
        for k, v in (contacts["social"] or {}).items():
            if v and not social.get(k):
                social[k] = v
        for pl in contacts["product_links"]:
            u = pl.get("url")
            t = pl.get("text") or ""
            if u and u not in product_links:
                product_links[u] = t

        # link graph for future pages
        internal = contacts["links_internal"]
        external = contacts["links_external"]
        for x in external:
            external_urls.add(x)

        prioritized = pick_important_internal_pages([u for u in internal if u not in seen])
        for u in prioritized[:25]:
            important_pages.add(u)

        if depth < MAX_DEPTH:
            for nxt in prioritized:
                if len(pages) + len(queue) >= MAX_PAGES_PER_DOMAIN:
                    break
                if nxt in seen:
                    continue
                seen.add(nxt)
                queue.append({"url": nxt, "depth": depth + 1})

        pages.append(
            {
                "url": url,
                "status": status,
                "final_url": final_url,
                "used": fetched.used,
                "content_type": fetched.content_type,
                "anti_bot": anti,
                "js_only": js_only,
                "snippet": meta["snippet"][:2000],
            }
        )

        # polite jitter
        await asyncio.sleep(0.05 + random.random() * 0.1)

    jsonld_extract = extract_from_jsonld(jsonld_all)
    if jsonld_extract.get("telephone"):
        phones.add(str(jsonld_extract["telephone"]))
    for s in jsonld_extract.get("sameAs") or []:
        ls = str(s).lower()
        if "linkedin.com" in ls and not social["linkedin"]:
            social["linkedin"] = s
        elif "facebook.com" in ls and not social["facebook"]:
            social["facebook"] = s
        elif "instagram.com" in ls and not social["instagram"]:
            social["instagram"] = s
        elif ("twitter.com" in ls or "x.com" in ls) and not social["x"]:
            social["x"] = s
        elif ("youtube.com" in ls or "youtu.be" in ls) and not social["youtube"]:
            social["youtube"] = s
        elif "github.com" in ls and not social["github"]:
            social["github"] = s

    discovered_domains = extract_discovered_domains(list(external_urls), final_url or start)

    best_description = ""
    for p in pages:
        if p.get("anti_bot"):
            continue
        sn = str(p.get("snippet") or "")
        if len(sn) > len(best_description):
            best_description = sn

    emails_l = sorted(emails)[:50]
    phones_l = sorted(phones)[:50]
    fax_l = sorted(fax)[:50]
    addresses_jsonld = [clean_text(a) for a in (jsonld_extract.get("addresses") or []) if clean_text(a)]
    addresses_text_l = [clean_text(a) for a in sorted(addresses_text) if clean_text(a)]
    addresses_all = list(dict.fromkeys((addresses_jsonld + addresses_text_l)))[:50]

    return {
        # Original dataset columns
        "id": input_row.get("id"),
        "website": start,
        "name": input_row.get("name"),
        "founded": input_row.get("founded"),
        "size": input_row.get("size"),
        "locality": input_row.get("locality"),
        "region": input_row.get("region"),
        "country": input_row.get("country"),
        "industry": input_row.get("industry"),
        "linkedin_url": input_row.get("linkedin_url"),
        # Parsed / enriched fields
        "phone": _first_or_none(phones_l),
        "email": _first_or_none(emails_l),
        "fax": _first_or_none(fax_l),
        "addresses": addresses_all,
        "keywords": sorted(offerings)[:200],
        "social_linkedin": social.get("linkedin"),
        "social_facebook": social.get("facebook"),
        "social_instagram": social.get("instagram"),
        "social_x": social.get("x"),
        "social_youtube": social.get("youtube"),
        "social_github": social.get("github"),
        # Useful crawl metadata
        "final_url": final_url,
        "status_code": status,
        "pages_crawled": len(pages),
        "used_js_rendering": used_js_rendering,
        "anti_bot": anti_bot_detected,
        "error": error,
        "enriched_at": now_iso(),
        # Keep full lists for downstream quality checks (optional)
        "emails": emails_l,
        "phones": phones_l,
        "faxes": fax_l,
    }


# ── Resume helpers ────────────────────────────────────────────────────────────


def load_already_processed_ids(out_file: str) -> set[str]:
    ids: set[str] = set()
    if not os.path.exists(out_file):
        return ids
    try:
        with open(out_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    k = website_key((obj or {}).get("website") or (obj or {}).get("url"))
                    if k:
                        ids.add(k)
                except Exception:
                    continue
    except Exception:
        return ids
    return ids


def iter_csv_rows(path: str) -> Iterable[dict[str, Any]]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield dict(row)


def iter_jsonl_rows(path: str) -> Iterable[dict[str, Any]]:
    """
    Stream JSONL (one JSON object per line).
    Note: some datasets may be JSONL despite having a `.json` extension.
    """
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            s = line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s)
            except Exception:
                continue
            if isinstance(obj, dict):
                yield obj


def iter_input_rows(path: str) -> Iterable[dict[str, Any]]:
    lower = path.lower()
    if lower.endswith(".csv"):
        return iter_csv_rows(path)
    if lower.endswith(".jsonl"):
        return iter_jsonl_rows(path)
    if lower.endswith(".json"):
        # Prefer JSONL streaming for huge files; if it is a JSON array,
        # user should convert to JSONL for streaming performance.
        return iter_jsonl_rows(path)
    return iter_jsonl_rows(path)


async def main() -> int:
    print(f"[{now_iso()}] start")
    print(f"IN_FILE={IN_FILE}")
    print(f"OUT_FILE={OUT_FILE}")
    if LIMIT_ROWS is not None:
        print(f"LIMIT_ROWS={LIMIT_ROWS}")
    print(
        "FAST_MODE=%s SKIP_PLAYWRIGHT=%s REQUEST_TIMEOUT_MS=%s PLAYWRIGHT_CONCURRENCY=%s"
        % (FAST_MODE, SKIP_PLAYWRIGHT, REQUEST_TIMEOUT_MS, PLAYWRIGHT_CONCURRENCY)
    )
    print(
        "HTTP_CONCURRENCY=%s MAX_PAGES_PER_DOMAIN=%s MAX_DEPTH=%s MAX_DISCOVERED_DOMAINS=%s"
        % (HTTP_CONCURRENCY, MAX_PAGES_PER_DOMAIN, MAX_DEPTH, MAX_DISCOVERED_DOMAINS)
    )

    processed = load_already_processed_ids(OUT_FILE)
    if processed:
        print(f"resume: loaded {len(processed)} processed ids from {OUT_FILE}")

    timeout = httpx.Timeout(REQUEST_TIMEOUT_MS / 1000.0, connect=min(10.0, REQUEST_TIMEOUT_MS / 1000.0))
    limits = httpx.Limits(max_keepalive_connections=HTTP_CONCURRENCY, max_connections=HTTP_CONCURRENCY * 2)
    headers = {
        "user-agent": USER_AGENT,
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "accept-language": "en-US,en;q=0.9",
    }

    sem = asyncio.Semaphore(max(1, HTTP_CONCURRENCY))
    pw_pool = PlaywrightPool(PLAYWRIGHT_CONCURRENCY) if not SKIP_PLAYWRIGHT else None
    if pw_pool:
        await pw_pool.start()

    total = 0
    skipped = 0
    done = 0

    try:
        async with httpx.AsyncClient(timeout=timeout, headers=headers, limits=limits, follow_redirects=True, verify=False) as client:
            # Mode selection:
            # - If LIMIT_ROWS is set or IN_FILE exists, prefer dataset mode.
            # - Use TEST_WEBSITE only when explicitly running single-site mode.
            dataset_mode = (LIMIT_ROWS is not None) or os.path.exists(IN_FILE)

            # test mode (single website)
            if TEST_WEBSITE and not dataset_mode:
                print(f"TEST_WEBSITE={TEST_WEBSITE}")
                url = normalize_website_to_url(TEST_WEBSITE)
                if not url:
                    print("TEST_WEBSITE invalid")
                    return 2
                row = {
                    "id": url,
                    "website": url,
                    "name": None,
                    "founded": None,
                    "size": None,
                    "locality": None,
                    "region": None,
                    "country": None,
                    "industry": None,
                    "linkedin_url": None,
                }
                obj = await crawl_website(input_row=row, start_url=url, client=client, pw_pool=pw_pool)
                with open(OUT_FILE, "a", encoding="utf-8") as out:
                    out.write(json.dumps(obj, ensure_ascii=False) + "\n")
                print(f"done: {url}")
                return 0

            # dataset mode
            if not os.path.exists(IN_FILE):
                print(f"Input file not found: {IN_FILE}")
                return 2

            out_f = open(OUT_FILE, "a", encoding="utf-8")

            async def run_one(row: dict[str, Any]) -> None:
                nonlocal done
                website = row_url(row)
                if not website:
                    return
                obj = await crawl_website(input_row=row, start_url=website, client=client, pw_pool=pw_pool)
                out_f.write(json.dumps(obj, ensure_ascii=False) + "\n")
                done += 1
                if done % 50 == 0:
                    out_f.flush()
                    print(f"[{now_iso()}] progress done={done} total={total} skipped={skipped}")

            tasks: set[asyncio.Task[None]] = set()

            for row in iter_input_rows(IN_FILE):
                if LIMIT_ROWS is not None and total >= LIMIT_ROWS:
                    break
                total += 1

                k = website_key(row.get("website") or row.get("url"))
                if k and k in processed:
                    skipped += 1
                    continue
                if k:
                    processed.add(k)

                async def _wrapped(r=row) -> None:
                    async with sem:
                        await run_one(r)

                t = asyncio.create_task(_wrapped())
                tasks.add(t)
                t.add_done_callback(lambda x: tasks.discard(x))  # type: ignore[arg-type]

                # backpressure
                while len(tasks) >= HTTP_CONCURRENCY * 2:
                    await asyncio.sleep(0.05)

            if tasks:
                await asyncio.gather(*tasks)
            out_f.flush()
            out_f.close()

    finally:
        if pw_pool:
            await pw_pool.stop()

    print(f"[{now_iso()}] finished total={total} skipped={skipped} done={done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

