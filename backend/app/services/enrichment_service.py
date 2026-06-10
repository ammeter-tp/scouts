"""
Enrichment service.

Crawls company website pages, extracts contacts and signals,
saves everything to the database without creating duplicates.
"""
import logging
import random
import re
import time
from dataclasses import dataclass, field
from urllib.parse import urljoin, urlparse

import httpx
from sqlalchemy.orm import Session

from app.models.company import Company
from app.models.contact import Contact
from app.models.raw_page import RawPage
from app.models.signal import Signal

logger = logging.getLogger(__name__)

# ── paths to crawl ───────────────────────────────────────────────
CRAWL_PATHS = ["/", "/about", "/contact"]

# ── signals derived from path existence ──────────────────────────
PATH_SIGNALS: dict[str, str] = {
    "/blog":     "has_blog",
    "/pricing":  "has_pricing",
    "/careers":  "has_careers",
}

# ── regex patterns ────────────────────────────────────────────────
_RE_EMAIL = re.compile(
    r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}",
    re.IGNORECASE,
)
_RE_PHONE = re.compile(
    # Common phone number formats only (not SVG/CSS coordinates):
    # +1 (800) 555-1234  |  +49 30 12345678  |  (800) 555-1234  |  800-555-1234
    r"""
    (?<!\d)                          # no digit before
    (?:
        \+\d{1,3}[\s\-.]?            # optional country code +1 / +49
    )?
    (?:\(\d{2,4}\)[\s\-.]?)?         # optional area code in parens
    \d{2,4}                          # first group of digits
    [\s\-.]                          # required separator (space / dash / dot)
    \d{3,4}                          # second group
    (?:[\s\-.]?\d{2,4}){0,2}        # optional more groups
    (?!\d)                           # no digit after
    """,
    re.VERBOSE,
)
_RE_LINKEDIN = re.compile(
    r"https?://(?:www\.)?linkedin\.com/(?:company|in)/[^\s\"'>]+",
    re.IGNORECASE,
)
_RE_INSTAGRAM = re.compile(
    r"https?://(?:www\.)?instagram\.com/[^\s\"'>]+",
    re.IGNORECASE,
)
_RE_FACEBOOK = re.compile(
    r"https?://(?:www\.)?facebook\.com/[^\s\"'>]+",
    re.IGNORECASE,
)
_RE_CTA = re.compile(
    r'(?:contact\s+us|get\s+started|request\s+demo|free\s+trial|book\s+a\s+call|try\s+for\s+free)',
    re.IGNORECASE,
)

_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.3 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0",
]

# ── dataclasses ───────────────────────────────────────────────────

@dataclass
class CrawlResult:
    url: str
    html: str
    ok: bool
    status_code: int = 0


@dataclass
class ExtractedData:
    emails: set[str] = field(default_factory=set)
    phones: set[str] = field(default_factory=set)
    linkedin_urls: set[str] = field(default_factory=set)
    instagram_urls: set[str] = field(default_factory=set)
    facebook_urls: set[str] = field(default_factory=set)
    has_cta: bool = False


# ── crawling ──────────────────────────────────────────────────────

def _make_client() -> httpx.Client:
    # verify=False is intentional for the MVP Docker environment which may lack
    # full CA chain. Switch to verify=True (or a cert bundle) in production.
    return httpx.Client(
        timeout=httpx.Timeout(10.0, connect=5.0),
        follow_redirects=True,
        verify=False,
        headers={"User-Agent": random.choice(_USER_AGENTS)},
    )


def crawl_pages(base_url: str, paths: list[str]) -> list[CrawlResult]:
    """Download each path under base_url. Adds a small delay between requests."""
    results: list[CrawlResult] = []

    with _make_client() as client:
        for i, path in enumerate(paths):
            if i > 0:
                time.sleep(random.uniform(1.0, 2.0))

            url = urljoin(base_url.rstrip("/") + "/", path.lstrip("/"))
            try:
                resp = client.get(url)
                ok = resp.status_code < 400
                results.append(CrawlResult(
                    url=url,
                    html=resp.text if ok else "",
                    ok=ok,
                    status_code=resp.status_code,
                ))
                logger.debug("crawled %s → %d", url, resp.status_code)
            except httpx.TimeoutException:
                logger.warning("timeout: %s", url)
                results.append(CrawlResult(url=url, html="", ok=False, status_code=0))
            except Exception as exc:
                logger.warning("error crawling %s: %s", url, exc)
                results.append(CrawlResult(url=url, html="", ok=False, status_code=0))

    return results


# ── extraction ────────────────────────────────────────────────────

_RE_STRIP_TAGS = re.compile(
    r"<(script|style|svg)[^>]*>.*?</\1>",
    re.DOTALL | re.IGNORECASE,
)


def _clean_html(html: str) -> str:
    """Remove script/style/svg blocks before extraction to avoid false positives."""
    return _RE_STRIP_TAGS.sub("", html)


def extract_data(html: str) -> ExtractedData:
    text = _clean_html(html)
    data = ExtractedData()
    data.emails = {m.lower() for m in _RE_EMAIL.findall(text)}
    raw_phones = {m.strip() for m in _RE_PHONE.findall(text)}
    # Keep only matches with at least 7 digits and at most 20 chars
    data.phones = {
        p for p in raw_phones
        if len(p) <= 20 and len(re.findall(r"\d", p)) >= 7
    }
    data.linkedin_urls = set(_RE_LINKEDIN.findall(text))
    data.instagram_urls = set(_RE_INSTAGRAM.findall(text))
    data.facebook_urls = set(_RE_FACEBOOK.findall(text))
    data.has_cta = bool(_RE_CTA.search(text))

    # Filter out obviously wrong "emails" (image extensions, etc.)
    data.emails = {
        e for e in data.emails
        if not re.search(r"\.(png|jpg|jpeg|gif|svg|webp|css|js)$", e, re.I)
    }
    return data


# ── signal detection ──────────────────────────────────────────────

def detect_signals(crawl_results: list[CrawlResult]) -> dict[str, str]:
    """
    Returns {signal_key: signal_value} dict.
    Checks page existence and CTA presence across all pages.
    """
    signals: dict[str, str] = {}
    crawled_paths = {urlparse(r.url).path.rstrip("/") or "/" for r in crawl_results if r.ok}
    all_html = " ".join(r.html for r in crawl_results if r.ok)

    # path-based positive signals
    for path, key in PATH_SIGNALS.items():
        signals[key] = "true" if path in crawled_paths else "false"

    # blog alternative patterns inside HTML
    if signals.get("has_blog") == "false":
        if re.search(r"/blog|/news|/articles|/insights", all_html, re.I):
            signals["has_blog"] = "true"

    # CTA
    has_cta = bool(_RE_CTA.search(all_html))
    if not has_cta:
        signals["no_cta"] = "true"

    # negative blog signal
    if signals.get("has_blog") == "false":
        signals["no_blog"] = "true"

    return signals


# ── persistence (idempotent) ──────────────────────────────────────

def save_raw_pages(db: Session, company_id: int, results: list[CrawlResult]) -> None:
    existing_urls = {
        row.url
        for row in db.query(RawPage.url).filter(RawPage.company_id == company_id).all()
    }
    for r in results:
        if not r.ok or r.url in existing_urls:
            continue
        db.add(RawPage(company_id=company_id, url=r.url, html=r.html))
    db.flush()


def save_contacts(
    db: Session,
    company_id: int,
    data: ExtractedData,
    source_url: str,
) -> None:
    existing_emails = {
        row.email
        for row in db.query(Contact.email).filter(
            Contact.company_id == company_id,
            Contact.email.isnot(None),
        ).all()
    }
    existing_phones = {
        row.phone
        for row in db.query(Contact.phone).filter(
            Contact.company_id == company_id,
            Contact.phone.isnot(None),
        ).all()
    }

    for email in data.emails:
        if email not in existing_emails:
            db.add(Contact(company_id=company_id, email=email, source=source_url))
            existing_emails.add(email)

    for phone in data.phones:
        if phone not in existing_phones:
            db.add(Contact(company_id=company_id, phone=phone, source=source_url))
            existing_phones.add(phone)

    db.flush()


def save_signals(db: Session, company_id: int, signals: dict[str, str]) -> None:
    """Upsert signals: update value if key exists, insert if new."""
    existing = {
        row.key: row
        for row in db.query(Signal).filter(Signal.company_id == company_id).all()
    }
    for key, value in signals.items():
        if key in existing:
            existing[key].value = value
        else:
            db.add(Signal(company_id=company_id, key=key, value=value))
    db.flush()


def update_linkedin(db: Session, company: Company, data: ExtractedData) -> None:
    if not company.linkedin_url and data.linkedin_urls:
        company.linkedin_url = next(iter(data.linkedin_urls))
        db.flush()


# ── main orchestrator ─────────────────────────────────────────────

def run_enrichment(db: Session, company_id: int) -> None:
    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise ValueError(f"Company {company_id} not found")
    if not company.website:
        raise ValueError(f"Company {company_id} has no website")

    # 1. Crawl main pages
    results = crawl_pages(company.website, CRAWL_PATHS)

    # 2. Save raw HTML
    save_raw_pages(db, company_id, results)

    # 3. Merge extraction across all successful pages
    merged = ExtractedData()
    for r in results:
        if r.ok:
            page_data = extract_data(r.html)
            merged.emails |= page_data.emails
            merged.phones |= page_data.phones
            merged.linkedin_urls |= page_data.linkedin_urls
            merged.instagram_urls |= page_data.instagram_urls
            merged.facebook_urls |= page_data.facebook_urls
            merged.has_cta = merged.has_cta or page_data.has_cta

    # 4. Save contacts (dedup)
    save_contacts(db, company_id, merged, company.website)

    # 5. Save signals
    signals = detect_signals(results)
    save_signals(db, company_id, signals)

    # 6. Update linkedin_url on company if found
    update_linkedin(db, company, merged)

    db.commit()
    logger.info(
        "enrichment done: company=%d emails=%d phones=%d signals=%d",
        company_id, len(merged.emails), len(merged.phones), len(signals),
    )
