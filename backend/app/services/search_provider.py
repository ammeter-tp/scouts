"""
Search provider stub.

Generates realistic-looking companies based on search params.
No real scraping — pure test data with correct structure.
Replace with real provider (SerpAPI, scraping, etc.) later.
"""
import random
import re
from dataclasses import dataclass, field


@dataclass
class RawCompany:
    name: str
    domain: str
    website: str
    description: str
    industry: str
    country: str
    city: str
    company_size: str
    linkedin_url: str | None = None


_INDUSTRIES = {
    "marketing": ["marketing", "growth", "digital", "creative", "brand", "media"],
    "saas": ["saas", "software", "tech", "cloud", "platform", "ai"],
    "fintech": ["fintech", "finance", "payment", "banking", "capital", "invest"],
    "ecommerce": ["shop", "store", "commerce", "retail", "market", "trade"],
    "agency": ["agency", "studio", "lab", "works", "group", "partners"],
    "default": ["solutions", "consulting", "services", "ventures", "hub", "core"],
}

_TLDS = [".com", ".io", ".co", ".agency", ".dev", ".tech"]

_SIZES = ["1-10", "10-50", "50-200", "200-500"]

_DESCRIPTIONS = [
    "We help B2B companies grow their revenue through data-driven strategies.",
    "A full-service agency focused on digital transformation and growth.",
    "Innovative SaaS platform built for modern teams.",
    "We partner with startups and enterprises to solve complex challenges.",
    "Leading provider of marketing automation and analytics solutions.",
    "Boutique consultancy specialising in go-to-market strategy.",
    "Building the next generation of fintech infrastructure.",
    "Performance marketing agency with a focus on measurable results.",
]


def _slugify(text: str) -> str:
    text = text.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"[\s_]+", "-", text)
    return text


def _pick_words(query: str, industry: str | None) -> list[str]:
    """Choose descriptor words based on query and industry."""
    category = "default"
    combined = f"{query} {industry or ''}".lower()
    for key in _INDUSTRIES:
        if key in combined:
            category = key
            break
    words = _INDUSTRIES[category]
    return words


def search_companies(
    query: str,
    industry: str | None = None,
    country: str | None = None,
    city: str | None = None,
    company_size: str | None = None,
    count: int = 8,
) -> list[RawCompany]:
    words = _pick_words(query, industry)
    location = city or country or "global"
    loc_slug = _slugify(location)
    industry_label = industry or _guess_industry(query)
    resolved_country = country or "United States"
    resolved_city = city or "San Francisco"

    companies: list[RawCompany] = []
    used_domains: set[str] = set()

    for i in range(count):
        word = words[i % len(words)]
        idx = i + 1
        tld = _TLDS[i % len(_TLDS)]
        domain = f"{word}-{loc_slug}-{idx}{tld}"

        # prevent duplicates within the batch
        if domain in used_domains:
            domain = f"{word}-{loc_slug}-{idx}-v2{tld}"
        used_domains.add(domain)

        name_parts = [word.capitalize()]
        if loc_slug and loc_slug != "global":
            name_parts.append(location.title())
        name_parts.append(str(idx))
        name = " ".join(name_parts)

        companies.append(RawCompany(
            name=name,
            domain=domain,
            website=f"https://{domain}",
            description=random.choice(_DESCRIPTIONS),
            industry=industry_label,
            country=resolved_country,
            city=resolved_city,
            company_size=company_size or random.choice(_SIZES),
            linkedin_url=f"https://linkedin.com/company/{_slugify(name)}",
        ))

    return companies


def _guess_industry(query: str) -> str:
    q = query.lower()
    for key in _INDUSTRIES:
        if key in q:
            return key.capitalize()
    return "Technology"
