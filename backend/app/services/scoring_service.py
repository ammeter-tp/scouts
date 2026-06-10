"""
Lead scoring service.

Calculates a 0-100 score for a company based on:
  - contact data (email, phone, linkedin)
  - company field completeness
  - enrichment signals (blog, pricing, careers)

Negative signals (no_blog, no_cta) are stored as opportunity indicators
and do NOT reduce the score.
"""
import logging

from sqlalchemy.orm import Session

from app.models.company import Company
from app.models.contact import Contact
from app.models.score import CompanyScore
from app.models.signal import Signal

logger = logging.getLogger(__name__)

# ── scoring rules ─────────────────────────────────────────────────

_CONTACT_RULES: list[tuple[str, int]] = [
    ("has_email",       25),
    ("has_phone",       15),
    ("has_linkedin",    10),
]

_FIELD_RULES: list[tuple[str, int]] = [
    ("name",        5),
    ("description", 5),
    ("city",        5),
    ("country",     5),
]

_SIGNAL_RULES: list[tuple[str, int]] = [
    ("has_blog",     5),
    ("has_pricing",  5),
    ("has_careers",  5),
]

MAX_SCORE = 100


# ── main function ─────────────────────────────────────────────────

def calculate_score(db: Session, company_id: int) -> int:
    """
    Compute the lead score and upsert it into company_scores.
    Returns the calculated score.
    """
    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise ValueError(f"Company {company_id} not found")

    contacts = db.query(Contact).filter(Contact.company_id == company_id).all()
    signals = {
        row.key: row.value
        for row in db.query(Signal).filter(Signal.company_id == company_id).all()
    }

    factors: dict[str, int] = {}
    total = 0

    # ── contacts ──────────────────────────────────────────────────
    has_email = any(c.email for c in contacts)
    has_phone = any(c.phone for c in contacts)

    if has_email:
        factors["has_email"] = 25
        total += 25

    if has_phone:
        factors["has_phone"] = 15
        total += 15

    if company.linkedin_url:
        factors["has_linkedin"] = 10
        total += 10

    # ── company field completeness ────────────────────────────────
    for field_name, points in _FIELD_RULES:
        if getattr(company, field_name, None):
            key = f"{field_name}_filled"
            factors[key] = points
            total += points

    # ── positive signals ──────────────────────────────────────────
    for signal_key, points in _SIGNAL_RULES:
        if signals.get(signal_key) == "true":
            factors[signal_key] = points
            total += points

    # ── negative signals (opportunity indicators, no penalty) ─────
    for opp_key in ("no_blog", "no_cta"):
        if signals.get(opp_key) == "true":
            factors[opp_key] = 0  # stored for visibility, zero contribution

    # ── clamp ─────────────────────────────────────────────────────
    score = min(total, MAX_SCORE)

    # ── upsert company_scores ─────────────────────────────────────
    record = db.query(CompanyScore).filter(CompanyScore.company_id == company_id).first()
    if record:
        record.score = score
        record.factors = factors
    else:
        db.add(CompanyScore(company_id=company_id, score=score, factors=factors))

    db.commit()
    logger.info("score company=%d score=%d factors=%s", company_id, score, factors)
    return score
