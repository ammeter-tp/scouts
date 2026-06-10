"""
Analysis service.

Builds an LLM prompt from company data, calls Ollama,
parses the JSON response and saves to company_analysis.
Status tracking is done via Redis so the API can poll progress
without hitting the DB on every request.
"""
import json
import logging
import re

import httpx
import redis as redis_client

from app.core.config import settings

logger = logging.getLogger(__name__)

# ── Redis keys ────────────────────────────────────────────────────
_STATUS_TTL = 60 * 60 * 24  # 24 h


def _redis() -> redis_client.Redis:
    return redis_client.from_url(settings.REDIS_URL, decode_responses=True)


def _status_key(company_id: int) -> str:
    return f"analysis:{company_id}:status"


def _error_key(company_id: int) -> str:
    return f"analysis:{company_id}:error"


# ── public status helpers ─────────────────────────────────────────

def set_status(company_id: int, status: str, error: str = "") -> None:
    r = _redis()
    r.set(_status_key(company_id), status, ex=_STATUS_TTL)
    if error:
        r.set(_error_key(company_id), error, ex=_STATUS_TTL)
    else:
        r.delete(_error_key(company_id))


def get_status(company_id: int) -> str:
    r = _redis()
    return r.get(_status_key(company_id)) or "unknown"


def get_error(company_id: int) -> str:
    r = _redis()
    return r.get(_error_key(company_id)) or ""


# ── prompt builder ────────────────────────────────────────────────

def _build_prompt(company, signals: dict[str, str]) -> str:
    signal_lines = ", ".join(
        f"{k}={v}" for k, v in signals.items() if v == "true"
    ) or "none"

    return f"""You are a B2B sales analyst. Analyze the following company and respond ONLY with valid JSON.

Company: {company.name or "Unknown"}
Website: {company.website or "N/A"}
Industry: {company.industry or "N/A"}
Country: {company.country or "N/A"}
Description: {company.description or "N/A"}
Signals: {signal_lines}

Task:
1. Write a 2-3 sentence business summary.
2. List 2-3 possible pain points this company might have.
3. List 2-3 growth opportunities or reasons to reach out.

Respond ONLY with this JSON structure, no extra text:
{{
  "summary": "...",
  "pain_points": ["...", "..."],
  "opportunities": ["...", "..."]
}}"""


# ── Ollama call ───────────────────────────────────────────────────

def _call_ollama(prompt: str) -> dict:
    """
    Calls Ollama /api/generate with stream=false.
    Returns parsed dict with summary, pain_points, opportunities.
    Raises on network errors or bad JSON.
    """
    url = f"{settings.OLLAMA_URL}/api/generate"
    payload = {
        "model": settings.OLLAMA_MODEL,
        "prompt": prompt,
        "stream": False,
        "options": {
            "temperature": 0.3,
            "num_predict": 512,
        },
    }

    with httpx.Client(timeout=httpx.Timeout(120.0, connect=10.0), verify=False) as client:
        resp = client.post(url, json=payload)
        resp.raise_for_status()

    data = resp.json()
    raw_text: str = data.get("response", "")

    # Extract JSON block from the response (model may wrap it in markdown)
    json_match = re.search(r"\{.*\}", raw_text, re.DOTALL)
    if not json_match:
        raise ValueError(f"No JSON found in Ollama response: {raw_text[:200]}")

    return json.loads(json_match.group())


# ── main orchestrator ─────────────────────────────────────────────

def run_analysis(db, company_id: int) -> None:
    """
    Full analysis pipeline: build prompt → call Ollama → save result.
    Manages Redis status throughout.
    """
    from app.models.analysis import CompanyAnalysis
    from app.models.company import Company
    from app.models.signal import Signal

    company = db.query(Company).filter(Company.id == company_id).first()
    if not company:
        raise ValueError(f"Company {company_id} not found")

    signals = {
        row.key: row.value
        for row in db.query(Signal).filter(Signal.company_id == company_id).all()
    }

    set_status(company_id, "running")

    prompt = _build_prompt(company, signals)
    logger.info("Calling Ollama for company %d", company_id)

    result = _call_ollama(prompt)

    summary = result.get("summary", "")
    pain_points = json.dumps(result.get("pain_points", []))
    opportunities = json.dumps(result.get("opportunities", []))

    # Upsert analysis
    record = db.query(CompanyAnalysis).filter(CompanyAnalysis.company_id == company_id).first()
    if record:
        record.summary = summary
        record.pain_points = pain_points
        record.opportunities = opportunities
    else:
        db.add(CompanyAnalysis(
            company_id=company_id,
            summary=summary,
            pain_points=pain_points,
            opportunities=opportunities,
        ))

    db.commit()
    set_status(company_id, "completed")
    logger.info("Analysis saved for company %d", company_id)
