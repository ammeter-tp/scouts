from __future__ import annotations

import json
from datetime import datetime

from app.discovery.adapters.base import DiscoveryQuery, RawResponse
from app.discovery.adapters.factory import SourceConfig
from app.discovery.adapters.yc_companies import YCCompaniesAdapter


def test_yc_companies_parse_extracts_website_and_description() -> None:
    adapter = YCCompaniesAdapter(SourceConfig(source_id="yc_companies", config={}))
    payload = [
        {
            "id": 1,
            "name": "Acme AI",
            "website": "https://acme.ai",
            "one_liner": "AI copilot for sales teams",
            "industry": "B2B",
            "batch": "W24",
            "location": "Berlin, Germany",
        }
    ]
    raw = RawResponse(
        status_code=200,
        headers={"content-type": "application/json"},
        body=json.dumps(payload).encode(),
        fetched_at=datetime.utcnow(),
        source_url="https://yc-oss.github.io/api/companies/all.json",
        fetch_duration_ms=10,
        metadata={},
    )
    result = adapter.parse_search_response(raw, DiscoveryQuery(query="sales ai", max_results=10))
    assert len(result.candidates) == 1
    c = result.candidates[0]
    assert c.company_name == "Acme AI"
    assert c.website == "https://acme.ai"
    assert c.domain == "acme.ai"
    assert c.description

