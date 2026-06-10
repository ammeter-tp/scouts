from __future__ import annotations

import json
from datetime import datetime

from app.discovery.adapters.base import DiscoveryQuery, RawResponse
from app.discovery.adapters.factory import SourceConfig
from app.discovery.adapters.search_api import SearchAPIAdapter


def test_search_api_parse_extracts_domain_and_snippet() -> None:
    adapter = SearchAPIAdapter(SourceConfig(source_id="search_api", config={}))
    payload = {
        "organic_results": [
            {
                "position": 1,
                "title": "Acme CRM - Official Website",
                "link": "https://acmecrm.com",
                "snippet": "CRM platform for B2B teams.",
            }
        ]
    }
    raw = RawResponse(
        status_code=200,
        headers={"content-type": "application/json"},
        body=json.dumps(payload).encode(),
        fetched_at=datetime.utcnow(),
        source_url="https://serpapi.com/search.json",
        fetch_duration_ms=11,
        metadata={"page": 0},
    )
    result = adapter.parse_search_response(raw, DiscoveryQuery(query="crm b2b", max_results=10))
    assert len(result.candidates) == 1
    c = result.candidates[0]
    assert c.domain == "acmecrm.com"
    assert c.website == "https://acmecrm.com"
    assert c.description == "CRM platform for B2B teams."

