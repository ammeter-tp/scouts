from __future__ import annotations

import json
from datetime import datetime

from app.discovery.adapters.base import DiscoveryQuery, RawResponse
from app.discovery.adapters.factory import SourceConfig
from app.discovery.adapters.hn_algolia_api import HnAlgoliaApiAdapter


def test_hn_algolia_parses_website_candidates() -> None:
    adapter = HnAlgoliaApiAdapter(SourceConfig(source_id="hn_algolia_api", config={}))
    payload = {
        "hits": [
            {
                "objectID": "123",
                "title": "Acme CRM raises seed round",
                "url": "https://acme-crm.com/blog/launch",
                "story_text": "Acme CRM helps B2B sales teams automate outreach.",
                "points": 120,
                "num_comments": 18,
                "created_at": "2026-03-23T10:00:00.000Z",
                "author": "founder1",
            },
            {
                "objectID": "124",
                "title": "Discussion on YC",
                "url": "https://news.ycombinator.com/item?id=999",
                "story_text": "",
            },
        ],
        "nbHits": 2,
        "nbPages": 1,
    }
    raw = RawResponse(
        status_code=200,
        headers={"content-type": "application/json"},
        body=json.dumps(payload).encode(),
        fetched_at=datetime.utcnow(),
        source_url="https://hn.algolia.com/api/v1/search",
        fetch_duration_ms=42,
        metadata={"page": 0},
    )
    query = DiscoveryQuery(query="b2b crm", max_results=10, max_pages=2)
    result = adapter.parse_search_response(raw, query)
    assert result.raw_item_count == 2
    assert len(result.candidates) == 1
    assert result.candidates[0].domain == "acme-crm.com"
    assert result.candidates[0].website == "https://acme-crm.com"
    assert result.candidates[0].description is not None

