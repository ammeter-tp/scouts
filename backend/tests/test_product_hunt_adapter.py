from __future__ import annotations

import json
from datetime import datetime

from app.discovery.adapters.base import DiscoveryQuery, RawResponse
from app.discovery.adapters.factory import SourceConfig
from app.discovery.adapters.product_hunt import ProductHuntAdapter


def test_product_hunt_graphql_parse_extracts_core_fields() -> None:
    adapter = ProductHuntAdapter(SourceConfig(source_id="product_hunt", config={}))
    payload = {
        "data": {
            "posts": {
                "edges": [
                    {
                        "node": {
                            "name": "LeadPilot",
                            "tagline": "Find B2B leads faster",
                            "website": "https://leadpilot.com",
                            "topics": {"edges": [{"node": {"name": "Sales"}}]},
                        }
                    }
                ]
            }
        }
    }
    raw = RawResponse(
        status_code=200,
        headers={"content-type": "application/json"},
        body=json.dumps(payload).encode(),
        fetched_at=datetime.utcnow(),
        source_url="https://api.producthunt.com/v2/api/graphql",
        fetch_duration_ms=12,
        metadata={"mode": "graphql"},
    )
    result = adapter.parse_search_response(raw, DiscoveryQuery(query="b2b leads", max_results=10))
    assert len(result.candidates) == 1
    c = result.candidates[0]
    assert c.domain == "leadpilot.com"
    assert c.website == "https://leadpilot.com"
    assert c.description == "Find B2B leads faster"

