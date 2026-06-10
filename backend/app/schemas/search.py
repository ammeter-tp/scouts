from pydantic import BaseModel

from app.schemas.company import CompanyListItem


class SearchRequest(BaseModel):
    query: str
    industry: str | None = None
    country: str | None = None
    city: str | None = None
    company_size: str | None = None


class SearchCreateResponse(BaseModel):
    search_id: str
    status: str = "pending"


class SearchResultsResponse(BaseModel):
    search_id: str
    status: str          # pending | running | completed | failed
    items: list[CompanyListItem] = []
    total: int = 0
