from datetime import datetime

from pydantic import BaseModel


class ContactResponse(BaseModel):
    id: int
    email: str | None
    phone: str | None
    source: str | None

    model_config = {"from_attributes": True}


class SignalResponse(BaseModel):
    id: int
    key: str
    value: str | None

    model_config = {"from_attributes": True}


class ScoreResponse(BaseModel):
    score: int
    factors: dict | None

    model_config = {"from_attributes": True}


class AnalysisResponse(BaseModel):
    summary: str | None
    pain_points: str | None
    opportunities: str | None
    created_at: datetime

    model_config = {"from_attributes": True}


class CompanyListItem(BaseModel):
    id: int
    name: str | None
    domain: str | None
    website: str | None
    industry: str | None
    country: str | None
    city: str | None
    company_size: str | None
    linkedin_url: str | None
    status: str
    created_at: datetime
    score: int | None = None

    model_config = {"from_attributes": True}


class CompanyDetail(BaseModel):
    id: int
    name: str | None
    domain: str | None
    website: str | None
    description: str | None
    industry: str | None
    country: str | None
    city: str | None
    company_size: str | None
    linkedin_url: str | None
    status: str
    created_at: datetime
    contacts: list[ContactResponse] = []
    signals: list[SignalResponse] = []
    score: ScoreResponse | None = None
    analysis: AnalysisResponse | None = None

    model_config = {"from_attributes": True}


class CompanyListResponse(BaseModel):
    items: list[CompanyListItem]
    total: int
    page: int
    limit: int
